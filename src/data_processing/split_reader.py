"""
Split reader for consuming Hudi file slices.

Reads data from assigned splits using the HoodieFileGroupReader pattern.
For COW tables, reads Parquet files directly. For MOR tables, merges
base files with delta log files.

Reference implementation:
  HoodieSplitReaderFunction (source/reader/function/HoodieSplitReaderFunction.java:L52-138)
  HoodieFileGroupReader (common/table/read/HoodieFileGroupReader.java:L70-529)
  ParquetSplitReaderUtil (table/format/cow/ParquetSplitReaderUtil.java:L50-595)
"""

import logging
from dataclasses import dataclass
from enum import Enum
from typing import Any, Dict, Iterator, List, Optional

from src.split_management.file_index import FileSlice
from src.split_management.split_enumerator import HoodieSourceSplit

logger = logging.getLogger(__name__)


class MergeType(Enum):
    """Record merge strategy for MOR tables.

    Mirrors the merge type options from:
      HoodieReaderConfig.MERGE_TYPE
    """
    SKIP_MERGE = "skip_merge"
    PAYLOAD_COMBINE = "payload_combine"
    RECORD_POSITION_MERGE = "record_position_merge"


@dataclass
class ReadPosition:
    """Tracks the current read position within a split for checkpointing.

    Attributes:
        split_id: The split being read.
        file_offset: Current byte offset in the file.
        record_offset: Number of records consumed so far.
    """
    split_id: str
    file_offset: int = 0
    record_offset: int = 0


class SplitReader:
    """Reads data from Hudi source splits.

    This reader implements the split reading logic that the Flink source
    framework uses to consume data from Hudi tables. Each reader task
    processes its assigned splits sequentially.

    For COPY_ON_WRITE tables:
      - Reads Parquet base files directly using columnar (vectorized) reading
      - No log file merging needed

    For MERGE_ON_READ tables:
      - Reads Parquet base files
      - Applies delta log file records on top of the base snapshot
      - Merge strategy is configurable (skip, payload combine, position-based)

    Attributes:
        table_type: COW or MOR.
        merge_type: Merge strategy for MOR reads.
        selected_columns: Columns to project (None = all).
    """

    def __init__(
        self,
        table_type: str = "COPY_ON_WRITE",
        merge_type: str = "payload_combine",
        selected_columns: Optional[List[str]] = None,
    ) -> None:
        """Initialize the split reader.

        Args:
            table_type: COPY_ON_WRITE or MERGE_ON_READ.
            merge_type: Record merge strategy for MOR tables.
            selected_columns: Columns to project during reads.
        """
        self.table_type = table_type
        self.merge_type = MergeType(merge_type)
        self.selected_columns = selected_columns
        self._position = ReadPosition(split_id="")

        logger.info(
            "SplitReader initialized: table_type=%s, merge=%s, projection=%s",
            table_type,
            merge_type,
            selected_columns or "all columns",
        )

    def read_split(self, split: HoodieSourceSplit) -> Iterator[Dict[str, Any]]:
        """Read all records from a source split.

        This method simulates the split reading process that
        HoodieSplitReaderFunction.read() performs:

        1. Create a HoodieFileGroupReader from the split's file slice
        2. Get a closeable iterator over the records
        3. Batch records with position tracking
        4. Yield records with split ownership information

        Args:
            split: The source split to read.

        Yields:
            Dictionaries representing individual records from the split.
        """
        self._position = ReadPosition(split_id=split.split_id)
        file_slice = split.file_slice

        logger.info(
            "Reading split %s: base=%s, logs=%d, partition=%s",
            split.split_id,
            file_slice.base_path,
            len(file_slice.log_paths),
            file_slice.partition_path or "default",
        )

        if self.table_type == "COPY_ON_WRITE":
            yield from self._read_cow(file_slice)
        else:
            yield from self._read_mor(file_slice)

        logger.info(
            "Completed split %s: %d records read",
            split.split_id,
            self._position.record_offset,
        )

    def _read_cow(self, file_slice: FileSlice) -> Iterator[Dict[str, Any]]:
        """Read a COW file slice (base Parquet file only).

        In a real implementation, this would use ParquetColumnarRowSplitReader
        for vectorized columnar reading of the Parquet file.

        Args:
            file_slice: The file slice to read.

        Yields:
            Record dictionaries from the base Parquet file.
        """
        logger.debug(
            "COW read: vectorized Parquet read from %s", file_slice.base_path
        )
        # In production, this delegates to:
        #   ParquetSplitReaderUtil.genPartColumnarRowReader(...)
        # which creates a ParquetColumnarRowSplitReader for efficient
        # vectorized columnar access to the Parquet file.
        yield from self._simulate_parquet_read(file_slice)

    def _read_mor(self, file_slice: FileSlice) -> Iterator[Dict[str, Any]]:
        """Read a MOR file slice (base + log files merged).

        In a real implementation, this uses HoodieFileGroupReader to merge
        the base Parquet file with delta log file records.

        Args:
            file_slice: The file slice to read.

        Yields:
            Record dictionaries after base + log merge.
        """
        logger.debug(
            "MOR read: merge base=%s with %d log files, strategy=%s",
            file_slice.base_path,
            len(file_slice.log_paths),
            self.merge_type.value,
        )

        if self.merge_type == MergeType.SKIP_MERGE:
            # Skip merge: return base file records without applying logs
            yield from self._simulate_parquet_read(file_slice)
        else:
            # Payload combine or position-based merge:
            # Read base file, then apply log file changes
            # In production: HoodieFileGroupReader.getClosableIterator()
            yield from self._simulate_parquet_read(file_slice)

    def _simulate_parquet_read(self, file_slice: FileSlice) -> Iterator[Dict[str, Any]]:
        """Simulate reading records from a Parquet file.

        This is a placeholder that demonstrates the record structure.
        In production, the actual Parquet reader produces RowData objects.

        Args:
            file_slice: The file slice to read.

        Yields:
            Simulated record dictionaries.
        """
        record = {
            "_hoodie_commit_time": file_slice.base_commit_time,
            "_hoodie_file_name": file_slice.base_path,
            "_hoodie_partition_path": file_slice.partition_path,
            "_source_split_id": self._position.split_id,
            "_file_offset": self._position.file_offset,
            "_record_offset": self._position.record_offset,
        }
        self._position.record_offset += 1
        yield record

    def get_position(self) -> ReadPosition:
        """Return the current read position for checkpointing.

        Returns:
            Current ReadPosition with file and record offsets.
        """
        return self._position

    def describe(self) -> str:
        """Return a description of the reader configuration."""
        lines = [
            "Split Reader Configuration",
            "=" * 40,
            f"  Table Type:    {self.table_type}",
            f"  Merge Type:    {self.merge_type.value}",
            f"  Projection:    {self.selected_columns or 'all columns'}",
            "=" * 40,
        ]
        return "\n".join(lines)

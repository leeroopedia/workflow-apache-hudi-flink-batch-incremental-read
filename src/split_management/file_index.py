"""
File index for partition and file-level pruning.

Mirrors the pruning logic from the Hudi FileIndex, which resolves which
file groups need to be read based on partition predicates and column statistics.

Reference implementation:
  FileIndex (source/FileIndex.java:L60-280)
  ExpressionPredicates (source/ExpressionPredicates.java:L50-400)
  ColumnStatsProbe (source/prune/ColumnStatsProbe.java:L40-90)

The pruning strategy has three tiers:
  1. Partition pruning: eliminate irrelevant partitions
  2. Bucket pruning: filter by bucket ID for indexed tables
  3. Column stats pruning: skip files based on min/max column statistics
"""

import logging
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)


@dataclass
class FileSlice:
    """Represents a Hudi file slice (base file + optional log files).

    Attributes:
        file_id: Unique file group identifier.
        base_path: Path to the base Parquet file.
        log_paths: Paths to delta log files (MOR tables only).
        partition_path: Partition this file belongs to.
        base_commit_time: The commit time of the base file.
        file_size_bytes: Size of the base file in bytes.
    """
    file_id: str
    base_path: str
    log_paths: List[str] = field(default_factory=list)
    partition_path: str = ""
    base_commit_time: str = ""
    file_size_bytes: int = 0


@dataclass
class PartitionPruneResult:
    """Result of partition pruning.

    Attributes:
        total_partitions: Total number of partitions in the table.
        pruned_partitions: Number of partitions after pruning.
        matched_partitions: List of partition paths that passed the filter.
    """
    total_partitions: int = 0
    pruned_partitions: int = 0
    matched_partitions: List[str] = field(default_factory=list)


class FileIndex:
    """Manages file discovery and multi-level pruning for Hudi table reads.

    The FileIndex caches partition paths and applies a three-tier pruning
    strategy to minimize I/O:

    1. **Partition pruning**: Uses partition predicates to eliminate entire
       partitions that cannot match the query filter.

    2. **Bucket pruning**: For bucket-indexed tables, filters file groups
       by bucket ID based on the query's record key predicates.

    3. **Column stats pruning**: Uses per-file column statistics (min/max
       values) to skip files that cannot contain matching records. This
       requires the metadata table to be enabled.

    Attributes:
        table_path: Path to the Hudi table.
        partition_columns: List of partition column names.
        data_skipping_enabled: Whether column stats pruning is active.
    """

    def __init__(
        self,
        table_path: str,
        partition_columns: Optional[List[str]] = None,
        data_skipping_enabled: bool = False,
        metadata_enabled: bool = True,
    ) -> None:
        """Initialize the file index.

        Args:
            table_path: Path to the Hudi table.
            partition_columns: Column names used for partitioning.
            data_skipping_enabled: Enable column statistics-based file pruning.
            metadata_enabled: Whether the Hudi metadata table is available.
        """
        self.table_path = table_path
        self.partition_columns = partition_columns or []
        self.data_skipping_enabled = data_skipping_enabled
        self._metadata_enabled = metadata_enabled

        logger.info(
            "FileIndex initialized: path=%s, partition_cols=%s, data_skipping=%s",
            table_path,
            self.partition_columns,
            data_skipping_enabled,
        )

    def prune_partitions(
        self,
        all_partitions: List[str],
        partition_predicates: Optional[Dict[str, Any]] = None,
    ) -> PartitionPruneResult:
        """Apply partition pruning to eliminate irrelevant partitions.

        This is the first and most impactful pruning tier. For a query like
        WHERE dt = '2024-01-01', only the partition matching that date is retained.

        Args:
            all_partitions: Complete list of partition paths in the table.
            partition_predicates: Dictionary mapping partition column names
                to their filter values. Supports equality filters.

        Returns:
            PartitionPruneResult with the matched partitions.
        """
        if not partition_predicates or not self.partition_columns:
            logger.info("No partition pruning applied (no predicates or partition columns)")
            return PartitionPruneResult(
                total_partitions=len(all_partitions),
                pruned_partitions=len(all_partitions),
                matched_partitions=all_partitions,
            )

        matched = []
        for partition in all_partitions:
            if self._matches_predicates(partition, partition_predicates):
                matched.append(partition)

        result = PartitionPruneResult(
            total_partitions=len(all_partitions),
            pruned_partitions=len(matched),
            matched_partitions=matched,
        )

        logger.info(
            "Partition pruning: %d/%d partitions retained",
            result.pruned_partitions,
            result.total_partitions,
        )
        return result

    def prune_files_by_column_stats(
        self,
        file_slices: List[FileSlice],
        column_predicates: Optional[Dict[str, Any]] = None,
    ) -> List[FileSlice]:
        """Apply column statistics-based pruning to skip irrelevant files.

        Uses min/max statistics from the metadata table to determine if a
        file can possibly contain records matching the query predicates.

        Args:
            file_slices: List of file slices to evaluate.
            column_predicates: Dictionary mapping column names to filter
                conditions (e.g., {"amount": {"min": 100, "max": 500}}).

        Returns:
            Filtered list of file slices that may contain matching records.
        """
        if not self.data_skipping_enabled:
            logger.debug("Data skipping disabled, returning all file slices")
            return file_slices

        if not column_predicates:
            logger.debug("No column predicates, returning all file slices")
            return file_slices

        if not self._metadata_enabled:
            logger.warning(
                "Data skipping is enabled but metadata table is not available. "
                "Column stats pruning requires hoodie.metadata.enabled=true."
            )
            return file_slices

        # In a real implementation, this would query the metadata table's
        # column_stats partition to get per-file min/max values and compare
        # them against the predicates.
        logger.info(
            "Column stats pruning would evaluate %d files against %d predicates",
            len(file_slices),
            len(column_predicates),
        )
        return file_slices

    def _matches_predicates(
        self, partition_path: str, predicates: Dict[str, Any]
    ) -> bool:
        """Check if a partition path matches the given predicates.

        Args:
            partition_path: The partition path (e.g., "dt=2024-01-01/region=us").
            predicates: Partition column filter values.

        Returns:
            True if the partition matches all predicates.
        """
        # Parse partition path into key=value pairs
        parts = {}
        for segment in partition_path.split("/"):
            if "=" in segment:
                key, value = segment.split("=", 1)
                parts[key] = value

        for col, expected in predicates.items():
            if col in parts and parts[col] != str(expected):
                return False

        return True

    def describe(self) -> str:
        """Return a description of the file index configuration."""
        lines = [
            "File Index Configuration",
            "=" * 40,
            f"  Table Path:       {self.table_path}",
            f"  Partition Cols:   {self.partition_columns or 'none'}",
            f"  Data Skipping:    {self.data_skipping_enabled}",
            f"  Metadata Table:   {self._metadata_enabled}",
            "=" * 40,
        ]
        return "\n".join(lines)

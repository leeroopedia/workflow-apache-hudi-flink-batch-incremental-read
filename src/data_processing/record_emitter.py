"""
Record emitter for delivering read results to downstream Flink operators.

Converts internal Hudi records to Flink RowData and manages position tracking
for exactly-once delivery guarantees.

Reference implementation:
  HoodieRecordEmitter (source/reader/HoodieRecordEmitter.java:L30-60)
  StreamReadOperator (source/StreamReadOperator.java)
  - Simple record emission with position tracking for checkpointing
"""

import logging
from typing import Any, Callable, Dict, List, Optional

from src.split_management.split_enumerator import HoodieSourceSplit

logger = logging.getLogger(__name__)


class RecordEmitter:
    """Emits records from split readers to downstream Flink operators.

    The RecordEmitter is responsible for:
    1. Collecting records from the split reader
    2. Updating the split's position for checkpoint recovery
    3. Delivering records downstream

    In streaming mode, the StreamReadOperator manages the lifecycle of
    split processing and ensures ordered delivery when configured.

    Attributes:
        emitted_count: Total number of records emitted.
    """

    def __init__(self, output_callback: Optional[Callable[[Dict[str, Any]], None]] = None) -> None:
        """Initialize the record emitter.

        Args:
            output_callback: Optional callback invoked for each emitted record.
                If None, records are logged but not forwarded.
        """
        self._output_callback = output_callback
        self.emitted_count = 0

        logger.info("RecordEmitter initialized")

    def emit_record(
        self,
        record: Dict[str, Any],
        split: HoodieSourceSplit,
        file_offset: int = 0,
        record_offset: int = 0,
    ) -> None:
        """Emit a single record and update the split position.

        Mirrors HoodieRecordEmitter.emitRecord():
          output.collect(record.record());
          split.updatePosition(record.fileOffset(), record.recordOffset());

        Args:
            record: The record to emit (as a dictionary representing RowData).
            split: The source split this record belongs to.
            file_offset: Current file byte offset for checkpointing.
            record_offset: Current record offset within the file.
        """
        # Update split position for checkpoint recovery
        split.file_offset = file_offset
        split.record_offset = record_offset

        # Emit the record downstream
        if self._output_callback:
            self._output_callback(record)

        self.emitted_count += 1

        if self.emitted_count % 10000 == 0:
            logger.info("Emitted %d records so far", self.emitted_count)

    def emit_batch(
        self,
        records: List[Dict[str, Any]],
        split: HoodieSourceSplit,
    ) -> None:
        """Emit a batch of records from a split.

        Args:
            records: List of records to emit.
            split: The source split these records belong to.
        """
        for i, record in enumerate(records):
            self.emit_record(
                record=record,
                split=split,
                file_offset=0,
                record_offset=i,
            )

        logger.debug(
            "Emitted batch of %d records from split %s",
            len(records),
            split.split_id,
        )

    def describe(self) -> str:
        """Return a description of the emitter state."""
        return f"RecordEmitter: {self.emitted_count} records emitted"

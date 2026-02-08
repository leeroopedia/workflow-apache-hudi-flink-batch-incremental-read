"""
Split enumeration and assignment for Hudi reads.

Implements the logic for distributing file splits across Flink reader subtasks.
Supports both static (batch) and continuous (streaming) enumeration modes.

Reference implementation:
  HoodieStaticSplitEnumerator (source/enumerator/HoodieStaticSplitEnumerator.java:L40-150)
  HoodieContinuousSplitEnumerator (source/enumerator/HoodieContinuousSplitEnumerator.java:L50-250)
  DefaultHoodieSplitAssigner (source/assign/DefaultHoodieSplitAssigner.java:L40-120)
"""

import logging
from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional

from src.split_management.file_index import FileSlice

logger = logging.getLogger(__name__)


class EnumerationMode(Enum):
    """Split enumeration mode."""
    STATIC = "static"       # Batch: enumerate all splits once
    CONTINUOUS = "continuous"  # Streaming: discover splits periodically


@dataclass
class HoodieSourceSplit:
    """A split assigned to a reader subtask.

    Represents a unit of work for a single reader, containing the file slice
    to read and tracking information for position management.

    Attributes:
        split_id: Unique identifier for this split.
        file_slice: The file slice to read.
        subtask_id: The reader subtask this split is assigned to.
        file_offset: Current file offset (for checkpoint recovery).
        record_offset: Current record offset within the file.
    """
    split_id: str
    file_slice: FileSlice
    subtask_id: int = -1
    file_offset: int = 0
    record_offset: int = 0


@dataclass
class EnumerationState:
    """Tracks the state of split enumeration for checkpointing.

    Attributes:
        last_instant: The last commit instant that was enumerated.
        pending_splits: Splits that have been discovered but not yet assigned.
        assigned_splits: Splits that have been assigned to reader subtasks.
    """
    last_instant: str = ""
    pending_splits: List[HoodieSourceSplit] = field(default_factory=list)
    assigned_splits: Dict[int, List[HoodieSourceSplit]] = field(default_factory=dict)


class SplitEnumerator:
    """Distributes file splits across Flink reader subtasks.

    For batch mode (STATIC), all splits are discovered at startup and assigned
    to reader subtasks using round-robin distribution. The job completes when
    all splits have been processed.

    For streaming mode (CONTINUOUS), the enumerator periodically polls the
    Hudi timeline for new commits and generates splits for changed file groups.
    Backpressure is applied when pending splits exceed the configured maximum.

    Attributes:
        mode: STATIC for batch, CONTINUOUS for streaming.
        num_subtasks: Number of reader subtasks.
        state: Current enumeration state.
    """

    def __init__(
        self,
        mode: EnumerationMode,
        num_subtasks: int,
        max_pending_splits: int = 5000,
    ) -> None:
        """Initialize the split enumerator.

        Args:
            mode: Enumeration mode (STATIC or CONTINUOUS).
            num_subtasks: Number of parallel reader subtasks.
            max_pending_splits: Maximum splits to hold before backpressure.
        """
        self.mode = mode
        self.num_subtasks = num_subtasks
        self._max_pending_splits = max_pending_splits
        self.state = EnumerationState()

        logger.info(
            "SplitEnumerator initialized: mode=%s, subtasks=%d, max_pending=%d",
            mode.value,
            num_subtasks,
            max_pending_splits,
        )

    def enumerate_splits(self, file_slices: List[FileSlice]) -> List[HoodieSourceSplit]:
        """Convert file slices into source splits.

        Args:
            file_slices: List of file slices from the FileIndex.

        Returns:
            List of HoodieSourceSplit objects ready for assignment.
        """
        splits = []
        for i, fs in enumerate(file_slices):
            split = HoodieSourceSplit(
                split_id=f"split-{i}-{fs.file_id}",
                file_slice=fs,
            )
            splits.append(split)

        self.state.pending_splits.extend(splits)
        logger.info("Enumerated %d splits from %d file slices", len(splits), len(file_slices))
        return splits

    def assign_splits(
        self, splits: Optional[List[HoodieSourceSplit]] = None
    ) -> Dict[int, List[HoodieSourceSplit]]:
        """Assign splits to reader subtasks using round-robin distribution.

        Args:
            splits: Splits to assign. If None, assigns from pending splits.

        Returns:
            Dictionary mapping subtask IDs to their assigned splits.
        """
        to_assign = splits or self.state.pending_splits
        assignments: Dict[int, List[HoodieSourceSplit]] = {
            i: [] for i in range(self.num_subtasks)
        }

        for i, split in enumerate(to_assign):
            subtask = i % self.num_subtasks
            split.subtask_id = subtask
            assignments[subtask].append(split)

        # Update state
        for subtask_id, assigned in assignments.items():
            self.state.assigned_splits.setdefault(subtask_id, []).extend(assigned)
        self.state.pending_splits = []

        total_assigned = sum(len(v) for v in assignments.values())
        logger.info(
            "Assigned %d splits across %d subtasks",
            total_assigned,
            self.num_subtasks,
        )
        for subtask_id, subtask_splits in assignments.items():
            if subtask_splits:
                logger.debug(
                    "  Subtask %d: %d splits", subtask_id, len(subtask_splits)
                )

        return assignments

    def should_pause_discovery(self) -> bool:
        """Check if split discovery should pause due to backpressure.

        In continuous mode, discovery pauses when pending splits exceed
        the configured maximum, allowing readers to catch up.

        Returns:
            True if discovery should be paused.
        """
        if self.mode == EnumerationMode.STATIC:
            return True  # Static mode discovers once

        pending = len(self.state.pending_splits)
        should_pause = pending >= self._max_pending_splits

        if should_pause:
            logger.info(
                "Backpressure: %d pending splits >= %d max, pausing discovery",
                pending,
                self._max_pending_splits,
            )

        return should_pause

    def should_wait_for_more_splits(self) -> bool:
        """Check if the enumerator should continue waiting for new splits.

        For batch (STATIC) mode, returns False -- all splits are enumerated once.
        For streaming (CONTINUOUS) mode, always returns True.

        Returns:
            True if the enumerator should keep running.
        """
        return self.mode == EnumerationMode.CONTINUOUS

    def describe(self) -> str:
        """Return a description of the enumerator state."""
        lines = [
            "Split Enumerator State",
            "=" * 40,
            f"  Mode:             {self.mode.value}",
            f"  Subtasks:         {self.num_subtasks}",
            f"  Pending Splits:   {len(self.state.pending_splits)}",
            f"  Assigned Splits:  {sum(len(v) for v in self.state.assigned_splits.values())}",
            f"  Last Instant:     {self.state.last_instant or 'none'}",
            f"  Max Pending:      {self._max_pending_splits}",
            "=" * 40,
        ]
        return "\n".join(lines)

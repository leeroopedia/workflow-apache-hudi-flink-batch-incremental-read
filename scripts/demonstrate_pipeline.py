#!/usr/bin/env python3
"""
Demonstrate the full Hudi Flink read pipeline end-to-end.

Walks through all six steps of the batch incremental read workflow:
  1. Configure Read Environment
  2. Define Query Type
  3. Split Discovery and Pruning
  4. Split Enumeration and Assignment
  5. Read and Process Data
  6. Deliver Results

Usage:
    python scripts/demonstrate_pipeline.py
    python scripts/demonstrate_pipeline.py --config config/default.yaml
    python scripts/demonstrate_pipeline.py --help
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.data_processing.record_emitter import RecordEmitter
from src.data_processing.split_reader import SplitReader
from src.read_modes.incremental_reader import IncrementalReader
from src.read_modes.snapshot_reader import SnapshotReader
from src.read_modes.streaming_reader import StreamingReader
from src.split_management.file_index import FileIndex, FileSlice
from src.split_management.split_enumerator import (
    EnumerationMode,
    SplitEnumerator,
)
from src.utils.config_loader import load_config
from src.utils.flink_options import FlinkOptionsBuilder

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)

DEMO_SCHEMA = [
    ("_hoodie_commit_time", "STRING"),
    ("_hoodie_commit_seqno", "STRING"),
    ("_hoodie_record_key", "STRING"),
    ("_hoodie_partition_path", "STRING"),
    ("_hoodie_file_name", "STRING"),
    ("id", "INT"),
    ("name", "STRING"),
    ("fare", "DOUBLE"),
    ("ts", "BIGINT"),
    ("dt", "STRING"),
]

# Simulated file slices representing a Hudi table
DEMO_FILE_SLICES = [
    FileSlice(
        file_id="file-001",
        base_path="/user/hudi/trips/.hoodie/dt=2024-01-01/file-001_0_20240101120000.parquet",
        partition_path="dt=2024-01-01",
        base_commit_time="20240101120000",
        file_size_bytes=128_000_000,
    ),
    FileSlice(
        file_id="file-002",
        base_path="/user/hudi/trips/.hoodie/dt=2024-01-01/file-002_0_20240101120000.parquet",
        partition_path="dt=2024-01-01",
        base_commit_time="20240101120000",
        file_size_bytes=96_000_000,
    ),
    FileSlice(
        file_id="file-003",
        base_path="/user/hudi/trips/.hoodie/dt=2024-01-02/file-003_0_20240102060000.parquet",
        partition_path="dt=2024-01-02",
        base_commit_time="20240102060000",
        file_size_bytes=64_000_000,
    ),
    FileSlice(
        file_id="file-004",
        base_path="/user/hudi/trips/.hoodie/dt=2024-01-02/file-004_0_20240102120000.parquet",
        log_paths=[
            "/user/hudi/trips/.hoodie/dt=2024-01-02/.file-004_20240102180000.log.1",
        ],
        partition_path="dt=2024-01-02",
        base_commit_time="20240102120000",
        file_size_bytes=112_000_000,
    ),
    FileSlice(
        file_id="file-005",
        base_path="/user/hudi/trips/.hoodie/dt=2024-01-03/file-005_0_20240103120000.parquet",
        partition_path="dt=2024-01-03",
        base_commit_time="20240103120000",
        file_size_bytes=80_000_000,
    ),
]

DEMO_PARTITIONS = ["dt=2024-01-01", "dt=2024-01-02", "dt=2024-01-03"]


def print_step(step_num: int, title: str) -> None:
    print(f"\n{'='*70}")
    print(f"  Step {step_num}: {title}")
    print(f"{'='*70}\n")


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        type=str,
        default="config/default.yaml",
        help="Path to configuration file",
    )
    parser.add_argument("--verbose", action="store_true", help="Debug logging")
    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    config = load_config(args.config)

    print("\n" + "=" * 70)
    print("  Apache Hudi Flink Batch Incremental Read - Pipeline Demo")
    print("=" * 70)

    # ---------------------------------------------------------------
    # Step 1: Configure Read Environment
    # ---------------------------------------------------------------
    print_step(1, "Configure Read Environment")

    exec_mode = config.get("flink", {}).get("execution_mode", "BATCH")
    table_path = config.get("hudi", {}).get("table", {}).get("path", "")
    table_type = config.get("hudi", {}).get("table", {}).get("type", "COPY_ON_WRITE")

    print(f"  Execution Mode:  {exec_mode}")
    print(f"  Table Path:      {table_path}")
    print(f"  Table Type:      {table_type}")
    print(f"  Read Parallelism: {config.get('flink', {}).get('read_tasks', 4)}")

    if exec_mode == "STREAMING":
        print(f"  Checkpoint Interval: {config.get('flink', {}).get('checkpoint_interval_ms', 30000)}ms")

    # ---------------------------------------------------------------
    # Step 2: Define Query Type
    # ---------------------------------------------------------------
    print_step(2, "Define Query Type and Parameters")

    query_type = config.get("query", {}).get("type", "snapshot")
    start_commit = config.get("query", {}).get("start_commit")
    end_commit = config.get("query", {}).get("end_commit")

    print(f"  Query Type:    {query_type}")
    if query_type == "incremental":
        print(f"  Start Commit:  {start_commit or 'earliest'}")
        print(f"  End Commit:    {end_commit or 'latest'}")

    # Select reader based on query type
    if query_type == "incremental":
        reader = IncrementalReader(config)
    elif exec_mode == "STREAMING":
        reader = StreamingReader(config)
    else:
        reader = SnapshotReader(config)

    sql = reader.generate_read_sql(schema=DEMO_SCHEMA, limit=20)
    print(f"\n  Generated DDL (first 200 chars):")
    print(f"    {sql['create_table'][:200]}...")

    # ---------------------------------------------------------------
    # Step 3: Split Discovery and Pruning
    # ---------------------------------------------------------------
    print_step(3, "Split Discovery and Partition Pruning")

    file_index = FileIndex(
        table_path=table_path,
        partition_columns=config.get("schema", {}).get("partition_columns", []),
        data_skipping_enabled=config.get("performance", {}).get("data_skipping_enabled", False),
        metadata_enabled=config.get("performance", {}).get("metadata_enabled", True),
    )
    print(file_index.describe())

    # Demonstrate partition pruning
    prune_result = file_index.prune_partitions(
        all_partitions=DEMO_PARTITIONS,
        partition_predicates={"dt": "2024-01-02"},
    )
    print(f"\n  Partition Pruning Example (WHERE dt = '2024-01-02'):")
    print(f"    Total partitions:  {prune_result.total_partitions}")
    print(f"    After pruning:     {prune_result.pruned_partitions}")
    print(f"    Matched:           {prune_result.matched_partitions}")

    # Filter file slices to matched partitions
    pruned_slices = [
        fs for fs in DEMO_FILE_SLICES
        if fs.partition_path in prune_result.matched_partitions
    ]
    print(f"    File slices:       {len(DEMO_FILE_SLICES)} -> {len(pruned_slices)}")

    # Column stats pruning
    pruned_slices = file_index.prune_files_by_column_stats(
        file_slices=pruned_slices,
        column_predicates={"fare": {"min": 10.0, "max": 100.0}},
    )

    # ---------------------------------------------------------------
    # Step 4: Split Enumeration and Assignment
    # ---------------------------------------------------------------
    print_step(4, "Split Enumeration and Assignment")

    mode = (
        EnumerationMode.CONTINUOUS if exec_mode == "STREAMING"
        else EnumerationMode.STATIC
    )
    num_subtasks = config.get("flink", {}).get("read_tasks", 4)

    enumerator = SplitEnumerator(
        mode=mode,
        num_subtasks=num_subtasks,
        max_pending_splits=config.get("performance", {}).get("max_pending_splits", 5000),
    )

    # Use all demo slices for a fuller demonstration
    splits = enumerator.enumerate_splits(DEMO_FILE_SLICES)
    assignments = enumerator.assign_splits()

    print(enumerator.describe())
    print(f"\n  Assignment Distribution:")
    for subtask_id, subtask_splits in assignments.items():
        split_info = ", ".join(s.file_slice.file_id for s in subtask_splits)
        print(f"    Subtask {subtask_id}: [{split_info}]" if split_info else f"    Subtask {subtask_id}: [none]")

    print(f"\n  Wait for more splits: {enumerator.should_wait_for_more_splits()}")

    # ---------------------------------------------------------------
    # Step 5: Read and Process Data
    # ---------------------------------------------------------------
    print_step(5, "Read and Process Data")

    split_reader = SplitReader(
        table_type=table_type,
        merge_type=config.get("merge", {}).get("type", "payload_combine"),
        selected_columns=config.get("schema", {}).get("selected_columns") or None,
    )
    print(split_reader.describe())

    # Read from first split as demonstration
    if splits:
        print(f"\n  Reading split: {splits[0].split_id}")
        records = list(split_reader.read_split(splits[0]))
        print(f"  Records read: {len(records)}")
        if records:
            print(f"  Sample record: {records[0]}")

    # ---------------------------------------------------------------
    # Step 6: Deliver Results
    # ---------------------------------------------------------------
    print_step(6, "Deliver Results")

    delivered_records = []
    emitter = RecordEmitter(output_callback=delivered_records.append)

    for split in splits:
        records = list(split_reader.read_split(split))
        emitter.emit_batch(records, split)

    print(f"  {emitter.describe()}")
    print(f"  Total splits processed: {len(splits)}")
    print(f"  Records delivered: {len(delivered_records)}")

    if delivered_records:
        print(f"\n  Sample delivered record:")
        for key, val in delivered_records[0].items():
            print(f"    {key}: {val}")

    print(f"\n{'='*70}")
    print("  Pipeline demonstration complete!")
    print(f"{'='*70}\n")


if __name__ == "__main__":
    main()

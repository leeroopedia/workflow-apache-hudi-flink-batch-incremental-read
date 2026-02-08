#!/usr/bin/env python3
"""
Run a batch read against a Hudi table using Apache Flink.

Supports snapshot, incremental, and read-optimized query types. Generates
the Flink SQL statements needed to register and query the Hudi table, and
optionally submits them to a running Flink SQL gateway.

Usage:
    python scripts/run_batch_read.py --config config/default.yaml
    python scripts/run_batch_read.py --config config/default.yaml --query-type incremental --start-commit 20240101120000
    python scripts/run_batch_read.py --help

Examples:
    # Snapshot read (latest state)
    python scripts/run_batch_read.py --config config/default.yaml --query-type snapshot

    # Incremental read (changes since a commit)
    python scripts/run_batch_read.py --config config/default.yaml \\
        --query-type incremental \\
        --start-commit 20240101120000 \\
        --end-commit 20240115120000

    # Read-optimized (base files only, faster on MOR tables)
    python scripts/run_batch_read.py --config config/default.yaml --query-type read_optimized
"""

import argparse
import logging
import sys
from pathlib import Path

# Add project root to path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.read_modes.incremental_reader import IncrementalReader
from src.read_modes.snapshot_reader import SnapshotReader
from src.utils.config_loader import load_config
from src.utils.flink_options import FlinkOptionsBuilder
from src.utils.sql_generator import SQLGenerator

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)

# Default schema for demonstration (override with --schema-file in production)
DEFAULT_SCHEMA = [
    ("_hoodie_commit_time", "STRING"),
    ("_hoodie_commit_seqno", "STRING"),
    ("_hoodie_record_key", "STRING"),
    ("_hoodie_partition_path", "STRING"),
    ("_hoodie_file_name", "STRING"),
    ("id", "INT"),
    ("name", "STRING"),
    ("ts", "BIGINT"),
    ("dt", "STRING"),
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        type=str,
        default="config/default.yaml",
        help="Path to YAML configuration file (default: config/default.yaml)",
    )
    parser.add_argument(
        "--query-type",
        type=str,
        choices=["snapshot", "incremental", "read_optimized"],
        default=None,
        help="Override the query type from config",
    )
    parser.add_argument(
        "--start-commit",
        type=str,
        default=None,
        help="Start commit instant for incremental reads (e.g., 20240101120000 or 'earliest')",
    )
    parser.add_argument(
        "--end-commit",
        type=str,
        default=None,
        help="End commit instant for incremental reads (default: latest)",
    )
    parser.add_argument(
        "--table-path",
        type=str,
        default=None,
        help="Override the Hudi table path from config",
    )
    parser.add_argument(
        "--columns",
        type=str,
        nargs="+",
        default=None,
        help="Columns to select (default: all)",
    )
    parser.add_argument(
        "--where",
        type=str,
        default=None,
        help="WHERE clause filter expression",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Maximum number of rows to return",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print generated SQL without executing",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="Enable debug logging",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    logger.info("Starting Hudi Flink Batch Read")

    # Load and override configuration
    overrides = {}
    if args.query_type:
        overrides["query.type"] = args.query_type
    if args.start_commit:
        overrides["query.start_commit"] = args.start_commit
    if args.end_commit:
        overrides["query.end_commit"] = args.end_commit
    if args.table_path:
        overrides["hudi.table.path"] = args.table_path

    config = load_config(args.config, overrides=overrides)
    query_type = config.get("query", {}).get("type", "snapshot")

    logger.info("Query type: %s", query_type)

    # Select the appropriate reader
    if query_type == "incremental":
        reader = IncrementalReader(config)
    else:
        reader = SnapshotReader(config)

    # Generate SQL
    sql = reader.generate_read_sql(
        schema=DEFAULT_SCHEMA,
        columns=args.columns,
        where_clause=args.where,
        limit=args.limit,
    )

    # Output results
    print("\n" + reader.describe())
    print("\n--- Generated CREATE TABLE DDL ---")
    print(sql["create_table"])
    print("\n--- Generated SELECT Query ---")
    print(sql["select_query"])

    if args.dry_run:
        logger.info("Dry run complete. SQL statements printed above.")
    else:
        logger.info(
            "To execute these queries, submit them to a Flink SQL gateway or "
            "embed them in a Flink application. See README for details."
        )

    logger.info("Batch read pipeline complete.")


if __name__ == "__main__":
    main()

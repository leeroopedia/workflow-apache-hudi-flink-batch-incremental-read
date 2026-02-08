#!/usr/bin/env python3
"""
Run a continuous streaming read against a Hudi table using Apache Flink.

Generates Flink SQL statements for a streaming read that continuously
monitors the Hudi timeline for new commits and emits changes in real-time.

Usage:
    python scripts/run_streaming_read.py --config config/streaming.yaml
    python scripts/run_streaming_read.py --config config/streaming.yaml --check-interval 30
    python scripts/run_streaming_read.py --help

Examples:
    # Stream from earliest commit
    python scripts/run_streaming_read.py --config config/streaming.yaml

    # Stream with custom check interval
    python scripts/run_streaming_read.py --config config/streaming.yaml --check-interval 10

    # Stream with partition filter
    python scripts/run_streaming_read.py --config config/streaming.yaml --where "dt = '2024-01-01'"
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.read_modes.streaming_reader import StreamingReader
from src.utils.config_loader import load_config

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)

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
        default="config/streaming.yaml",
        help="Path to YAML configuration file (default: config/streaming.yaml)",
    )
    parser.add_argument(
        "--table-path",
        type=str,
        default=None,
        help="Override the Hudi table path",
    )
    parser.add_argument(
        "--check-interval",
        type=int,
        default=None,
        help="Override the streaming check interval in seconds",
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
        "--verbose",
        action="store_true",
        help="Enable debug logging",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    logger.info("Starting Hudi Flink Streaming Read")

    overrides = {}
    if args.table_path:
        overrides["hudi.table.path"] = args.table_path
    if args.check_interval:
        overrides["flink.streaming_check_interval_sec"] = args.check_interval

    config = load_config(args.config, overrides=overrides)
    reader = StreamingReader(config)

    # Generate SQL
    sql = reader.generate_read_sql(
        schema=DEFAULT_SCHEMA,
        columns=args.columns,
        where_clause=args.where,
    )
    set_stmts = reader.generate_set_statements()

    # Output results
    print("\n" + reader.describe())
    print("\n--- Flink Session Configuration ---")
    for stmt in set_stmts:
        print(stmt)

    print("\n--- Generated CREATE TABLE DDL ---")
    print(sql["create_table"])
    print("\n--- Generated SELECT Query ---")
    print(sql["select_query"])

    logger.info(
        "To execute, submit these statements to a Flink SQL gateway "
        "configured in streaming mode. See README for details."
    )
    logger.info("Streaming read pipeline configured.")


if __name__ == "__main__":
    main()

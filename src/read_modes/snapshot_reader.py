"""
Snapshot read mode for Hudi tables.

Snapshot queries return the latest committed state of the Hudi table. For
COPY_ON_WRITE tables, this reads the latest Parquet base files. For
MERGE_ON_READ tables, this merges base files with delta log files to
produce a fully up-to-date view.

Reference implementation:
  HoodieTableSource.getScanRuntimeProvider (table/HoodieTableSource.java:L138-220)
  - Routes to snapshot InputFormat based on table type (COW vs MOR)
"""

import logging
from typing import Any, Dict, List, Optional

from src.utils.flink_options import FlinkOptionsBuilder
from src.utils.sql_generator import SQLGenerator

logger = logging.getLogger(__name__)


class SnapshotReader:
    """Configures and executes snapshot reads against a Hudi table.

    Snapshot queries always read the latest committed state of the table.
    For COW tables this reads Parquet files directly; for MOR tables it
    merges base files with log files.

    Attributes:
        options: The Flink connector options for this reader.
        sql_gen: SQL generator for producing read queries.
    """

    def __init__(self, config: Dict[str, Any]) -> None:
        """Initialize the snapshot reader.

        Args:
            config: Pipeline configuration dictionary. The query.type is
                forced to 'snapshot' regardless of what the config specifies.
        """
        config = dict(config)
        config.setdefault("query", {})["type"] = "snapshot"

        builder = FlinkOptionsBuilder(config)
        self.options = builder.build()
        self.sql_gen = SQLGenerator(self.options)
        self._table_type = config.get("hudi", {}).get("table", {}).get("type", "COPY_ON_WRITE")

        logger.info(
            "SnapshotReader initialized: table_type=%s, path=%s",
            self._table_type,
            self.options.get(FlinkOptionsBuilder.PATH, ""),
        )

    def generate_read_sql(
        self,
        schema: List[tuple],
        columns: Optional[List[str]] = None,
        where_clause: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, str]:
        """Generate the SQL statements needed for a snapshot read.

        Args:
            schema: List of (column_name, column_type) tuples.
            columns: Columns to select (None = all).
            where_clause: Optional WHERE filter.
            limit: Optional row limit.

        Returns:
            Dictionary with keys 'create_table' and 'select_query' containing
            the respective SQL statements.
        """
        partition_columns = self._extract_partition_columns(schema)

        ddl = self.sql_gen.create_table_ddl(
            schema=schema,
            partition_columns=partition_columns,
        )
        query = self.sql_gen.select_query(
            columns=columns,
            where_clause=where_clause,
            limit=limit,
        )

        logger.info(
            "Generated snapshot read SQL: columns=%s, where=%s, limit=%s",
            columns or "all",
            where_clause or "none",
            limit,
        )

        return {"create_table": ddl, "select_query": query}

    def describe(self) -> str:
        """Return a human-readable description of this reader's configuration.

        Returns:
            Formatted description string.
        """
        lines = [
            "Snapshot Reader Configuration",
            "=" * 40,
            f"  Table Type:   {self._table_type}",
            f"  Table Path:   {self.options.get(FlinkOptionsBuilder.PATH, 'N/A')}",
            f"  Query Type:   snapshot",
            f"  Read Mode:    {'COW direct read' if self._table_type == 'COPY_ON_WRITE' else 'MOR merge read'}",
            "=" * 40,
        ]
        return "\n".join(lines)

    def _extract_partition_columns(self, schema: List[tuple]) -> Optional[List[str]]:
        """Extract partition column names from schema if they are configured."""
        # Partition columns would be configured in the pipeline config
        # This is a placeholder for partition-aware schema handling
        return None

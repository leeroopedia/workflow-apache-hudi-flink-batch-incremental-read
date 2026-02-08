"""
Incremental read mode for Hudi tables.

Incremental queries return only records that changed between a start and end
commit instant. This is the core mechanism for efficient change data capture
(CDC) between pipeline runs.

Reference implementation:
  OptionsResolver.isIncrementalQuery (configuration/OptionsResolver.java:L391-393)
  IncrementalInputSplits (source/IncrementalInputSplits.java)
  - Detects incremental mode when READ_START_COMMIT or READ_END_COMMIT is set
  - Discovers changed file groups between the specified commit range
"""

import logging
from typing import Any, Dict, List, Optional

from src.utils.flink_options import FlinkOptionsBuilder, is_incremental_query
from src.utils.sql_generator import SQLGenerator

logger = logging.getLogger(__name__)


class IncrementalReader:
    """Configures and executes incremental reads against a Hudi table.

    Incremental reads return only the records that changed between a start
    commit and an end commit. When no end commit is specified, the latest
    completed commit is used. This is efficient for ETL pipelines that run
    periodically and only need to process new/changed data.

    The underlying implementation uses IncrementalInputSplits to:
    1. Fetch commit metadata for the specified instant range
    2. Resolve changed file paths from the commit metadata
    3. Filter by required partitions
    4. Generate splits for only the changed file groups

    Attributes:
        options: The Flink connector options for this reader.
        sql_gen: SQL generator for producing read queries.
        start_commit: The start commit instant.
        end_commit: The end commit instant (or None for latest).
    """

    def __init__(self, config: Dict[str, Any]) -> None:
        """Initialize the incremental reader.

        Args:
            config: Pipeline configuration dictionary. The query.type is
                forced to 'incremental'.

        Raises:
            ValueError: If start_commit is not specified for incremental reads.
        """
        config = dict(config)
        config.setdefault("query", {})["type"] = "incremental"

        self.start_commit = config.get("query", {}).get("start_commit")
        self.end_commit = config.get("query", {}).get("end_commit")

        if not self.start_commit:
            raise ValueError(
                "start_commit is required for incremental reads. "
                "Set query.start_commit in config or use 'earliest' for all history."
            )

        builder = FlinkOptionsBuilder(config)
        self.options = builder.build()
        self.sql_gen = SQLGenerator(self.options)

        if not is_incremental_query(self.options):
            logger.warning(
                "Options do not indicate an incremental query. "
                "Ensure READ_START_COMMIT or READ_END_COMMIT is set."
            )

        logger.info(
            "IncrementalReader initialized: start=%s, end=%s, path=%s",
            self.start_commit,
            self.end_commit or "latest",
            self.options.get(FlinkOptionsBuilder.PATH, ""),
        )

    def generate_read_sql(
        self,
        schema: List[tuple],
        columns: Optional[List[str]] = None,
        where_clause: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> Dict[str, str]:
        """Generate the SQL statements needed for an incremental read.

        The generated CREATE TABLE DDL includes the read.start-commit and
        read.end-commit options that trigger incremental split discovery
        via IncrementalInputSplits.

        Args:
            schema: List of (column_name, column_type) tuples.
            columns: Columns to select (None = all).
            where_clause: Optional WHERE filter (applied after incremental filtering).
            limit: Optional row limit.

        Returns:
            Dictionary with keys 'create_table' and 'select_query'.
        """
        ddl = self.sql_gen.create_table_ddl(schema=schema)
        query = self.sql_gen.select_query(
            columns=columns,
            where_clause=where_clause,
            limit=limit,
        )

        logger.info(
            "Generated incremental read SQL: start=%s, end=%s, columns=%s",
            self.start_commit,
            self.end_commit or "latest",
            columns or "all",
        )

        return {"create_table": ddl, "select_query": query}

    def describe(self) -> str:
        """Return a human-readable description of this reader's configuration.

        Returns:
            Formatted description string.
        """
        lines = [
            "Incremental Reader Configuration",
            "=" * 40,
            f"  Table Path:    {self.options.get(FlinkOptionsBuilder.PATH, 'N/A')}",
            f"  Query Type:    incremental",
            f"  Start Commit:  {self.start_commit}",
            f"  End Commit:    {self.end_commit or 'latest'}",
            f"  Commits Limit: {self.options.get(FlinkOptionsBuilder.READ_COMMITS_LIMIT, 'unlimited')}",
            "=" * 40,
        ]
        return "\n".join(lines)

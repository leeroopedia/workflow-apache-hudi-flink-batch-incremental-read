"""
Streaming read mode for Hudi tables.

Streaming reads continuously monitor the Hudi timeline for new commits
and emit changes in real-time. Uses the FLIP-27 Source API with a
HoodieContinuousSplitEnumerator that periodically discovers new splits.

Reference implementation:
  HoodieContinuousSplitEnumerator (source/enumerator/HoodieContinuousSplitEnumerator.java:L50-250)
  StreamReadMonitoringFunction (source/StreamReadMonitoringFunction.java:L125-280)
  - Periodic split discovery with backpressure control
  - Position tracking for exactly-once semantics
"""

import logging
from typing import Any, Dict, List, Optional

from src.utils.flink_options import FlinkOptionsBuilder
from src.utils.sql_generator import SQLGenerator

logger = logging.getLogger(__name__)


class StreamingReader:
    """Configures and executes streaming reads against a Hudi table.

    Streaming reads run continuously, polling the Hudi timeline for new
    commits at a configured interval. New file changes are discovered by
    the HoodieContinuousSplitEnumerator and distributed to reader subtasks.

    Backpressure is managed by limiting the number of pending splits:
    when pending splits exceed max_pending_splits, the enumerator pauses
    split discovery until readers catch up.

    Attributes:
        options: The Flink connector options for this reader.
        sql_gen: SQL generator for producing read queries.
        check_interval: Seconds between timeline polls.
    """

    def __init__(self, config: Dict[str, Any]) -> None:
        """Initialize the streaming reader.

        Args:
            config: Pipeline configuration dictionary. The execution mode
                is forced to STREAMING.
        """
        config = dict(config)
        config.setdefault("flink", {})["execution_mode"] = "STREAMING"

        self.check_interval = config.get("flink", {}).get(
            "streaming_check_interval_sec", 60
        )
        self.checkpoint_interval = config.get("flink", {}).get(
            "checkpoint_interval_ms", 30000
        )
        self._max_pending_splits = config.get("performance", {}).get(
            "max_pending_splits", 5000
        )

        builder = FlinkOptionsBuilder(config)
        self.options = builder.build()
        self.sql_gen = SQLGenerator(self.options)

        logger.info(
            "StreamingReader initialized: check_interval=%ds, checkpoint=%dms, path=%s",
            self.check_interval,
            self.checkpoint_interval,
            self.options.get(FlinkOptionsBuilder.PATH, ""),
        )

    def generate_read_sql(
        self,
        schema: List[tuple],
        columns: Optional[List[str]] = None,
        where_clause: Optional[str] = None,
    ) -> Dict[str, str]:
        """Generate the SQL statements needed for a streaming read.

        Note: Streaming reads do not support LIMIT clauses since they
        run continuously.

        Args:
            schema: List of (column_name, column_type) tuples.
            columns: Columns to select (None = all).
            where_clause: Optional WHERE filter.

        Returns:
            Dictionary with keys 'create_table' and 'select_query'.
        """
        ddl = self.sql_gen.create_table_ddl(schema=schema)
        query = self.sql_gen.select_query(
            columns=columns,
            where_clause=where_clause,
        )

        logger.info(
            "Generated streaming read SQL: check_interval=%ds, columns=%s",
            self.check_interval,
            columns or "all",
        )

        return {"create_table": ddl, "select_query": query}

    def generate_set_statements(self) -> List[str]:
        """Generate Flink SQL SET statements for streaming execution.

        Returns:
            List of SET statements to configure the Flink session for streaming.
        """
        statements = [
            "SET 'execution.runtime-mode' = 'streaming';",
            f"SET 'execution.checkpointing.interval' = '{self.checkpoint_interval}ms';",
        ]
        return statements

    def describe(self) -> str:
        """Return a human-readable description of this reader's configuration.

        Returns:
            Formatted description string.
        """
        lines = [
            "Streaming Reader Configuration",
            "=" * 40,
            f"  Table Path:          {self.options.get(FlinkOptionsBuilder.PATH, 'N/A')}",
            f"  Query Type:          {self.options.get(FlinkOptionsBuilder.QUERY_TYPE, 'snapshot')}",
            f"  Check Interval:      {self.check_interval}s",
            f"  Checkpoint Interval: {self.checkpoint_interval}ms",
            f"  Max Pending Splits:  {self._max_pending_splits}",
            f"  Skip Compaction:     {self.options.get(FlinkOptionsBuilder.READ_STREAMING_SKIP_COMPACT, 'true')}",
            f"  Skip Clustering:     {self.options.get(FlinkOptionsBuilder.READ_STREAMING_SKIP_CLUSTERING, 'true')}",
            "=" * 40,
        ]
        return "\n".join(lines)

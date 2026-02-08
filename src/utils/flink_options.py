"""
Flink connector option builder for Hudi tables.

Translates pipeline configuration into Hudi Flink connector WITH-clause options,
mirroring the FlinkOptions constants from the Apache Hudi source:
  hudi-flink-datasource/hudi-flink/src/main/java/org/apache/hudi/configuration/FlinkOptions.java
"""

import logging
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)


class FlinkOptionsBuilder:
    """Builds a Flink connector WITH-clause options map from pipeline configuration.

    The resulting dictionary maps Hudi Flink connector option keys to their values,
    suitable for use in Flink SQL CREATE TABLE statements or programmatic table API calls.

    Example:
        >>> builder = FlinkOptionsBuilder(config)
        >>> options = builder.build()
        >>> print(options["read.start-commit"])
        '20240101120000'
    """

    # Hudi Flink connector option key constants (from FlinkOptions.java)
    PATH = "path"
    TABLE_TYPE = "table.type"
    TABLE_NAME = "hoodie.table.name"
    QUERY_TYPE = "hoodie.datasource.query.type"
    READ_AS_STREAMING = "read.streaming.enabled"
    READ_START_COMMIT = "read.start-commit"
    READ_END_COMMIT = "read.end-commit"
    READ_STREAMING_CHECK_INTERVAL = "read.streaming.check-interval"
    READ_STREAMING_SKIP_COMPACT = "read.streaming.skip_compaction"
    READ_STREAMING_SKIP_CLUSTERING = "read.streaming.skip_clustering"
    READ_STREAMING_SKIP_INSERT_OVERWRITE = "read.streaming.skip_insert_overwrite"
    READ_TASKS = "read.tasks"
    READ_COMMITS_LIMIT = "read.commits.limit"
    READ_DATA_SKIPPING_ENABLED = "read.data.skipping.enabled"
    METADATA_ENABLED = "hoodie.metadata.enabled"
    MERGE_TYPE = "hoodie.datasource.merge.type"
    READ_UTC_TIMEZONE = "read.utc-timezone"

    def __init__(self, config: Dict[str, Any]) -> None:
        """Initialize the builder with pipeline configuration.

        Args:
            config: Pipeline configuration dictionary loaded from YAML.
        """
        self._config = config
        self._options: Dict[str, str] = {}

    def build(self) -> Dict[str, str]:
        """Build the complete Flink connector options map.

        Returns:
            Dictionary of option key-value pairs for the Hudi Flink connector.
        """
        self._options = {}

        self._set_table_options()
        self._set_query_options()
        self._set_execution_options()
        self._set_performance_options()
        self._set_merge_options()
        self._set_filter_options()
        self._set_schema_options()

        logger.info(
            "Built Flink options: query_type=%s, execution_mode=%s, table_path=%s",
            self._options.get(self.QUERY_TYPE, "snapshot"),
            "streaming" if self._options.get(self.READ_AS_STREAMING) == "true" else "batch",
            self._options.get(self.PATH, ""),
        )
        return dict(self._options)

    def _set_table_options(self) -> None:
        table_cfg = self._config.get("hudi", {}).get("table", {})
        self._set(self.PATH, table_cfg.get("path"))
        self._set(self.TABLE_TYPE, table_cfg.get("type", "COPY_ON_WRITE"))
        self._set(self.TABLE_NAME, table_cfg.get("name", "hudi_table"))

    def _set_query_options(self) -> None:
        query_cfg = self._config.get("query", {})
        self._set(self.QUERY_TYPE, query_cfg.get("type", "snapshot"))

        start_commit = query_cfg.get("start_commit")
        if start_commit is not None:
            self._set(self.READ_START_COMMIT, str(start_commit))

        end_commit = query_cfg.get("end_commit")
        if end_commit is not None:
            self._set(self.READ_END_COMMIT, str(end_commit))

        commits_limit = query_cfg.get("commits_limit", 0)
        if commits_limit > 0:
            self._set(self.READ_COMMITS_LIMIT, str(commits_limit))

    def _set_execution_options(self) -> None:
        flink_cfg = self._config.get("flink", {})
        exec_mode = flink_cfg.get("execution_mode", "BATCH")
        is_streaming = exec_mode == "STREAMING"
        self._set(self.READ_AS_STREAMING, str(is_streaming).lower())

        read_tasks = flink_cfg.get("read_tasks", 0)
        if read_tasks > 0:
            self._set(self.READ_TASKS, str(read_tasks))

        if is_streaming:
            interval = flink_cfg.get("streaming_check_interval_sec", 60)
            self._set(self.READ_STREAMING_CHECK_INTERVAL, str(interval))

    def _set_performance_options(self) -> None:
        perf_cfg = self._config.get("performance", {})
        self._set(
            self.READ_DATA_SKIPPING_ENABLED,
            str(perf_cfg.get("data_skipping_enabled", False)).lower(),
        )
        self._set(
            self.METADATA_ENABLED,
            str(perf_cfg.get("metadata_enabled", True)).lower(),
        )

    def _set_merge_options(self) -> None:
        merge_cfg = self._config.get("merge", {})
        self._set(self.MERGE_TYPE, merge_cfg.get("type", "payload_combine"))

    def _set_filter_options(self) -> None:
        filter_cfg = self._config.get("filters", {})
        self._set(
            self.READ_STREAMING_SKIP_COMPACT,
            str(filter_cfg.get("skip_compaction", True)).lower(),
        )
        self._set(
            self.READ_STREAMING_SKIP_CLUSTERING,
            str(filter_cfg.get("skip_clustering", True)).lower(),
        )
        self._set(
            self.READ_STREAMING_SKIP_INSERT_OVERWRITE,
            str(filter_cfg.get("skip_insert_overwrite", False)).lower(),
        )

    def _set_schema_options(self) -> None:
        schema_cfg = self._config.get("schema", {})
        self._set(
            self.READ_UTC_TIMEZONE,
            str(schema_cfg.get("utc_timezone", True)).lower(),
        )

    def _set(self, key: str, value: Optional[str]) -> None:
        if value is not None:
            self._options[key] = str(value)


def is_incremental_query(options: Dict[str, str]) -> bool:
    """Determine if the query is incremental based on the connector options.

    Mirrors OptionsResolver.isIncrementalQuery from:
      hudi-flink-datasource/hudi-flink/src/main/java/org/apache/hudi/configuration/OptionsResolver.java:L391-393

    Args:
        options: Flink connector options dictionary.

    Returns:
        True if the query is incremental (start or end commit is set).
    """
    return (
        FlinkOptionsBuilder.READ_START_COMMIT in options
        or FlinkOptionsBuilder.READ_END_COMMIT in options
    )

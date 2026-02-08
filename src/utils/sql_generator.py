"""
Flink SQL statement generator for Hudi table operations.

Generates CREATE TABLE DDL, SELECT queries, and helper SQL statements
for reading Hudi tables through the Flink SQL gateway or embedded SQL environment.
"""

import logging
from typing import Any, Dict, List, Optional, Tuple

logger = logging.getLogger(__name__)


class SQLGenerator:
    """Generates Flink SQL statements for Hudi table read operations.

    This generator produces SQL statements compatible with the Hudi Flink connector,
    using the options defined in FlinkOptions.java.

    Example:
        >>> gen = SQLGenerator(config)
        >>> ddl = gen.create_table_ddl(schema=[("id", "INT"), ("name", "STRING")])
        >>> print(ddl)
        CREATE TABLE hudi_trips (
          id INT,
          name STRING
        ) WITH (
          'connector' = 'hudi',
          'path' = 'hdfs:///user/hudi/my_hudi_table',
          ...
        );
    """

    def __init__(self, flink_options: Dict[str, str]) -> None:
        """Initialize with Flink connector options.

        Args:
            flink_options: Dictionary of Hudi Flink connector options.
        """
        self._options = flink_options

    def create_table_ddl(
        self,
        schema: List[Tuple[str, str]],
        table_name: Optional[str] = None,
        partition_columns: Optional[List[str]] = None,
    ) -> str:
        """Generate a CREATE TABLE DDL statement for a Hudi table.

        Args:
            schema: List of (column_name, column_type) tuples defining the table schema.
            table_name: Override table name (defaults to hoodie.table.name from options).
            partition_columns: List of column names used for partitioning.

        Returns:
            Complete Flink SQL CREATE TABLE statement.
        """
        name = table_name or self._options.get("hoodie.table.name", "hudi_table")

        # Build column definitions
        columns = ",\n  ".join(f"`{col}` {dtype}" for col, dtype in schema)

        # Build WITH clause
        with_entries = []
        with_entries.append("'connector' = 'hudi'")
        for key, value in sorted(self._options.items()):
            escaped_value = value.replace("'", "''")
            with_entries.append(f"'{key}' = '{escaped_value}'")
        with_clause = ",\n  ".join(with_entries)

        # Build PARTITIONED BY clause
        partition_clause = ""
        if partition_columns:
            cols = ", ".join(f"`{c}`" for c in partition_columns)
            partition_clause = f"\nPARTITIONED BY ({cols})"

        ddl = (
            f"CREATE TABLE `{name}` (\n"
            f"  {columns}\n"
            f"){partition_clause}\n"
            f"WITH (\n"
            f"  {with_clause}\n"
            f");"
        )

        logger.info("Generated CREATE TABLE DDL for table '%s'", name)
        logger.debug("DDL:\n%s", ddl)
        return ddl

    def select_query(
        self,
        columns: Optional[List[str]] = None,
        table_name: Optional[str] = None,
        where_clause: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> str:
        """Generate a SELECT query for reading from the Hudi table.

        Args:
            columns: List of column names to select (None = all).
            table_name: Override table name.
            where_clause: Optional WHERE condition string.
            limit: Optional LIMIT clause value.

        Returns:
            Flink SQL SELECT statement.
        """
        name = table_name or self._options.get("hoodie.table.name", "hudi_table")
        cols = ", ".join(f"`{c}`" for c in columns) if columns else "*"

        query = f"SELECT {cols}\nFROM `{name}`"

        if where_clause:
            query += f"\nWHERE {where_clause}"

        if limit is not None and limit > 0:
            query += f"\nLIMIT {limit}"

        query += ";"

        logger.debug("Generated SELECT query:\n%s", query)
        return query

    def drop_table(self, table_name: Optional[str] = None) -> str:
        """Generate a DROP TABLE IF EXISTS statement.

        Args:
            table_name: Override table name.

        Returns:
            Flink SQL DROP TABLE statement.
        """
        name = table_name or self._options.get("hoodie.table.name", "hudi_table")
        return f"DROP TABLE IF EXISTS `{name}`;"

    def show_table_options(self) -> str:
        """Format the current connector options as a readable string.

        Returns:
            Human-readable formatted options string.
        """
        lines = ["Hudi Flink Connector Options:"]
        lines.append("-" * 60)
        for key in sorted(self._options):
            lines.append(f"  {key}: {self._options[key]}")
        lines.append("-" * 60)
        return "\n".join(lines)

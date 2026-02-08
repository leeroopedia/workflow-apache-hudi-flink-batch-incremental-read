"""
Configuration loader for pipeline settings.

Loads YAML configuration files and merges them with command-line overrides.
"""

import logging
from pathlib import Path
from typing import Any, Dict, Optional

import yaml

logger = logging.getLogger(__name__)


def load_config(config_path: str, overrides: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Load configuration from a YAML file with optional overrides.

    Args:
        config_path: Path to the YAML configuration file.
        overrides: Dictionary of key-value pairs to override config values.
            Keys use dot notation (e.g., "query.type" overrides config["query"]["type"]).

    Returns:
        Merged configuration dictionary.

    Raises:
        FileNotFoundError: If the configuration file does not exist.
        yaml.YAMLError: If the configuration file has invalid YAML syntax.
    """
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Configuration file not found: {config_path}")

    logger.info("Loading configuration from %s", config_path)
    with open(path, "r") as f:
        config = yaml.safe_load(f)

    if config is None:
        config = {}

    if overrides:
        for key, value in overrides.items():
            _set_nested(config, key, value)
            logger.debug("Override applied: %s = %s", key, value)

    _validate_config(config)
    return config


def _set_nested(d: Dict[str, Any], key: str, value: Any) -> None:
    """Set a value in a nested dictionary using dot notation.

    Args:
        d: The dictionary to update.
        key: Dot-separated key path (e.g., "query.type").
        value: The value to set.
    """
    keys = key.split(".")
    for k in keys[:-1]:
        d = d.setdefault(k, {})
    d[keys[-1]] = value


def _validate_config(config: Dict[str, Any]) -> None:
    """Validate required configuration fields.

    Args:
        config: The configuration dictionary to validate.

    Raises:
        ValueError: If required fields are missing or have invalid values.
    """
    # Validate table path
    table_path = config.get("hudi", {}).get("table", {}).get("path")
    if not table_path:
        raise ValueError("hudi.table.path is required")

    # Validate query type
    query_type = config.get("query", {}).get("type", "snapshot")
    valid_types = {"snapshot", "incremental", "read_optimized"}
    if query_type not in valid_types:
        raise ValueError(
            f"query.type must be one of {valid_types}, got '{query_type}'"
        )

    # Validate table type
    table_type = config.get("hudi", {}).get("table", {}).get("type", "COPY_ON_WRITE")
    valid_table_types = {"COPY_ON_WRITE", "MERGE_ON_READ"}
    if table_type not in valid_table_types:
        raise ValueError(
            f"hudi.table.type must be one of {valid_table_types}, got '{table_type}'"
        )

    # Validate execution mode
    exec_mode = config.get("flink", {}).get("execution_mode", "BATCH")
    valid_modes = {"BATCH", "STREAMING"}
    if exec_mode not in valid_modes:
        raise ValueError(
            f"flink.execution_mode must be one of {valid_modes}, got '{exec_mode}'"
        )

    # Validate merge type
    merge_type = config.get("merge", {}).get("type", "payload_combine")
    valid_merge_types = {"skip_merge", "payload_combine", "record_position_merge"}
    if merge_type not in valid_merge_types:
        raise ValueError(
            f"merge.type must be one of {valid_merge_types}, got '{merge_type}'"
        )

    logger.debug("Configuration validation passed")

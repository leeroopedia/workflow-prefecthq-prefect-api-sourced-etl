"""Load and merge pipeline configuration from YAML files.

Provides a single ``load_config`` helper that reads a YAML config file
and returns a plain dictionary.  CLI arguments can override individual
values after loading.

Example:
    >>> from src.utils.config import load_config
    >>> cfg = load_config("config/pipeline_config.yaml")
    >>> cfg["extraction"]["api_base"]
    'https://dev.to/api'
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml


def load_config(path: str | Path) -> dict[str, Any]:
    """Read a YAML configuration file and return it as a dictionary.

    Args:
        path: Path to the YAML config file.

    Returns:
        Parsed configuration dictionary.

    Raises:
        FileNotFoundError: If the config file does not exist.
    """
    config_path = Path(path)
    if not config_path.exists():
        raise FileNotFoundError(f"Configuration file not found: {config_path}")

    with open(config_path) as fh:
        return yaml.safe_load(fh)

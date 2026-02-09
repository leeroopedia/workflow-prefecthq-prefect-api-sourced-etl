#!/usr/bin/env python3
"""Run the API-Sourced ETL pipeline.

Usage:
    python scripts/run_pipeline.py
    python scripts/run_pipeline.py --config config/pipeline_config.yaml
    python scripts/run_pipeline.py --api-base https://dev.to/api --pages 5
    python scripts/run_pipeline.py --help
"""

from __future__ import annotations

import argparse
import logging
import sys
from pathlib import Path

# Ensure the project root is on sys.path so that ``src`` and ``pipelines``
# are importable regardless of where the script is invoked from.
_PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(_PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(_PROJECT_ROOT))

from pipelines.etl_flow import etl  # noqa: E402
from src.utils.config import load_config  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config",
        type=str,
        default="config/pipeline_config.yaml",
        help="Path to the YAML config file (default: config/pipeline_config.yaml)",
    )
    parser.add_argument(
        "--api-base",
        type=str,
        default=None,
        help="Override the REST API base URL",
    )
    parser.add_argument(
        "--pages",
        type=int,
        default=None,
        help="Override the number of pages to fetch",
    )
    parser.add_argument(
        "--per-page",
        type=int,
        default=None,
        help="Override the number of records per page",
    )
    parser.add_argument(
        "--output",
        type=str,
        default=None,
        help="Override the CSV output file path",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()

    # Load config file
    config_path = Path(args.config)
    if config_path.exists():
        cfg = load_config(config_path)
        logger.info("Loaded configuration from %s", config_path)
    else:
        logger.warning("Config file %s not found, using CLI args / defaults", config_path)
        cfg = {
            "extraction": {"api_base": "https://dev.to/api", "pages": 3, "per_page": 30, "timeout": 30},
            "transformation": {"columns": None},
            "loading": {"output_file": "data/output/devto_articles.csv"},
        }

    # Merge CLI overrides
    extraction = cfg.get("extraction", {})
    transformation = cfg.get("transformation", {})
    loading = cfg.get("loading", {})

    api_base = args.api_base or extraction.get("api_base", "https://dev.to/api")
    pages = args.pages or extraction.get("pages", 3)
    per_page = args.per_page or extraction.get("per_page", 30)
    timeout = extraction.get("timeout", 30)
    columns = transformation.get("columns")
    output_file = Path(args.output or loading.get("output_file", "data/output/devto_articles.csv"))

    logger.info(
        "Starting ETL: api_base=%s, pages=%d, per_page=%d, output=%s",
        api_base, pages, per_page, output_file,
    )

    etl(
        api_base=api_base,
        pages=pages,
        per_page=per_page,
        output_file=output_file,
        columns=columns,
        timeout=timeout,
    )

    logger.info("ETL pipeline completed successfully.")


if __name__ == "__main__":
    main()

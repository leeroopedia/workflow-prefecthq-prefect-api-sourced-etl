"""Prefect flow that orchestrates the Extract-Transform-Load pipeline.

This module defines the main ``etl`` flow which:

1. **Extracts** paginated JSON from a REST API (one task per page).
2. **Transforms** the raw records into a tidy pandas DataFrame.
3. **Loads** the DataFrame to a CSV file on disk.

Each step is a Prefect task with automatic retries and observability.
The flow surfaces all ``print()`` statements as structured logs via
Prefect's ``log_prints`` feature.

Example:
    Run directly::

        python -m pipelines.etl_flow

    Or import and call from another flow::

        from pipelines.etl_flow import etl
        etl(api_base="https://dev.to/api", pages=3, per_page=30, output_file=Path("out.csv"))
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from prefect import flow

from src.extractors.api_extractor import fetch_page
from src.loaders.csv_loader import save_csv
from src.transformers.dataframe_transformer import to_dataframe


@flow(name="devto_etl", log_prints=True)
def etl(
    api_base: str,
    pages: int,
    per_page: int,
    output_file: Path,
    columns: list[str] | None = None,
    timeout: int = 30,
) -> None:
    """Run the end-to-end ETL for *pages* of articles.

    Args:
        api_base: Base URL of the REST API (e.g. ``https://dev.to/api``).
        pages: Number of pages to fetch from the paginated endpoint.
        per_page: Number of records to request per page.
        output_file: Destination path for the CSV output.
        columns: Optional list of column names to keep after transformation.
        timeout: HTTP request timeout in seconds.
    """
    # --- Extract: fetch each page as an independent task run ---
    raw_pages: list[list[dict[str, Any]]] = []
    for page_number in range(1, pages + 1):
        raw_pages.append(
            fetch_page(page_number, api_base, per_page, timeout=timeout)
        )

    # --- Transform: normalise JSON into a DataFrame ---
    df = to_dataframe(raw_pages, columns=columns)

    # --- Load: persist to CSV ---
    save_csv(df, output_file)


if __name__ == "__main__":
    etl(
        api_base="https://dev.to/api",
        pages=3,
        per_page=30,
        output_file=Path("data/output/devto_articles.csv"),
    )

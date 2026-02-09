"""Extract data from a paginated REST API.

This module provides a Prefect task that fetches a single page of JSON
data from a REST API endpoint.  Each page request is an independent task
invocation with automatic retries and escalating back-off, giving you
granular observability and resilience against transient network failures.

Example:
    >>> from src.extractors.api_extractor import fetch_page
    >>> articles = fetch_page(page=1, api_base="https://dev.to/api", per_page=30)
"""

from __future__ import annotations

from typing import Any

import httpx
from prefect import task


@task(retries=3, retry_delay_seconds=[2, 5, 15])
def fetch_page(
    page: int,
    api_base: str,
    per_page: int,
    timeout: int = 30,
) -> list[dict[str, Any]]:
    """Fetch a single page of articles from the API.

    Args:
        page: The 1-based page number to retrieve.
        api_base: Base URL of the REST API (e.g. ``https://dev.to/api``).
        per_page: Number of records to request per page.
        timeout: HTTP request timeout in seconds.

    Returns:
        A list of article dictionaries for the requested page.

    Raises:
        httpx.HTTPStatusError: If the API returns a non-2xx status code,
            triggering Prefect's automatic retry logic.
    """
    url = f"{api_base}/articles"
    params: dict[str, int] = {"page": page, "per_page": per_page}
    print(f"Fetching page {page} ...")
    response = httpx.get(url, params=params, timeout=timeout)
    response.raise_for_status()
    return response.json()

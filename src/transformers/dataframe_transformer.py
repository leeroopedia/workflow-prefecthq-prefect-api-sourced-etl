"""Transform raw JSON records into a structured pandas DataFrame.

This module flattens nested JSON responses from a REST API and selects
only the columns relevant to downstream analysis.

Example:
    >>> from src.transformers.dataframe_transformer import to_dataframe
    >>> df = to_dataframe(raw_articles=[[{"id": 1, "title": "Hello"}]])
"""

from __future__ import annotations

from typing import Any

import pandas as pd
from prefect import task

DEFAULT_COLUMNS = [
    "id",
    "title",
    "published_at",
    "url",
    "comments_count",
    "positive_reactions_count",
    "tag_list",
    "user.username",
]


@task
def to_dataframe(
    raw_articles: list[list[dict[str, Any]]],
    columns: list[str] | None = None,
) -> pd.DataFrame:
    """Flatten and normalise nested JSON into a tidy DataFrame.

    Args:
        raw_articles: A list of pages, where each page is a list of
            article dictionaries as returned by the extraction step.
        columns: Column names to keep after normalisation.  Defaults to
            :data:`DEFAULT_COLUMNS` if not provided.

    Returns:
        A pandas DataFrame containing one row per article with only the
        selected columns.
    """
    selected_columns = columns or DEFAULT_COLUMNS

    # Flatten the list of pages into a single list of records
    records = [article for page in raw_articles for article in page]
    df = pd.json_normalize(records)

    # Keep only requested columns that exist in the data
    available = [c for c in selected_columns if c in df.columns]
    df = df[available]

    print(f"Transformed {len(df)} records with {len(available)} columns")
    return df

"""Load a DataFrame to CSV on disk.

This module persists a pandas DataFrame as a CSV file and logs a short
preview so operators can spot data-quality issues at a glance.

Example:
    >>> from src.loaders.csv_loader import save_csv
    >>> save_csv(df, Path("output.csv"))
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd
from prefect import task


@task
def save_csv(df: pd.DataFrame, path: Path) -> None:
    """Write a DataFrame to CSV and log a preview.

    The parent directory is created automatically if it does not exist.

    Args:
        df: The DataFrame to persist.
        path: Destination file path for the CSV output.
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(path, index=False)
    print(f"Saved {len(df)} rows -> {path}\n\nPreview:\n{df.head()}\n")

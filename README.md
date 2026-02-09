# API-Sourced ETL Pipeline

> Fetch JSON from a REST API, transform it into a structured pandas DataFrame, and load the result to CSV — all orchestrated by Prefect with automatic retries and observability.

## Overview

### What is this?

A production-ready ETL (Extract-Transform-Load) pipeline that pulls paginated data from any REST API, cleans and structures it using pandas, and saves the output as a CSV file. Prefect handles retries, logging, and monitoring so you can focus on the data, not the plumbing.

### Why use this?

Building reliable data pipelines from scratch means writing retry logic, error handling, logging, and scheduling code — often more boilerplate than business logic. This workflow wraps standard Python (httpx + pandas) in Prefect's orchestration layer, giving you automatic retries with exponential backoff, structured logging, and a UI dashboard with zero extra code.

### When to use this?

Use this workflow when you need to regularly pull structured data from a REST API and produce flat-file output for downstream analytics or BI tools.

**Example use cases:**

- Daily ingestion of article metrics from the Dev.to API for engagement dashboards
- Periodic extraction of product data from an e-commerce API into CSV for a data warehouse
- Pulling user activity logs from a SaaS API and loading them into a reporting pipeline

---

## Quick Start

### Prerequisites

- Python 3.10+
- A Prefect server (optional — the pipeline runs locally without one)

### Installation

```bash
git clone https://github.com/leeroopedia/workflow-prefecthq-prefect-api-sourced-etl.git
cd workflow-prefecthq-prefect-api-sourced-etl
pip install -r requirements.txt
```

### Basic Usage

```bash
# Run with default config (fetches 3 pages from Dev.to API)
python scripts/run_pipeline.py

# Run with custom settings
python scripts/run_pipeline.py --pages 5 --per-page 20 --output my_data.csv

# Run with a custom config file
python scripts/run_pipeline.py --config config/pipeline_config.yaml
```

---

## Project Structure

```
workflow-prefecthq-prefect-api-sourced-etl/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── pipeline_config.yaml       # Default pipeline parameters
├── src/
│   ├── __init__.py
│   ├── extractors/
│   │   ├── __init__.py
│   │   └── api_extractor.py       # Fetch pages from a REST API
│   ├── transformers/
│   │   ├── __init__.py
│   │   └── dataframe_transformer.py  # Normalise JSON to DataFrame
│   ├── loaders/
│   │   ├── __init__.py
│   │   └── csv_loader.py          # Persist DataFrame to CSV
│   └── utils/
│       ├── __init__.py
│       └── config.py              # YAML config loader
├── pipelines/
│   ├── __init__.py
│   └── etl_flow.py                # Prefect flow orchestrating E-T-L
├── scripts/
│   └── run_pipeline.py            # CLI entry point
└── tests/
    ├── __init__.py
    └── test_transformer.py        # Unit tests for the transform step
```

**Why this structure?**

The repository follows ETL domain conventions by separating extractors, transformers, and loaders into their own modules. Each responsibility lives in its own directory, making it straightforward to swap out a loader (e.g. replace CSV with a database writer) or add a new extractor without touching unrelated code. The `pipelines/` directory holds the Prefect flow that wires the steps together, while `scripts/` provides a user-facing CLI entry point.

---

## Configuration

All parameters can be set in `config/pipeline_config.yaml` or overridden via CLI flags.

### Key Parameters

| Parameter | Config Key | CLI Flag | Default | Description |
|-----------|-----------|----------|---------|-------------|
| API base URL | `extraction.api_base` | `--api-base` | `https://dev.to/api` | Base URL of the target REST API |
| Pages | `extraction.pages` | `--pages` | `3` | Number of pages to fetch |
| Per page | `extraction.per_page` | `--per-page` | `30` | Records per page |
| Timeout | `extraction.timeout` | — | `30` | HTTP timeout in seconds |
| Columns | `transformation.columns` | — | See config | Columns to keep after normalisation |
| Output file | `loading.output_file` | `--output` | `data/output/devto_articles.csv` | CSV output path |

---

## Detailed Usage

### Step-by-Step Guide

1. **Configure** — Edit `config/pipeline_config.yaml` or pass CLI flags to set the API endpoint, pagination, and output path.

2. **Extract** — The pipeline fetches each page from the API as a separate Prefect task. Failed requests are retried up to 3 times with escalating delays (2s, 5s, 15s).

3. **Transform** — All pages are merged into a single list, normalised into a flat pandas DataFrame via `json_normalize`, and filtered to the configured columns.

4. **Load** — The DataFrame is written to CSV. A preview of the first 5 rows is logged so you can verify data quality immediately.

### Adapting to a Different API

To point this pipeline at a different REST API:

1. Update `extraction.api_base` in the config to your API's base URL.
2. The extractor expects the API to return a JSON array at `{api_base}/articles`. If your endpoint path differs, update `src/extractors/api_extractor.py`.
3. Adjust `transformation.columns` to match the fields returned by your API.

### Monitoring with Prefect UI

If you have a Prefect server running (`prefect server start`), each pipeline run appears in the dashboard with:

- Per-task timing and status (success, retried, failed)
- Logged output from each step
- Retry history for failed API calls

---

## Development

### Running Tests

```bash
pytest tests/ -v
```

### Syntax Check

```bash
python -m py_compile src/extractors/api_extractor.py
python -m py_compile src/transformers/dataframe_transformer.py
python -m py_compile src/loaders/csv_loader.py
python -m py_compile pipelines/etl_flow.py
```

---

## References

- [Prefect Documentation](https://docs.prefect.io) — Orchestration framework
- [httpx Documentation](https://www.python-httpx.org) — HTTP client
- [pandas Documentation](https://pandas.pydata.org/docs) — Data transformation
- [Dev.to API](https://developers.forem.com/api) — Default data source used in this example
- [Source Implementation](https://github.com/PrefectHQ/prefect) — Original Prefect examples repository

---

## License

This project is provided under the [MIT License](https://opensource.org/licenses/MIT).

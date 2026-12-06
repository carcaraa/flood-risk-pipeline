# flood-risk-pipeline

Side project: pulling FEMA flood insurance data, Zillow home values and FRED mortgage
rates into one place to see whether flood claims show up in home prices.

Work in progress, see [ROADMAP.md](ROADMAP.md).

## Stack

Python, uv, Parquet, DuckDB, GitHub Actions. 

Planned: dbt, S3, Terraform, Snowflake,
Airflow, Tableau.

On every PR, CI also generates an SBOM (CycloneDX) from `uv.lock` and runs pip-audit
to check dependencies for known vulnerabilities.

## Running it

```bash
pip install uv
uv sync --extra dev
uv run pytest
uv run flood-pipeline ingest nfip-claims --state NJ --max-pages 2
```

Data lands in `data/raw/` as Parquet.

## Data

- NFIP claims and policies: OpenFEMA API v3, no key needed
- Zillow Home Value Index (ZHVI)
- FRED

## Notes on the ingestion

- Incremental on `asOfDate`. I filter with `>=` instead of `>` because a lot of rows
  share the same `asOfDate`, so `>` could skip some. That creates a few duplicates at the
  boundary, which get removed in staging by deduping on `id`.
- Each run writes to a folder named after the window it pulled (`since=...`), so
  rerunning the same window overwrites instead of duplicating.
- Files go to a temp folder first and get moved at the end, so a failed run doesn't
  leave half a partition behind.
- `--max-pages` is only for testing. It doesn't update the watermark, since pages are
  ordered by `id`, not by date.
- A weekly GitHub Action makes a small request to the real API to catch schema changes.
  FEMA already moved these datasets from v2 to v3 this year.

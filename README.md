# flood-risk-pipeline

Side project: pulling FEMA flood insurance data, Zillow home values and FRED mortgage
rates into one place to see whether flood claims show up in home prices.

Work in progress, see [ROADMAP.md](ROADMAP.md).

## Stack

Python, uv, Parquet, DuckDB, GitHub Actions.

Dashboard in Power BI. Planned: dbt on DuckDB.

On every PR, CI also generates an SBOM (CycloneDX) from `uv.lock` and runs pip-audit
to check dependencies for known vulnerabilities.

## Dashboard

2.7 million claims from 1978 to 2026, by year and state:

![Overview page: claims by year and total paid by state](dashboard/images/overview.png)

Ten flood events account for 28% of the claims and 58% of the money paid:

![Flood events page: ten largest events by number of claims](dashboard/images/flood-events.png)

The report is in `dashboard/flood_claims.pbip`. The data is not in the repo: run
`notebooks/03_export_powerbi.ipynb` first, then change the file path in Power Query.

## Running it

Install [uv](https://docs.astral.sh/uv/getting-started/installation/) first. You don't need Python
installed: uv downloads the version in `.python-version` if it's missing.

```bash
# Windows
winget install astral-sh.uv

# macOS / Linux
curl -LsSf https://astral.sh/uv/install.sh | sh
```

Then open a new terminal (in VS Code, restart VS Code itself), otherwise `uv` won't be found.

```bash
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

- NFIP claims are published as a full snapshot: every record has the same `asOfDate`,
  which only changes when FEMA republishes the dataset. So instead of incremental loads,
  each run asks the API for the current snapshot date and skips the download if that
  snapshot is already loaded.
- Each snapshot goes to its own folder (`snapshot=2026-11-16`). Reloading the same
  snapshot replaces the folder instead of duplicating it.
- If FEMA publishes a new snapshot in the middle of a download, the run stops and the
  partial folder is thrown away. Running again picks up the new snapshot.
- Files go to a temp folder first and get moved at the end, so a failed run doesn't
  leave half a partition behind.
- `--max-pages` is only for testing. A sample run doesn't mark the snapshot as loaded,
  otherwise the next full run would skip the download.
- A weekly GitHub Action makes a few small requests to the real API to catch schema
  changes, and checks that the dataset is still a single snapshot. FEMA already moved
  these datasets from v2 to v3 this year.

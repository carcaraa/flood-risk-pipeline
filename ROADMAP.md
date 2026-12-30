# Roadmap

Rough plan for this project. I'm working on it on evenings and weekends, so there are no
real dates and things will probably change as I go.

The question I want to answer: do homes in ZIP codes with a lot of flood insurance claims
appreciate more slowly than homes in ZIP codes with few claims?

Focus changed in December: this is now an analytics engineering project. Ingestion stays
simple and local, and the time goes into modeling, testing and the analysis itself.

## 1. Ingestion

- [x] OpenFEMA NFIP claims (v3 API)
- [x] Snapshot loads (the dataset is republished whole, see Notes)
- [x] Unit tests with mocked HTTP
- [x] CI: lint, tests, Docker build, uv lock file, SBOM and dependency audit
- [x] Weekly contract check against the real API
- [x] Full load of claims (all states, 2.7M rows)
- [ ] Zillow ZHVI by ZIP code (monthly CSV)
- [ ] FRED 30-year mortgage rate
- [ ] NFIP policies (maybe, if the analysis needs exposure and not just claims)

## 2. Exploratory analysis

- [ ] Profile every column: types, nulls, ranges, distinct values
- [ ] Data quality: duplicated ids, negative amounts, impossible dates
- [x] How many claims have a usable `reportedZipCode`? 97.9%, so the join stays on ZIP (see Notes)
- [x] Claims and paid amounts by year, state and flood event
- [ ] Write the findings in the notebook, not just the queries

Open questions:
- Zillow starts in 2000, but 38% of the claims (1,040,310) are older. Do they count as
  flood history when I rank ZIPs by claims, or do I only use claims from 2000 on?

## 3. Transformations (dbt + DuckDB)

- [ ] dbt project on DuckDB, reading the raw Parquet files
- [ ] Staging: cast types based on the EDA, fix codes with leading zeros, dedupe claims on `id`
- [ ] Intermediate: claims aggregated by ZIP and month, ZHVI reshaped from wide to long
- [ ] Mart at ZIP x month: claims, paid amounts, ZHVI, mortgage rate
- [ ] dbt tests (unique, not_null, relationships) + a few unit tests
- [ ] Docs with `dbt docs generate`
- [ ] Run `dbt build` in CI

## 4. Dashboard

- [x] First version on a DuckDB export: overview and flood events pages
- [ ] Dashboard on top of the mart
- [ ] Compare home value growth in high-claim vs low-claim ZIP codes

## 5. Write-up

- [ ] Answer the question in the README, with numbers and the main caveats

## Not doing

- S3, Terraform, Snowflake, Airflow: they don't help answer the question, and everything
  runs fine locally with DuckDB. Infra work would take time away from modeling.
- Enforcing a schema at ingestion: raw stays as the API sends it, types are handled in
  dbt staging.
- Kafka / streaming: this data changes a few times a year at most
- Spark: 2M rows is fine in DuckDB
- Kubernetes

## Notes

- NFIP v2 endpoints (`FimaNfipClaims`, `FimaNfipPolicies`) were frozen in June 2026.
  Using v3 (`NfipClaims`, `NfipPolicies`).
- NFIP claims are a full snapshot: every record has the same `asOfDate` (checked the
  oldest record across the whole dataset, 2026-11-16). Incremental loads on `asOfDate`
  don't work for this source, so the pipeline loads whole snapshots instead.
- In the NJ sample, 5 columns came back all-null, so their types were inferred as null.
  Something to handle in staging.
- `reportedZipCode` is never null, but 55,827 claims have an empty string instead of a ZIP,
  so `null_percentage` in `SUMMARIZE` shows 0%. 93% of them are from before 1990, and only
  581 (0.03%) are from 2000 on, when Zillow starts. Another 364 come as a ZIP+4 or lost
  the leading zero. I count a ZIP as usable when it has 5 digits and is between 00501 and
  99950. Claims without one stay in staging and are left out of the ZIP-level mart.

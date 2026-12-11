# Roadmap

Rough plan for this project. I'm working on it on evenings and weekends, so there are no
real dates and things will probably change as I go.

The question I want to answer: do homes in ZIP codes with a lot of flood insurance claims
appreciate more slowly than homes in ZIP codes with few claims?

## 1. Ingestion

- [x] OpenFEMA NFIP claims (v3 API)
- [x] Incremental loads on `asOfDate`
- [x] Unit tests with mocked HTTP
- [ ] Full load of claims (~2M rows), check how long it takes
- [ ] NFIP policies
- [ ] Zillow ZHVI by ZIP code (monthly CSV)
- [ ] FRED 30-year mortgage rate
- [ ] Enforce schema at ingestion (5 columns came as all-null in the NJ sample, so types were inferred as null)

Open questions:
- How many claims have a null `reportedZipCode`? If it's a lot, I may have to join on
  county instead of ZIP.
- Zillow updates on the 16th of each month. Worth automating the download, or is a manual
  pull fine?

## 2. Storage / infra

- [ ] Move raw files from local disk to S3
- [ ] Terraform for the bucket and IAM user (first time using Terraform)
- [ ] Keep the watermark file in S3 instead of local JSON

## 3. Transformations

- [ ] dbt project running on DuckDB locally
- [ ] Staging models, dedupe claims on `id` (keep latest `asOfDate`)
- [ ] Mart at ZIP x month: claims, paid amounts, ZHVI, mortgage rate
- [ ] dbt tests + a couple of unit tests
- [ ] Run `dbt build` in CI

## 4. Warehouse + orchestration

- [ ] Snowflake
- [ ] Deploy dbt to Snowflake on merge to main
- [ ] Airflow DAG for the monthly run

## 5. Dashboard

- [ ] Tableau Public dashboard on top of the final mart
- [ ] Write up what I found

## Not doing (for now)

- Kafka / streaming: this data changes monthly at best
- Spark: 2M rows is fine in DuckDB
- Kubernetes

## Notes

- NFIP v2 endpoints (`FimaNfipClaims`, `FimaNfipPolicies`) were frozen in June 2026.
  Using v3 (`NfipClaims`, `NfipPolicies`).
- NFIP claims are a full snapshot: every record has the same asOfDate (checked the oldest record across the whole dataset, 2026-11-16). Incremental loads on asOfDate don't work for this source. Switching to snapshot loads.

# Fabric Data Quality & Observability Platform

[![CI](https://github.com/kamilsoszka/11_Fabric_Data_Quality_Dev/actions/workflows/ci.yml/badge.svg)](https://github.com/kamilsoszka/11_Fabric_Data_Quality_Dev/actions/workflows/ci.yml)
![Microsoft Fabric](https://img.shields.io/badge/Microsoft-Fabric-0078D4)
![PySpark](https://img.shields.io/badge/PySpark-Delta%20Lake-E25A1C)
![License](https://img.shields.io/badge/license-MIT-green)

A production-style data quality and observability platform on Microsoft Fabric, built on NYC Yellow Taxi trip data (PySpark, Delta Lake, OneLake, Data Factory, GitHub Actions, Deployment Pipelines).

## TL;DR

- **Problem:** successful ingestion does not mean trustworthy data. Records can be incomplete, inconsistent or silently lost between layers.
- **Solution:** every record is validated against 9 explicit rules and routed to **Silver** (passed) or **Quarantine** (failed, with the failed rule names). Every run is audited in monitoring tables.
- **Result:** 3,724,889 Bronze records = 3,724,888 Silver + 1 Quarantine, **reconciliation difference 0**, 9/9 negative tests passed, 23/23 schema checks passed, identical results in Dev and Test.

| Metric | Value |
|---|---|
| Records processed | 3,724,889 (January 2026, `source_period = 2026-01`) |
| Quality rules | 9, centralized in one shared notebook |
| Negative tests | 9/9 passed (one synthetic invalid record per rule) |
| Schema contract | 23/23 columns validated |
| Freshness SLA | 24 h threshold, `PASSED` |
| Environments | Development and Test (Deployment Pipeline) |
| CI | GitHub Actions: `Pytest` + `Ruff` on every push |

## Architecture

```text
NYC TLC Parquet file
        |
        v
OneLake Files/01_raw
        |
        v
01_bronze.yellow_taxi_trips
        |
        v
PySpark quality validation (%run _shared_rules)
        |
        +-----------------------------+
        |                             |
        v                             v
02_silver.yellow_taxi_trips   03_quarantine.yellow_taxi_trips
        |                             |
        +--------------+--------------+
                       |
                       v
             04_monitoring tables
```

## Screenshots

![Lakehouse quality layers](docs/images/01_lakehouse_quality_layers.png)
![Data quality pipeline and error handling](docs/images/02_quality_pipeline_error_handling.png)
![Workspace synchronized with GitHub](docs/images/03_workspace_git_synced.png)

## Key Engineering Decisions

| Decision | Why |
|---|---|
| Single Source of Truth for rules (`_shared_rules.Notebook` via `%run`) | Production pipeline and negative tests use the same definitions, so they cannot drift apart. |
| Quarantine instead of dropping bad records | Nothing is lost silently; failed rules are stored per record. |
| Reconciliation `Bronze = Silver + Quarantine` | Detects record loss across routing steps. |
| Explicit 23-column schema contract | Fails fast on renamed, reordered, retyped, missing or unexpected columns. |
| Datetime normalized to Spark `timestamp` | Source `timestamp_ntz` is exposed as `datetime2` in the Fabric SQL analytics endpoint. |
| Optional-field nulls profiled, not rejected | Five columns share the same 29.21% null pattern (1,088,058 rows); treated as optional by the business contract. |
| Negative monetary values retained | Concentrated in payment types linked to adjustments and reversals, so the sign alone is not a defect. |

## Data Quality Rules

| Rule | Validation |
|---|---|
| `VENDOR_ID_NULL` | `VendorID` must not be null |
| `PICKUP_DATETIME_NULL` | Pickup timestamp must not be null |
| `DROPOFF_DATETIME_NULL` | Drop-off timestamp must not be null |
| `DROPOFF_BEFORE_PICKUP` | Drop-off must not precede pickup |
| `NEGATIVE_TRIP_DISTANCE` | Trip distance must not be negative |
| `PICKUP_LOCATION_NULL` | Pickup location must not be null |
| `DROPOFF_LOCATION_NULL` | Drop-off location must not be null |
| `FARE_AMOUNT_NULL` | Fare amount must not be null |
| `TOTAL_AMOUNT_NULL` | Total amount must not be null |

Each record receives `_failed_rules`, `_quality_status`, `_quality_run_id` and `_quality_checked_at`.

Production result: 1 record failed `DROPOFF_BEFORE_PICKUP` and was routed to Quarantine.

## Observability

Schema `04_monitoring` holds both current snapshots and run history. Every production run gets a unique `run_id`.

| Table | Purpose |
|---|---|
| `quality_run_summary` | Passed and quarantined record counts |
| `quality_rule_results` | Current rule-level failures |
| `quality_rule_history` | Rule-level results by run |
| `pipeline_run_history` | Historical pipeline executions |
| `freshness_sla_results` | Data age and SLA status |
| `reconciliation_results` | Bronze / Silver / Quarantine reconciliation |
| `schema_validation_results` | Column-level contract validation |
| `negative_test_results` | Persisted negative-test results |

The 24 h freshness SLA measures ingestion recency relative to pipeline execution time, not publication delay of the external source.

## Orchestration and Error Handling

`06_data_quality_pipeline` (Fabric Data Factory) passes `source_period` to the notebooks, applies retry policies for transient faults and routes failures through an explicit `On failure` path (`Quality_Pipeline_Failed`, error code `DQ_PIPELINE_FAILED`). Any monthly partition can be processed without code changes.

## CI/CD

```text
Local dev --> GitHub (main) --> GitHub Actions (Pytest + Ruff)
                  |
                  +--> Fabric Git integration (Dev workspace)
                              |
                              +--> Deployment Pipeline --> Test workspace
```

| Layer | Tooling |
|---|---|
| Unit tests | `Pytest` (`tests/test_quality_rules.py`), runs locally and in CI without a Spark cluster |
| Lint and format | `Ruff`, configured in `pyproject.toml` |
| CI workflow | `.github/workflows/ci.yml`, triggered on every push |
| Environments | `11_Fabric_Data_Quality_Dev` and `11_Fabric_Data_Quality_Test`, pipeline `fabric-data-quality-deployment` |
| Git integration | Dev workspace synchronized with `main`, 0 pending changes |

Lakehouse data is not moved by the Deployment Pipeline; it is recreated in Test by running the notebooks.

## Fabric Items

| Item | Type | Purpose |
|---|---|---|
| `_shared_rules` | Notebook | The nine quality rules (Single Source of Truth) |
| `00_setup_environment` | Notebook | Creates ordered Lakehouse schemas |
| `01_ingest_taxi_data` | Notebook | Downloads, type-normalizes and ingests the Parquet source |
| `02_profile_data` | Notebook | Profiles schema and missing values |
| `03_negative_tests` | Notebook | Runs and persists the nine negative tests |
| `04_schema_validation` | Notebook | Validates and persists the schema contract |
| `05_run_quality_pipeline` | Notebook | Runs production validation and routing |
| `06_data_quality_pipeline` | Data Pipeline | Parameterized orchestration with retries and failure handling |
| `lh_data_quality` | Lakehouse | Source files, Delta tables, monitoring results |

## Repository Structure

```text
.
├── .github/workflows/ci.yml
├── 00_setup_environment.Notebook/
├── 01_ingest_taxi_data.Notebook/
├── 02_profile_data.Notebook/
├── 03_negative_tests.Notebook/
├── 04_schema_validation.Notebook/
├── 05_run_quality_pipeline.Notebook/
├── 06_data_quality_pipeline.DataPipeline/
├── _shared_rules.Notebook/
├── docs/images/
├── lh_data_quality.Lakehouse/
├── tests/test_quality_rules.py
├── LICENSE
├── pyproject.toml
├── README.md
└── requirements-dev.txt
```

## Idempotency

Bronze, Silver, Quarantine and current monitoring snapshots use overwrite mode; history tables use append mode. Each run has a unique `run_id`, reconciliation prevents silent record loss, and schema or rule changes stop execution.

## Known Limitations

- Full load of one parameterized monthly `source_period` per run (no incremental processing).
- Source file is downloaded over HTTPS before Spark reads it.
- Optional-field nulls are profiled but never cause quarantine.
- Negative monetary values are not classified by a dedicated adjustment/reversal rule.
- Freshness SLA measures ingestion recency, not source publication timeliness.
- No alerting or scheduling yet.
- Deployment covers Dev to Test only; there is no Prod stage.

## Roadmap

- **1.2.0:** Microsoft Teams alerts on pipeline failure and automated scheduling.
- Incremental processing with watermarks and schema evolution policy.
- Rule metadata, severity levels and warning/rejection thresholds.
- Duplicate detection and adjustment/reversal classification.
- Historical SLA trend analysis, Docker-based local test environment, Prod stage.

## Skills Demonstrated

- **Data engineering:** medallion-style Lakehouse (Bronze, Silver, Quarantine, Monitoring) with PySpark and Delta Lake at 3.7M+ rows.
- **Data quality and observability:** rule-level quarantine, reconciliation, freshness SLA, run history.
- **Testing:** local unit tests plus synthetic negative tests and a strict schema contract.
- **Orchestration:** parameterized Fabric Data Factory pipelines with retries and explicit failure handling.
- **CI/CD:** GitHub Actions, Ruff, Git integration and Deployment Pipelines.

## Security

No tokens, passwords, connection secrets or private keys are stored in the repository. The GitHub fine-grained token used for Fabric Git integration is restricted to this repository (`Contents: Read and write`, `Metadata: Read-only`). If a token is ever exposed, revoke it immediately and issue a replacement with minimal permissions.

## Version

**1.1.0**: DRY rule management, `source_period` parameterization, automated CI quality gates, nine production rules, nine negative tests and full reconciliation, validated end to end in Dev and Test.

## License

[MIT](LICENSE)

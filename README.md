# Fabric Data Quality and Observability Platform

A production-oriented data quality and observability platform built with Microsoft Fabric, PySpark, Delta Lake, OneLake, Data Factory, GitHub Actions, GitHub integration, and Deployment Pipelines.

The project validates New York City Yellow Taxi trip records, separates valid and invalid records, records rule-level results, monitors ingestion freshness, reconciles data layers, enforces CI quality gates, and verifies the solution with automated negative and unit tests.

## Project Status

**Version:** 1.1.0  
**Release status:** Production-ready portfolio release  
**Development environment:** Validated  
**Test environment:** Validated  
**CI pipeline:** Automated via GitHub Actions (`Pytest` + `Ruff`)  
**Git integration:** Connected and synchronized  
**Deployment Pipeline:** Development to Test completed successfully  

## Business Scenario

Analytical platforms require more than successful data ingestion. Data must also be complete, structurally correct, internally consistent, traceable, and delivered within an expected service-level threshold.

This project implements a reusable quality control process for taxi trip data. Every record is evaluated against explicit rules and routed to one of two destinations:

- **Silver:** records that pass all mandatory quality rules
- **Quarantine:** records that fail one or more mandatory quality rules

Operational results are persisted in monitoring tables for auditing and troubleshooting.

## Source Dataset

The project processes monthly files from the NYC Taxi and Limousine Commission Yellow Taxi Trip Records dataset (validated on January 2026 via the `source_period` parameter).

| Property | Value |
|---|---|
| Dataset | NYC TLC Yellow Taxi Trip Records |
| Validated period (`source_period`) | `2026-01` (January 2026) |
| Source format | Parquet |
| Source file | `yellow_tripdata_2026-01.parquet` |
| Source records | 3,724,889 |
| Source columns | 20 |
| Technical columns added | 3 |
| Bronze columns | 23 |

Technical metadata added during ingestion:

- `_ingested_at`
- `_source_file`
- `_source_period`

The two trip datetime fields are explicitly stored as Spark `timestamp` values. This makes all 23 Bronze columns available through both Spark and the Fabric SQL analytics endpoint, where the datetime fields are exposed as `datetime2`.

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

## Project Screenshots

### Lakehouse Quality Layers

![Microsoft Fabric Lakehouse quality layers](docs/images/01_lakehouse_quality_layers.png)

### Data Quality Pipeline and Error Handling

![Microsoft Fabric data quality pipeline](docs/images/02_quality_pipeline_error_handling.png)

### Development Workspace and Git Synchronization

![Microsoft Fabric workspace synchronized with GitHub](docs/images/03_workspace_git_synced.png)

## Lakehouse Organization

The Lakehouse uses ordinal schema prefixes to preserve the logical processing order in the Fabric explorer.

| Schema | Purpose |
|---|---|
| `01_bronze` | Immutable source-aligned data with ingestion metadata |
| `02_silver` | Records that passed all mandatory quality rules |
| `03_quarantine` | Rejected records with failed-rule details |
| `04_monitoring` | Quality, freshness, reconciliation, schema, test, and run history |
| `dbo` | Default Fabric schema |

## Data Quality Rules

The production validation process implements nine mandatory rules centralized in `_shared_rules.Notebook` and imported via `%run`:

| Rule | Validation |
|---|---|
| `VENDOR_ID_NULL` | `VendorID` must not be null |
| `PICKUP_DATETIME_NULL` | Pickup timestamp must not be null |
| `DROPOFF_DATETIME_NULL` | Drop-off timestamp must not be null |
| `DROPOFF_BEFORE_PICKUP` | Drop-off timestamp must not precede pickup |
| `NEGATIVE_TRIP_DISTANCE` | Trip distance must not be negative |
| `PICKUP_LOCATION_NULL` | Pickup location must not be null |
| `DROPOFF_LOCATION_NULL` | Drop-off location must not be null |
| `FARE_AMOUNT_NULL` | Fare amount must not be null |
| `TOTAL_AMOUNT_NULL` | Total amount must not be null |

Each validated record receives:

- `_failed_rules`
- `_quality_status`
- `_quality_run_id`
- `_quality_checked_at`

## Profiling Results

Initial profiling identified five columns with the same missing-value pattern:

- `passenger_count`
- `RatecodeID`
- `store_and_fwd_flag`
- `congestion_surcharge`
- `Airport_fee`

Each column contains:

- **1,088,058 null values**
- **29.21% null rate**

The missing values occur together in the same records. These fields are treated as optional for the current business contract and do not automatically cause quarantine.

Negative monetary values are retained because profiling showed that they are concentrated in payment types associated with adjustments and reversals. They are not rejected solely on the basis of their sign.

## Validation Results

The production quality execution produced the following result in both Development and Test:

| Layer | Records |
|---|---:|
| Bronze | 3,724,889 |
| Silver | 3,724,888 |
| Quarantine | 1 |
| Reconciliation difference | 0 |

Detected production failure:

| Rule | Failed records |
|---|---:|
| `DROPOFF_BEFORE_PICKUP` | 1 |

Final pipeline status:

```text
Quality pipeline PASSED.
Bronze records: 3,724,889
Silver records: 3,724,888
Quarantine records: 1
Count difference: 0
```

## Schema Validation

The Bronze schema is validated against an explicit contract covering:

- column names,
- ordinal positions,
- data types,
- missing columns,
- unexpected columns.

The contract uses Spark `timestamp` for `tpep_pickup_datetime`, `tpep_dropoff_datetime`, and `_ingested_at`.

Results:

```text
Development: Schema validation PASSED: 23 of 23 columns.
Test:        Schema validation PASSED: 23 of 23 columns.
```

The Fabric SQL analytics endpoint also exposes all 23 columns, including both trip datetime fields as `datetime2`.

## Reconciliation

The reconciliation control verifies:

```text
Bronze count = Silver count + Quarantine count
```

Validated result:

```text
3,724,889 = 3,724,888 + 1
```

The recorded difference is `0`, and the reconciliation status is `PASSED` in both Development and Test.

## Freshness SLA

The project records the most recent ingestion timestamp and calculates data age in hours.

| Metric | Value |
|---|---|
| SLA threshold | 24 hours |
| Status | `PASSED` |

The current SLA measures ingestion freshness relative to the pipeline execution time. It does not measure the publication delay of the external source.

## Negative Tests

The project contains one synthetic invalid record for each production quality rule, evaluated against the shared definitions imported from `_shared_rules.Notebook`.

Automated assertions verify that every expected rule is detected. Notebook execution fails if any test returns `FAILED`.

Results:

```text
Development: All negative tests PASSED: 9 of 9.
Test:        All negative tests PASSED: 9 of 9.
```

## Monitoring Tables

The `04_monitoring` schema contains the following operational outputs:

| Table | Purpose |
|---|---|
| `quality_run_summary` | Passed and quarantined record counts |
| `quality_rule_results` | Current rule-level failure results |
| `freshness_sla_results` | Data age and SLA status |
| `negative_test_results` | Persisted automated negative-test results |
| `reconciliation_results` | Bronze, Silver, and Quarantine reconciliation |
| `schema_validation_results` | Column-level schema contract validation |
| `pipeline_run_history` | Historical production pipeline executions |
| `quality_rule_history` | Historical rule-level results by run |

Each production run receives a unique `run_id`.

## Fabric Items

| Item | Type | Purpose |
|---|---|---|
| `_shared_rules` | Notebook | Centralizes the nine quality rules (DRY Single Source of Truth via `%run`) |
| `00_setup_environment` | Notebook | Creates the ordered Lakehouse schemas |
| `01_ingest_taxi_data` | Notebook | Downloads, validates, type-normalizes, and ingests the Parquet source for `source_period` |
| `02_profile_data` | Notebook | Profiles schema and missing values |
| `03_negative_tests` | Notebook | Runs and persists nine automated negative tests using `_shared_rules` |
| `04_schema_validation` | Notebook | Validates and persists the 23-column schema contract |
| `05_run_quality_pipeline` | Notebook | Executes the production quality process using `_shared_rules` |
| `06_data_quality_pipeline` | Data Pipeline | Orchestrates execution with `source_period` parameterization, retries, and failure handling |
| `lh_data_quality` | Lakehouse | Stores source files, Delta tables, and monitoring results |

## Pipeline Error Handling

The Fabric Data Pipeline (`06_data_quality_pipeline`) passes the `source_period` parameter (e.g., `"2026-01"`) to downstream notebooks, applies built-in retry policies for transient faults, and handles failures explicitly:

- `Run_Quality_Pipeline`, which executes `05_run_quality_pipeline`
- `Quality_Pipeline_Failed`, which is connected through the `On failure` path

Configured failure details:

```text
Error code: DQ_PIPELINE_FAILED
Failure message: The data quality notebook execution failed.
```

Successful pipeline executions do not invoke the failure activity.

## Environments

The solution uses two Fabric workspaces:

| Stage | Workspace |
|---|---|
| Development | `11_Fabric_Data_Quality_Dev` |
| Test | `11_Fabric_Data_Quality_Test` |

The Deployment Pipeline is named:

```text
fabric-data-quality-deployment
```

The final implementation was deployed from Development to Test. Lakehouse definitions and supported Fabric items were deployed, while Lakehouse data and tables were recreated in Test through controlled notebook execution.

## Test Environment Verification

The following controls passed after the final timestamp-compatibility deployment:

- ordered Lakehouse schemas created successfully,
- Bronze ingestion completed successfully,
- 3,724,889 records and 23 columns loaded,
- both trip datetime columns persisted as Spark `timestamp`,
- all 23 columns exposed through the SQL analytics endpoint,
- schema validation passed 23 of 23 checks,
- production quality pipeline passed,
- reconciliation difference equals zero,
- all 9 negative tests passed.

## Git Integration

The Development workspace is connected to this GitHub repository.

| Property | Value |
|---|---|
| Provider | GitHub |
| Branch | `main` |
| Workspace | `11_Fabric_Data_Quality_Dev` |
| Synchronization | Workspace to Git |
| Pending Fabric changes after synchronization | 0 |

The GitHub fine-grained personal access token is restricted to this repository and uses:

- `Contents: Read and write`
- `Metadata: Read-only`

No token or secret is stored in the repository.

## CI/CD and Quality Assurance

The platform enforces code quality, business-rule consistency, and deployment reliability across local development, GitHub, and Microsoft Fabric:

- **Automated Continuous Integration (GitHub Actions):**
  - Triggered automatically on every `push` to prevent regressions from entering `main`.
  - Installs isolated development dependencies via `requirements-dev.txt` and runs the CI workflow defined in `.github/workflows/ci.yml`.
- **Unit Testing & Data Contracts (`Pytest`):**
  - Executes `tests/test_quality_rules.py` to validate data quality rule logic and data contracts locally without spinning up a Fabric Spark cluster.
- **Linting & Formatting (`Ruff`):**
  - Enforces Python code style, static checks, and formatting rules configured centrally in `pyproject.toml`.
- **DRY Rule Management (`_shared_rules`):**
  - Centralizes all nine production quality rules in `_shared_rules.Notebook`, imported via `%run` across validation and negative-test notebooks to maintain a Single Source of Truth.
- **Parameterized Orchestration (Fabric Data Factory):**
  - Injects `source_period` dynamically from `06_data_quality_pipeline` into notebooks so any monthly partition can be processed without modifying code.
- **Continuous Deployment (Fabric Deployment Pipelines):**
  - Promotes validated artifacts cleanly from `11_Fabric_Data_Quality_Dev` to `11_Fabric_Data_Quality_Test` alongside Git synchronization on `main`.

## Repository Structure

```text
.
├── .github/
│   └── workflows/
│       └── ci.yml
├── 00_setup_environment.Notebook/
├── 01_ingest_taxi_data.Notebook/
├── 02_profile_data.Notebook/
├── 03_negative_tests.Notebook/
├── 04_schema_validation.Notebook/
├── 05_run_quality_pipeline.Notebook/
├── 06_data_quality_pipeline.DataPipeline/
├── _shared_rules.Notebook/
├── docs/
│   └── images/
├── lh_data_quality.Lakehouse/
├── tests/
│   └── test_quality_rules.py
├── LICENSE
├── pyproject.toml
├── README.md
└── requirements-dev.txt
```

## Idempotency

The current implementation supports repeatable execution in the following ways:

- Bronze ingestion uses overwrite mode,
- Silver and Quarantine tables use overwrite mode,
- current monitoring snapshots use overwrite mode,
- monitoring history tables use append mode,
- each production run receives a unique `run_id`,
- reconciliation prevents silent record loss,
- schema validation stops execution when the contract changes,
- negative-test assertions stop execution when rule behavior changes.

## Known Limitations

- The source file is downloaded from an external HTTPS endpoint before Spark reads the Parquet file.
- Each pipeline execution processes one parameterized monthly `source_period` in full-load mode rather than incremental deltas.
- Optional-field nulls are profiled but do not currently cause quarantine.
- Negative monetary values are retained as potential adjustment or reversal transactions and are not classified by a dedicated business-rule dimension.
- The 24-hour freshness SLA measures ingestion recency, not source publication timeliness.
- Lakehouse data is not transferred by the Deployment Pipeline and must be loaded separately in each environment.
- Alerts and external incident notifications are not included in version 1.1.0.
- Secrets must remain outside notebooks, Git history, screenshots, and documentation.

## Potential Extensions

Future versions can add:

- Dockerization of the local testing environment,
- incremental processing and watermarks,
- schema evolution policies,
- configurable rule metadata,
- severity levels,
- warning and rejection thresholds,
- duplicate detection,
- business-domain validation,
- explicit adjustment and reversal classification,
- historical SLA trend analysis,
- Microsoft Teams notifications,
- automated pipeline scheduling.

## Security

The repository must never contain:

- GitHub personal access tokens,
- passwords,
- connection secrets,
- private keys,
- credentials embedded in notebook code.

If a token is exposed, revoke it immediately in GitHub and create a replacement with the minimum required repository permissions.

## Technology Stack

- Microsoft Fabric
- Fabric Lakehouse
- OneLake
- Apache Spark
- PySpark
- Delta Lake
- Fabric Data Factory
- Fabric Deployment Pipelines
- GitHub & GitHub Actions
- Pytest
- Ruff
- NYC TLC Yellow Taxi Trip Records

## Skills Demonstrated

- **Data Engineering:** Designing a medallion-style Lakehouse architecture (`Bronze`, `Silver`, `Quarantine`, `Monitoring`) on Microsoft Fabric and OneLake using PySpark and ACID-compliant Delta Lake tables at multi-million-row scale (3.7M+ records).
- **DRY Architecture:** Eliminating cross-notebook code duplication by decoupling shared business logic into `_shared_rules.Notebook` and invoking it via `%run` as a Single Source of Truth.
- **Test-Driven Data Engineering:** Validating rule contracts locally with `Pytest` and verifying production pipelines with automated synthetic negative tests (`9/9`) and strict 23-column schema contracts.
- **Data Quality and Observability:** Implementing rule-level quarantine routing, `Bronze = Silver + Quarantine` reconciliation, 24-hour freshness SLAs, and historical run tracking.
- **Data Orchestration:** Parameterizing `source_period` ingestion and building resilient Fabric Data Factory pipelines with retry logic and explicit `On failure` error handling.
- **CI/CD and DevOps:** Automating `Pytest` and `Ruff` checks via GitHub Actions, enforcing code standards in `pyproject.toml`, and managing Dev-to-Test promotion through Fabric Deployment Pipelines and Git integration.

## Challenges and Lessons Learned

- **Cross-notebook rule duplication and drift:** Maintaining identical quality rules across both the production pipeline (`05_run_quality_pipeline`) and the negative-test suite (`03_negative_tests`) risked logic divergence. Extracting all rules into `_shared_rules.Notebook` and importing them via `%run` established a DRY Single Source of Truth.
- **Cross-engine timestamp compatibility:** Source `timestamp_ntz` fields were explicitly normalized to Spark `timestamp`, ensuring that Spark retained the correct semantics while the Fabric SQL analytics endpoint exposed both fields as `datetime2`.
- **Schema contract enforcement:** A persisted 23-column validation contract detects name, order, type, missing-column, and unexpected-column changes before downstream use.
- **Reconciliation logic:** The equality `Bronze = Silver + Quarantine` prevents silent record loss across quality-routing operations.
- **Test-environment configuration:** Deployed notebooks require the Test Lakehouse (`11_Fabric_Data_Quality_Test`) to be attached as the default context before using partial table namespaces.
- **Operational verification:** A successful notebook message is not sufficient by itself. Persisted table schemas, monitoring records, pipeline history, CI checks, Git synchronization, and Test deployment must all be verified.

## Release

Version `1.1.0` builds on the initial portfolio-ready release by introducing DRY rule management, pipeline parameterization, and automated CI quality gates:

- centralized quality rules in `_shared_rules.Notebook` invoked via `%run`,
- `source_period` parameterization across Fabric Data Factory orchestration and ingestion/quality notebooks,
- GitHub Actions CI workflow running `Pytest` unit tests and `Ruff` linting/formatting checks on every push,
- end-to-end validation across `11_Fabric_Data_Quality_Dev` and `11_Fabric_Data_Quality_Test`,
- SQL-compatible timestamp handling, 23-column schema-contract enforcement, nine production quality rules, nine automated negative tests, and complete reconciliation.

## License

This project is licensed under the [MIT License](LICENSE).

# Smart Utility Data Platform

An end-to-end data engineering project built on **Azure Databricks** that simulates a smart-meter utility data ecosystem and processes meter readings into trusted, analytics-ready data. The platform generates synthetic customer, tariff, and meter-reading data; ingests files with Auto Loader; cleans and classifies readings; maintains customer and tariff history; calculates estimated billing; and records data-quality results.

> **Data privacy:** All project data is synthetic. Customer records are generated with Python Faker; no real customer or meter data is required.

## Project at a glance

| Item | Description |
|---|---|
| Project name | Smart Utility Data Platform |
| Domain | Electricity utilities / smart-meter operations |
| Platform | Microsoft Azure Databricks |
| Storage | Azure Data Lake Storage Gen2 (ADLS Gen2) |
| Processing | PySpark and Spark SQL |
| Table format | Delta Lake |
| Ingestion | Databricks Auto Loader |
| Governance | Unity Catalog |
| Architecture | Medallion (Bronze, Silver, Gold) |
| Orchestration | Databricks Jobs & Pipelines |

## Problem statement

An electricity provider receives frequent readings from thousands of smart meters. Those readings can contain malformed values, nulls, duplicates, late-arriving records, zero-consumption events, and unusually high values. Customer details and tariff rates can also change over time.

The platform demonstrates how to build a repeatable data pipeline that:

1. Ingests raw meter-reading files without discarding source values at ingestion.
2. validates and cleans incoming data, removes duplicate readings, and flags anomalies.
3. Maintains customer changes using **SCD Type 1** and tariff history using **SCD Type 2**.
4. Enriches readings with the customer and the tariff valid at the reading time.
5. Produces fact and Gold summary tables, including simulated billing comparisons.
6. Runs integrity checks and stores a PASS/FAIL audit history.

## Architecture

```mermaid
flowchart TD
    A[Python Faker data generators] --> B[ADLS Gen2 and Unity Catalog Volume]
    B --> C[Bronze: Auto Loader]
    C --> D[Silver: validation, casting, deduplication and anomaly detection]
    E[Customer change files] --> F[Customer dimension: SCD Type 1]
    G[Tariff change files] --> H[Tariff dimension: SCD Type 2]
    D --> I[Gold fact build and point-in-time tariff join]
    F --> I
    H --> I
    I --> J[Gold analytical summaries]
    I --> K[Simulated billing comparison]
    J --> L[Data quality audit]
    K --> L
    L --> M[Databricks dashboard / reporting datasets]
```

### Pipeline orchestration

The Databricks Job shown in the run graph contains nine successful tasks. Customer and tariff branches are prepared independently, then converge in the Gold fact build:

```text
gen_customer -> customer_scd1 -> gen_meter -> bronze_autoloader -> silver_clean
                                                                    \
                                                                     -> fact_gold -> dq_audit
gen_tariff   -> tariff_scd2 ---------------------------------------/
```

![Databricks pipeline run graph](assets/pipeline-run.png)

## Medallion architecture

### Bronze layer — raw ingestion

**Notebook:** `04_bronze_autoloader.py`

- Reads JSON files from the meter-reading landing Volume with Spark Auto Loader (`cloudFiles`).
- Uses an explicit schema and keeps the `reading` field as a string so malformed source values are preserved for downstream quality handling.
- Adds the source file path and ingestion timestamp.
- Writes append-only Delta data to `nithins_smart_utility.bronze.meter_readings`.
- Uses a schema location and streaming checkpoint.
- Uses the `availableNow` trigger to process files that have arrived and then stop.

### Silver layer — trusted readings

**Notebook:** `05_silver_cleaning_anomaly_detection.py`

- Processes only records newer than the saved watermark.
- Checks required identifiers, timestamps, region and reading values.
- Casts reading values to numeric and removes null, malformed, and negative readings.
- Deduplicates by `reading_id`.
- Classifies readings as `SUDDEN_ZERO`, `HIGH_SPIKE`, `ROLLING_BASELINE_ANOMALY`, or `NORMAL`.
- Adds rolling statistics, date/time attributes, consumption status and anomaly severity.
- Merges cleaned records into `nithins_smart_utility.silver.meter_readings_clean`.
- Advances the watermark after processing.

### Gold layer — business-ready data

**Notebook:** `08_fact_and_gold.py`

- Incrementally processes new Silver records using a fact watermark.
- Enriches readings with customer attributes.
- Joins each reading to the tariff version valid at the reading timestamp (a point-in-time tariff lookup).
- Calculates an estimated bill amount from the reading value and applicable tariff rate.
- Includes a repair step for fact rows that initially have no matching tariff.
- Builds analytical tables for anomaly summaries, regional trends and customer priority.
- Generates simulated actual billing values with a random variance and compares them with estimated billing.

## Slowly Changing Dimensions (SCD)

| Dimension | Strategy | Behaviour | Why it is used |
|---|---|---|---|
| Customer | SCD Type 1 | Updates overwrite current attributes; deletes are represented as inactive customers | Previous phone/address values are not required for the described use case |
| Tariff | SCD Type 2 | A changed tariff closes the old version and inserts a new current version with effective dates | Historical readings must use the rate that was valid at that time |

The tariff history is essential for historical billing. For example, if a tariff rate changes, a reading from before the change must continue to use the earlier rate.

## Data generation

| Notebook | Responsibility |
|---|---|
| `01_generate_customer_data.py` | Creates synthetic customer records and incremental customer INSERT, UPDATE and DELETE events |
| `02_generate_tariff_data.py` | Creates six initial tariff plans and incremental rate changes / occasional new plans |
| `03_generate_meter_data.py` | Contains meter-reading generation logic, including spikes, zero values, nulls, malformed values, late timestamps and duplicate records |

The project guide records an initial population of 2,000 customers and 2,292 meters. The readings generator deliberately introduces data-quality problems so that the Bronze-to-Silver process can be demonstrated.

## Customer and tariff change processing

- `06_customer_cdc_scd1.py` applies customer change files to the customer dimension. It handles inserts, updates and soft deletes, then moves processed files to a `processed/` folder.
- `07_tariff_cdc_scd2.py` compares incoming tariff changes with current tariff records. Genuine rate/name changes expire the old version and append a new current version. Unchanged updates are ignored, and new tariff IDs are inserted.

## Data quality and audit

**Notebook:** `09_data_quality_audit.py`

The audit checks include:

- Bronze-to-Silver row counts and rows dropped during cleaning.
- Null or malformed meter readings.
- Duplicate reading IDs in Silver.
- Customer ID uniqueness and inactive customer counts.
- Tariff ID uniqueness and multiple current versions.
- Meter ID uniqueness.
- Fact records without a matching tariff or customer.
- Missing estimated or simulated actual billing amounts.

Each audit run receives a `run_id`. The results are appended to `nithins_smart_utility.gold.pipeline_audit` with a PASS/FAIL status and audit timestamp.

## Technology stack

- **Azure Databricks** — notebook execution, job orchestration and analytics.
- **Azure Data Lake Storage Gen2** — landing, reference, checkpoint and billing files.
- **Unity Catalog** — catalog, schema, storage credential, external location and Volume governance.
- **PySpark / Spark SQL** — transformations, joins, windows, aggregations and incremental processing.
- **Delta Lake** — reliable tables and MERGE operations.
- **Auto Loader** — incremental file discovery and ingestion.
- **Python Faker** — synthetic customer data generation.
- **Databricks SQL dashboard assets** — reporting datasets for Gold tables.

## Repository structure

```text
smart-utility-data-platform/
├── README.md
├── .gitignore
├── notebooks/
│   ├── 01_generate_customer_data.py
│   ├── 02_generate_tariff_data.py
│   ├── 03_generate_meter_data.py
│   ├── 04_bronze_autoloader.py
│   ├── 05_silver_cleaning_anomaly_detection.py
│   ├── 06_customer_cdc_scd1.py
│   ├── 07_tariff_cdc_scd2.py
│   ├── 08_fact_and_gold.py
│   └── 09_data_quality_audit.py
├── dashboard/
│   └── smart-utility-operations-dashboard.lvdash.json
└── assets/
    └── pipeline-run.png
```

The accompanying project-guide PDF is intentionally **not included** in this repository.

## Azure setup prerequisites

Before running the notebooks, provision and configure the Azure resources used by the project:

1. An Azure resource group.
2. An ADLS Gen2 storage account with hierarchical namespace enabled.
3. A storage container for the project data.
4. An Azure Databricks workspace with Unity Catalog support.
5. A Databricks Access Connector / managed identity with appropriate storage permissions (the project guide uses **Storage Blob Data Contributor**).
6. A Unity Catalog storage credential and external location.
7. A catalog and the `bronze`, `silver`, `reference`, and `gold` schemas.
8. An external Volume for the meter-reading landing folder.
9. The reference, landing, checkpoint and billing directories used by the notebooks.

### Important: configure your own environment

The supplied notebooks contain project-specific storage paths and the catalog name `nithins_smart_utility`. Before running this repository in another Azure environment, update those values consistently across the notebooks:

- Storage account and container paths (`abfss://...`).
- Unity Catalog catalog/schema/table names.
- Volume paths (`/Volumes/...`).
- Checkpoint and schema-tracking paths.

Do not commit storage account keys, SAS tokens, client secrets, passwords or other credentials. Use Databricks secrets / managed identity and the appropriate Unity Catalog storage configuration.

## Execution order

Run the initial setup in dependency order. Do not repeatedly run initial loads against an already populated environment.

1. Run `01_generate_customer_data.py` with `load_type = initial`.
2. Run `02_generate_tariff_data.py` with `load_type = initial`.
3. Run `06_customer_cdc_scd1.py` with `load_type = initial`.
4. Run `07_tariff_cdc_scd2.py` with `load_type = initial`.
5. Run `03_generate_meter_data.py` to create meter records and/or readings, using the appropriate `mode`.
6. Run `04_bronze_autoloader.py`.
7. Run `05_silver_cleaning_anomaly_detection.py`.
8. Run `08_fact_and_gold.py`.
9. Run `09_data_quality_audit.py` and inspect the audit output.

For subsequent runs, use the incremental options and run the job in dependency order. Customer and tariff changes should be generated and applied before the downstream fact build that depends on their latest state.

## Reported run results

The project guide records the following results from its first full run:

| Metric | Recorded result |
|---|---:|
| Customers | 2,000 |
| Meters | 2,292 |
| Initial tariff plans | 6 |
| Tariff versions after rate changes | 10 |
| Bronze readings | 2,314 |
| Silver readings | 2,250 |
| Gold fact readings | 2,250 |
| Rows dropped during cleaning | 64 |
| Fact rows without a tariff after repair | 0 |
| Average simulated billing accuracy | About 96% |
| Databricks Job tasks | 9 of 9 succeeded |

These are the results reported by the project guide for the recorded run; results will vary when synthetic data is regenerated.

## Known limitations and next improvements

- **Meter-generation code needs verification:** the supplied `03_generate_meter_data.py` file contains the reading-generation sections, but the `generate_meters` section referenced by its widget and by the project guide is absent from the uploaded source file. Add or restore that section before expecting this repository alone to create `dim_meter`.
- The billing comparison is simulated. The “actual” bill amount is generated with a random variance; it is not sourced from a real utility billing system.
- The rolling-baseline anomaly calculation has limited context in incremental batches. A stronger implementation would bring recent per-meter history into the calculation.
- Separate `dim_region` and `dim_date` dimensions are not implemented.
- Tariff effective dates are stored as dates rather than timestamps, so multiple changes on the same day need more precise effective-time handling.
- The dashboard JSON included here exposes Gold dataset definitions. The supplied project guide describes the dashboard layer as still being completed; validate the dashboard layout and visual elements in Databricks before presenting it as a finished dashboard.
- The audit records PASS/FAIL results, but a production deployment should also make a failed quality gate fail the Databricks Job task and trigger an alert.

## Potential future enhancements

- Add a proper meter dimension-generation step and automated tests for all generators.
- Add unit and integration tests for data-quality rules and SCD behaviour.
- Use Delta Live Tables / Lakeflow Declarative Pipelines for managed pipeline expectations.
- Add `dim_date` and `dim_region`.
- Improve anomaly detection by comparing each reading with a persisted recent history per meter.
- Connect a complete Databricks AI/BI dashboard or Power BI report to the Gold tables.
- Add job-level failure handling, alerting and cost controls.

## GitHub repository description

**Recommended short description:**

> End-to-end Azure Databricks data engineering pipeline for synthetic smart-meter data, featuring Auto Loader ingestion, Delta Lake medallion architecture, PySpark transformations, SCD Type 1/2, anomaly detection, billing analysis and data-quality auditing.

**Suggested repository name:** `smart-utility-data-platform`

**Suggested topics:** `azure-databricks`, `azure-data-lake`, `adls-gen2`, `pyspark`, `spark-sql`, `delta-lake`, `unity-catalog`, `auto-loader`, `data-engineering`, `medallion-architecture`, `scd-type-2`, `data-quality`, `smart-meter`, `data-pipeline`

## License

Add a license file if you intend to permit reuse. Until a license is added, assume the repository is shared for viewing only and that reuse is not automatically granted.

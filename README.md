# Incremental Sales Pipeline with SCD Type 2 on Azure

A **metadata-driven, incremental** data pipeline on Microsoft Azure. Azure Data Factory copies only the rows that
changed in an **Azure SQL** sales database into **ADLS Gen2**, and **Azure Databricks** merges them into Delta tables,
keeps **customer history with SCD Type 2**, and builds a sales fact table that links every order to the customer's
details **as they were on the order date**.

## Problem statement

A retailer runs its business on an Azure SQL database. Every day new orders are placed, order statuses change,
customers move to new cities and product prices change. The analytics team needs a data lake that:

1. **Loads only what changed.** Copying the whole database every day gets slower and more expensive as it grows.
2. **Handles many tables with one pipeline.** Adding a table should mean adding one row of configuration, not
   building a new pipeline.
3. **Keeps history.** When a customer moves, past sales must still count for the city they lived in at the time.
4. **Is safe to re-run.** A failed or repeated run must never lose or duplicate data.

## Architecture

```mermaid
flowchart LR
    subgraph SQL[Azure SQL Database]
        S[(sales.customers<br/>products, orders<br/>order_items)]
        C[(etl.pipeline_config<br/>etl.watermark)]
    end
    subgraph ADF[Azure Data Factory: pl_incremental_sales]
        L[Lookup config] --> F[ForEach table]
        F --> W[Lookup old and new watermark]
        W --> I{Changed?}
        I -->|yes| CP[Copy changed rows]
        CP --> U[Stored procedure:<br/>update watermark]
        F --> J[Databricks Job]
    end
    C --> L
    S --> CP
    CP --> LD[(ADLS Gen2<br/>landing/incremental/table/*.parquet)]
    J --> DB[Databricks notebook]
    LD -->|Auto Loader| BR[(bronze<br/>every change)]
    BR -->|MERGE SCD1| SV[(silver<br/>latest row per key)]
    SV -->|MERGE SCD2| DC[(gold.dim_customer<br/>history)]
    SV --> FS[(gold.fact_sales<br/>point-in-time join)]
    DC --> FS
```

| Layer | Table(s) | What it holds |
|---|---|---|
| landing | `landing/incremental/<table>/<table>_<run_id>.parquet` | one Parquet file per table per run, only changed rows |
| bronze | `sales_bronze.<table>` | every change ever received, plus `_ingested_at` and `_source_file` |
| silver | `sales_silver.<table>` | one current row per primary key (SCD Type 1) |
| gold | `dim_customer` | customer history (SCD Type 2): `effective_from`, `effective_to`, `is_current` |
| gold | `dim_product`, `fact_sales`, `sales_by_city_month` | star schema and a report by city and month |

## How the incremental load works

Every source table has an `updated_at` column that the application sets on every insert and update.
For each table listed in `etl.pipeline_config`, ADF:

1. reads the **old watermark** (the highest `updated_at` already copied) from `etl.watermark`;
2. reads the **new watermark** (`MAX(updated_at)` right now), **before** copying, so rows that change during the
   copy are picked up by the next run instead of being missed;
3. skips the table if the two are equal (nothing changed);
4. copies rows where `old < updated_at <= new` to one Parquet file;
5. **only after the copy succeeds**, saves the new watermark with `etl.usp_update_watermark`.

If any step fails, the watermark does not move and the next run copies the same rows again. Downstream steps are
built to accept repeated data, so this is safe.

## How SCD Type 2 works here

`dim_customer` tracks `customer_name`, `email`, `city` and `state`. A SHA-256 hash of these columns (`row_hash`) tells
in one comparison whether anything changed.

| Case | Result |
|---|---|
| New customer | one version, valid from `1900-01-01` to `9999-12-31` |
| A tracked column changed | the current version is closed (`effective_to` = change date, `is_current` = false) and a new current version is inserted |
| Nothing changed | nothing happens |

The close and the insert happen in **one Delta `MERGE`** using the *staged updates* pattern: each changed customer is
sent twice, once with `merge_key = customer_id` (matches and closes the current row) and once with `merge_key = NULL`
(never matches, so it is inserted).

`fact_sales` joins each order to the customer version where
`effective_from <= order_date < effective_to`, so revenue stays with the city the customer lived in when they ordered.

## Key design decisions

- **Metadata-driven.** One pipeline reads its table list from `etl.pipeline_config`. To load a new table, insert one row
  in `etl.pipeline_config` and one starting row (`1900-01-01`) in `etl.watermark`, and add its key to `TABLES` in the
  notebook. The ADF pipeline itself does not change.
- **Watermark moves last.** It is updated only after the copy succeeds, so failures never skip data.
- **Auto Loader for bronze.** Databricks remembers which files it has read (checkpoint), so each file is processed once.
- **Newest data always wins in silver.** `MERGE ... WHEN MATCHED AND s.updated_at > t.updated_at`, so an old or repeated
  file can never overwrite newer data.
- **No secrets anywhere.** ADF reaches Azure SQL, ADLS and Databricks with its managed identity; Databricks reaches ADLS
  through Unity Catalog with an Access Connector managed identity.
- **Fail loudly.** The notebook stops with an error if any data quality check fails, so ADF marks the run as failed.

## Data quality checks

- every customer has exactly one current version
- customer versions follow each other with no gap or overlap
- no version ends before it starts
- every fact row found the customer version valid on its order date
- fact grain (`order_id + item_no`) is unique, and the fact has one row per order item
- every silver table has one row per primary key

## Test results (local)

`tests/run_local_test.py` simulates the source database and the ADF copy, then runs the notebook logic three times:

| Run | Rows copied (customers / products / orders / order_items) | Result |
|---|---|---|
| 1. Day 1, first load | 200 / 40 / 1,000 / 2,000 | all checks pass; `fact_sales` 2,000 rows |
| 2. Day 2, after `04_day2_changes.sql` | 8 / 3 / 50 / 20 | 5 customers get a second version; their old orders keep the old city and their new orders get the new city; `dim_customer` 208 rows, `fact_sales` 2,020 rows |
| 3. Nothing changed | 0 / 0 / 0 / 0 | every table count unchanged |

The test runs on plain Spark: Auto Loader is replaced by a batch reader and Delta `MERGE` by a small emulator that
follows the same rules.

## Repository layout

```
sql/
  01_source_tables.sql        source tables (sales schema) with updated_at
  02_control_tables.sql       etl.pipeline_config, etl.watermark, etl.usp_update_watermark
  03_seed_day1.sql            day 1 data: 200 customers, 40 products, 1,000 orders
  04_day2_changes.sql         one business day of changes, to test the incremental run
  05_grant_adf_access.sql     lets the data factory's managed identity read the database
adf/
  linkedService/              ls_azure_sql, ls_adls (managed identity, no secrets)
  dataset/                    ds_azure_sql (query-based), ds_adls_parquet (parameterised)
  pipeline/                   pl_incremental_sales
databricks/
  job_sales_incremental.json  Databricks job that runs the notebook from this repo
notebooks/
  incremental_scd2_pipeline.py
tests/
  run_local_test.py
docs/
  run_on_azure.md             step-by-step setup on Azure
```

## Tech stack

Azure SQL Database · Azure Data Factory (Lookup, ForEach, If Condition, Copy, Stored Procedure, Databricks Job) ·
ADLS Gen2 · Azure Databricks (Serverless, Auto Loader, Delta Lake MERGE, Unity Catalog) · PySpark · T-SQL ·
Managed identities and Azure RBAC

## How to run it

See [`docs/run_on_azure.md`](docs/run_on_azure.md).

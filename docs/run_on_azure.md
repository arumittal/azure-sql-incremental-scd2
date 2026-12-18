# Run it on Azure, step by step

This reuses what already exists from the earlier project: resource group `rg-retail-data-platform`, storage account
`aruretaillake01` (container `landing` and its Unity Catalog external location), Databricks workspace `dbw-retail`,
data factory `adf-retail-aru` and its linked service `ls_databricks`. Change the names if yours are different.

New in this project: an Azure SQL database, two linked services, two datasets, one pipeline and one Databricks job.

---

## Part A: the source database (Azure SQL)

### A1. Create the free database
1. Portal search: **SQL databases** → **+ Create**.
2. If a banner says *"Want to try Azure SQL Database for free?"*, click **Apply offer**.
3. **Basics**
   - Resource group: `rg-retail-data-platform`
   - Database name: `sqldb-retail-src`
   - Server: **Create new**
     - Server name: `sql-retail-aru` (must be unique in Azure; add digits if taken)
     - Location: Central India (or any region the free offer allows)
     - Authentication method: **Use Microsoft Entra-only authentication**
     - Set admin: **your own account**
   - Behavior when free limit reached: **Auto-pause the database until next month** (this guarantees no charges)
4. **Networking**
   - Connectivity method: Public endpoint
   - *Allow Azure services and resources to access this server*: **Yes** (ADF needs this)
   - *Add current client IP address*: **Yes** (the Query editor needs this)
5. **Review + create** → check that the cost summary shows the free offer → **Create**.

### A2. Create the tables and data
Open the database → **Query editor** → sign in with your Microsoft account. Paste each file, click **Run**, wait for
success, then do the next one:

| Order | File | Expected result |
|---|---|---|
| 1 | `sql/01_source_tables.sql` | "Query succeeded" |
| 2 | `sql/02_control_tables.sql` | "Query succeeded" |
| 3 | `sql/03_seed_day1.sql` | a small table: customers 200, products 40, orders 1000, order_items 2000 |
| 4 | `sql/05_grant_adf_access.sql` | "Query succeeded" (lets ADF read the database without a password) |

Do **not** run `04_day2_changes.sql` yet.

Close the Query editor tab when you are done: an open connection keeps the database awake and uses free vCore seconds.

---

## Part B: permissions for ADF

ADF already has access to Databricks (from the earlier project). It now also needs to **write** Parquet files to the
data lake:

Storage account `aruretaillake01` → **Access Control (IAM)** → **+ Add role assignment** →
**Storage Blob Data Contributor** → Members: **Managed identity** → Data factory → `adf-retail-aru` → **Review + assign**.

(Access to the SQL database was given by `05_grant_adf_access.sql`.)

---

## Part C: the Databricks job

1. Push this repository to GitHub as `azure-sql-incremental-scd2`.
2. Databricks → **Jobs & Pipelines** → **Create job**
   - Job name: `sales_incremental_job`
   - Task name: `process_incremental_sales`, type **Notebook**
   - Source: **Git provider** → `https://github.com/arumittal/azure-sql-incremental-scd2`, branch `main`
   - Path: `notebooks/incremental_scd2_pipeline`
   - Compute: **Serverless**
3. **Create**. Write down the **Job ID** from the job details panel.

If your storage account or catalog name is different, change `STORAGE_ACCOUNT` / `CATALOG` in the first code cell of
the notebook and push again.

---

## Part D: the ADF pipeline

Open ADF Studio for `adf-retail-aru`.

### D1. Linked services (Manage → Linked services → + New)
| Name | Type | Settings |
|---|---|---|
| `ls_azure_sql` | Azure SQL Database | server `sql-retail-aru.database.windows.net`, database `sqldb-retail-src`, authentication **System-assigned managed identity** → **Test connection** |
| `ls_adls` | Azure Data Lake Storage Gen2 | URL `https://aruretaillake01.dfs.core.windows.net/`, authentication **System-assigned managed identity** → **Test connection** |

### D2. Datasets (Author → + → Dataset)
1. **Azure SQL Database** → name `ds_azure_sql`, linked service `ls_azure_sql`, table: leave empty → OK.
2. **Azure Data Lake Storage Gen2** → **Parquet** → name `ds_adls_parquet`, linked service `ls_adls` → OK.
   Then open it, click the **{ }** (code) button at the top right, paste the content of
   `adf/dataset/ds_adls_parquet.json`, and click OK. This adds the two parameters `folder_path` and `file_name`.

### D3. Pipeline
1. Author → **+** → **Pipeline**.
2. Click **{ }** at the top right, select everything, paste `adf/pipeline/pl_incremental_sales.json`.
3. Replace `<DATABRICKS_JOB_ID>` with the Job ID from Part C. Click OK.
4. **Validate** → **Publish all**.

---

## Part E: run and check

### Run 1: first load (day 1)
1. Open `pl_incremental_sales` → **Debug**.
2. In the Output tab you should see `LookupConfig`, four `GetOldWatermark` / `GetNewWatermark` / `CopyChangedRows` /
   `UpdateWatermark` runs (one per table), then `RunDatabricksJob`. All green.
3. Click the glasses icon on a `CopyChangedRows` row: *rows written* should be 200, 40, 1000 and 2000.
4. In the SQL Query editor: `SELECT * FROM etl.watermark;` now shows today's time for every table.
5. In Databricks, the job run output lists `PASS` for every check.

### Run 2: one business day later (day 2)
1. In the SQL Query editor, run `sql/04_day2_changes.sql`. The last result should show customers 8, products 3,
   orders 50, order_items 20.
2. ADF → **Debug** the pipeline again.
3. *Rows written* should now be **8, 3, 50 and 20**, not the full tables. That is the incremental load.
4. In Databricks, the last cell of the notebook shows customers 1-5 with two versions each: the old city
   (closed) and Hyderabad (current).

### Run 3: nothing changed
Debug once more. `IfTableChanged` is false for every table, no copy runs, and the Databricks job finds no new files.
All counts stay the same.

---

## Cost and clean-up

- The SQL database is free up to the monthly limit and auto-pauses if it is ever reached.
- Each Databricks run uses a little Serverless compute from your credit.
- When you finish practising, delete the database `sqldb-retail-src` and the server `sql-retail-aru`, or delete the
  whole resource group at the end of the free month.

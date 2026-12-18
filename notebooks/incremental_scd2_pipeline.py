# Databricks notebook source
# MAGIC %md
# MAGIC # Incremental sales pipeline with SCD Type 2
# MAGIC
# MAGIC **What comes in:** every run, Azure Data Factory copies only the *new or changed* rows from the Azure SQL
# MAGIC sales database into ADLS as Parquet files: `landing/incremental/<table>/<table>_<run_id>.parquet`.
# MAGIC
# MAGIC **What this notebook does:**
# MAGIC
# MAGIC | Step | Layer | How |
# MAGIC |---|---|---|
# MAGIC | 1 | bronze | **Auto Loader** reads only the Parquet files it has not seen before and appends them (full history of every change) |
# MAGIC | 2 | silver | **Delta MERGE (SCD Type 1)**: one current row per key, updated in place |
# MAGIC | 3 | gold | **SCD Type 2** `dim_customer`: a new version when a customer's details change, the old version is closed |
# MAGIC | 4 | gold | `fact_sales` joins each order to the customer version that was valid **on the order date** |
# MAGIC | 5 | checks | data quality checks; the run fails if any check fails |
# MAGIC
# MAGIC Every step is safe to re-run: running the notebook twice on the same files gives the same result.

# COMMAND ----------

# MAGIC %md ## 1. Settings

# COMMAND ----------

STORAGE_ACCOUNT = "aruretaillake01"   # your ADLS Gen2 account
CATALOG = "dbw_retail"                # your Unity Catalog catalog

LAKE = f"abfss://landing@{STORAGE_ACCOUNT}.dfs.core.windows.net"
LANDING = f"{LAKE}/incremental"               # where ADF writes the Parquet files
CHECKPOINTS = f"{LAKE}/_checkpoints/sales"    # Auto Loader remembers processed files here

BRONZE = f"{CATALOG}.sales_bronze"
SILVER = f"{CATALOG}.sales_silver"
GOLD = f"{CATALOG}.sales_gold"

# Table name -> its primary key (the columns that identify one row).
TABLES = {
    "customers": ["customer_id"],
    "products": ["product_id"],
    "orders": ["order_id"],
    "order_items": ["order_id", "item_no"],
}

# Customer columns whose changes we want to keep as history (SCD Type 2).
SCD2_TRACKED_COLUMNS = ["customer_name", "email", "city", "state"]

FIRST_VERSION_START = "1900-01-01"   # the first version of a customer is valid "since forever"
OPEN_END = "9999-12-31"              # end date of the current version ("no end yet")

# COMMAND ----------

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from delta.tables import DeltaTable


def table_exists(name: str) -> bool:
    return spark.catalog.tableExists(name)


def create_schemas() -> None:
    for schema in (BRONZE, SILVER, GOLD):
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Bronze: Auto Loader
# MAGIC
# MAGIC Auto Loader (`cloudFiles`) keeps a list of the files it has already read in the checkpoint folder.
# MAGIC Each run it reads **only new files**, appends them, and stops (`availableNow=True`), so it works like a
# MAGIC batch job that never reads the same file twice.

# COMMAND ----------

def ingest_to_bronze(table: str) -> None:
    """Append the new Parquet files of one table to its bronze Delta table."""
    query = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINTS}/{table}/schema")
        .load(f"{LANDING}/{table}/")
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .writeStream
        .option("checkpointLocation", f"{CHECKPOINTS}/{table}/checkpoint")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(f"{BRONZE}.{table}")
    )
    query.awaitTermination()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Silver: MERGE (SCD Type 1)
# MAGIC
# MAGIC Bronze can hold the same key many times (one row per change). Silver keeps **only the latest version**
# MAGIC of each key. `MERGE` updates a row only if the incoming copy is newer (`updated_at` is greater), so old
# MAGIC or repeated files can never overwrite newer data.

# COMMAND ----------

def latest_per_key(df: DataFrame, keys: list) -> DataFrame:
    """Keep one row per key: the one with the highest updated_at."""
    newest_first = Window.partitionBy(*keys).orderBy(F.col("updated_at").desc(), F.col("_ingested_at").desc())
    return (
        df.withColumn("_rn", F.row_number().over(newest_first))
        .filter("_rn = 1")
        .drop("_rn", "_ingested_at", "_source_file")
    )


def upsert_to_silver(table: str, keys: list) -> None:
    source = latest_per_key(spark.table(f"{BRONZE}.{table}"), keys)
    target = f"{SILVER}.{table}"

    if not table_exists(target):
        source.limit(0).write.format("delta").saveAsTable(target)   # empty table with the right columns

    match_on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (
        DeltaTable.forName(spark, target).alias("t")
        .merge(source.alias("s"), match_on)
        .whenMatchedUpdateAll(condition="s.updated_at > t.updated_at")   # only newer data wins
        .whenNotMatchedInsertAll()                                        # brand-new keys
        .execute()
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Gold: `dim_customer` as SCD Type 2
# MAGIC
# MAGIC | Case | What happens |
# MAGIC |---|---|
# MAGIC | New customer | insert a version valid from 1900-01-01 to 9999-12-31 |
# MAGIC | Tracked column changed (city, email ...) | **close** the current version (`effective_to` = change date, `is_current` = false) and **insert** a new current version |
# MAGIC | Nothing changed | do nothing |
# MAGIC
# MAGIC A hash of the tracked columns (`row_hash`) makes "did anything change?" a single comparison.
# MAGIC
# MAGIC One `MERGE` does both the close and the insert with the **staged updates** trick: each changed customer
# MAGIC is sent twice. The copy with `merge_key = customer_id` matches the current row and closes it. The copy with
# MAGIC `merge_key = NULL` never matches, so it is inserted as the new version.
# MAGIC
# MAGIC Validity dates are DATEs: a version is valid for `effective_from <= date < effective_to`.

# COMMAND ----------

def with_row_hash(df: DataFrame) -> DataFrame:
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("")) for c in SCD2_TRACKED_COLUMNS]
    return df.withColumn("row_hash", F.sha2(F.concat_ws("||", *parts), 256))


def build_dim_customer() -> None:
    dim = f"{GOLD}.dim_customer"
    if not table_exists(dim):
        spark.sql(f"""
            CREATE TABLE {dim} (
                customer_sk    BIGINT  COMMENT 'surrogate key: one value per version',
                customer_id    INT     COMMENT 'business key from the source system',
                customer_name  STRING,
                email          STRING,
                city           STRING,
                state          STRING,
                row_hash       STRING  COMMENT 'hash of the tracked columns',
                effective_from DATE,
                effective_to   DATE,
                is_current     BOOLEAN
            ) USING DELTA
        """)

    source = with_row_hash(spark.table(f"{SILVER}.customers"))
    current = spark.table(dim).filter("is_current").select("customer_id", F.col("row_hash").alias("current_hash"))

    changed = (
        source.join(current, "customer_id")
        .filter("row_hash <> current_hash")
        .drop("current_hash")
        .withColumn("effective_from", F.to_date("updated_at"))
    )
    new = (
        source.join(current, "customer_id", "left_anti")
        .withColumn("effective_from", F.to_date(F.lit(FIRST_VERSION_START)))
    )

    staged = (
        changed.withColumn("merge_key", F.col("customer_id"))                     # closes the old version
        .unionByName(changed.withColumn("merge_key", F.lit(None).cast("int")))    # inserts the new version
        .unionByName(new.withColumn("merge_key", F.lit(None).cast("int")))        # inserts new customers
    )

    (
        DeltaTable.forName(spark, dim).alias("t")
        .merge(staged.alias("s"), "t.customer_id = s.merge_key AND t.is_current = true")
        .whenMatchedUpdate(set={
            "is_current": "false",
            "effective_to": "s.effective_from",
        })
        .whenNotMatchedInsert(values={
            "customer_sk": "xxhash64(s.customer_id, s.effective_from, s.row_hash)",
            "customer_id": "s.customer_id",
            "customer_name": "s.customer_name",
            "email": "s.email",
            "city": "s.city",
            "state": "s.state",
            "row_hash": "s.row_hash",
            "effective_from": "s.effective_from",
            "effective_to": f"DATE'{OPEN_END}'",
            "is_current": "true",
        })
        .execute()
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Gold: product dimension, fact table and a report
# MAGIC
# MAGIC `fact_sales` has one row per order item. The customer join is a **point-in-time join**: the order is linked to
# MAGIC the customer version whose validity range contains the order date. So an order placed before a customer moved
# MAGIC still counts for the **old** city.
# MAGIC
# MAGIC These gold tables are small, so they are rebuilt in full each run (simple and always correct).

# COMMAND ----------

def build_dim_product() -> None:
    (
        spark.table(f"{SILVER}.products")
        .select("product_id", "product_name", "category", F.col("unit_price").alias("current_price"))
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .saveAsTable(f"{GOLD}.dim_product")
    )


def build_fact_sales() -> None:
    items = spark.table(f"{SILVER}.order_items").alias("i")
    orders = spark.table(f"{SILVER}.orders").alias("o")
    customers = spark.table(f"{GOLD}.dim_customer").alias("c")
    products = spark.table(f"{GOLD}.dim_product").alias("p")

    valid_on_order_date = (
        (F.col("o.customer_id") == F.col("c.customer_id"))
        & (F.col("o.order_date") >= F.col("c.effective_from"))
        & (F.col("o.order_date") < F.col("c.effective_to"))
    )

    fact = (
        items.join(orders, F.col("i.order_id") == F.col("o.order_id"))
        .join(customers, valid_on_order_date, "left")
        .join(products, F.col("i.product_id") == F.col("p.product_id"), "left")
        .select(
            F.col("i.order_id"),
            F.col("i.item_no"),
            F.col("o.order_date"),
            F.col("o.status"),
            F.col("o.customer_id"),
            F.col("c.customer_sk"),
            F.col("c.city").alias("city_at_order"),
            F.col("i.product_id"),
            F.col("p.category"),
            F.col("i.quantity"),
            F.col("i.unit_price"),
            (F.col("i.quantity") * F.col("i.unit_price")).cast("decimal(12,2)").alias("line_amount"),
        )
    )
    fact.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{GOLD}.fact_sales")


def build_sales_by_city_month() -> None:
    (
        spark.table(f"{GOLD}.fact_sales")
        .filter("status <> 'cancelled'")
        .groupBy("city_at_order", F.date_trunc("month", "order_date").cast("date").alias("month"))
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum("line_amount").alias("revenue"),
        )
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .saveAsTable(f"{GOLD}.sales_by_city_month")
    )

# COMMAND ----------

# MAGIC %md ## 6. Data quality checks

# COMMAND ----------

def run_quality_checks() -> list:
    dim = spark.table(f"{GOLD}.dim_customer")
    fact = spark.table(f"{GOLD}.fact_sales")

    in_order = Window.partitionBy("customer_id").orderBy("effective_from", "effective_to")
    gaps_or_overlaps = (
        dim.withColumn("next_from", F.lead("effective_from").over(in_order))
        .filter("next_from IS NOT NULL AND next_from <> effective_to")
        .count()
    )
    customers = dim.select("customer_id").distinct().count()
    current_versions = dim.filter("is_current").count()

    checks = [
        ("Every customer has exactly one current version", customers == current_versions
         and dim.filter("is_current").select("customer_id").distinct().count() == current_versions),
        ("Customer versions follow each other with no gap or overlap", gaps_or_overlaps == 0),
        ("No version ends before it starts", dim.filter("effective_to < effective_from").count() == 0),
        ("Every fact row found its customer version", fact.filter("customer_sk IS NULL").count() == 0),
        ("Fact grain is unique (order_id + item_no)",
         fact.count() == fact.select("order_id", "item_no").distinct().count()),
        ("Fact has one row per silver order item",
         fact.count() == spark.table(f"{SILVER}.order_items").count()),
    ]
    for table, keys in TABLES.items():
        silver = spark.table(f"{SILVER}.{table}")
        checks.append((f"silver.{table} has one row per key",
                       silver.count() == silver.select(*keys).distinct().count()))

    for name, passed in checks:
        print(f"{'PASS' if passed else 'FAIL'}  {name}")
    failed = [name for name, passed in checks if not passed]
    if failed:
        raise Exception(f"{len(failed)} data quality check(s) failed: {failed}")
    return checks

# COMMAND ----------

# MAGIC %md ## 7. Run everything

# COMMAND ----------

def run_pipeline() -> None:
    create_schemas()
    for table in TABLES:
        ingest_to_bronze(table)
    for table, keys in TABLES.items():
        upsert_to_silver(table, keys)
    build_dim_customer()
    build_dim_product()
    build_fact_sales()
    build_sales_by_city_month()
    run_quality_checks()

    print("\nRow counts")
    for layer in (BRONZE, SILVER):
        for table in TABLES:
            print(f"  {layer}.{table}: {spark.table(f'{layer}.{table}').count():,}")
    for table in ("dim_customer", "dim_product", "fact_sales", "sales_by_city_month"):
        print(f"  {GOLD}.{table}: {spark.table(f'{GOLD}.{table}').count():,}")


run_pipeline()

# COMMAND ----------

# MAGIC %md ## 8. Look at the result: history of customers who changed

# COMMAND ----------

dim_customer = spark.table(f"{GOLD}.dim_customer")
customers_with_history = dim_customer.filter("NOT is_current").select("customer_id").distinct()

display(
    dim_customer.join(customers_with_history, "customer_id")
    .select("customer_id", "city", "state", "effective_from", "effective_to", "is_current")
    .orderBy("customer_id", "effective_from")
)

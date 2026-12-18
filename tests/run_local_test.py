"""
Local test for notebooks/incremental_scd2_pipeline.py (no Azure needed).

It plays the role of Azure SQL + ADF:
  run 1: writes the day-1 data (same numbers as sql/03_seed_day1.sql) as Parquet "copy" files
  run 2: writes only the day-2 changed rows (same changes as sql/04_day2_changes.sql)
  run 3: no new files (checks that re-running changes nothing)
and runs the notebook logic after each run. Auto Loader is Databricks-only, so bronze is
replaced here by a batch reader that also reads each file only once.

Run:  python tests/run_local_test.py
"""
import datetime as dt
import os
import re
import shutil
import sys
import tempfile
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

HERE = os.path.dirname(os.path.abspath(__file__))
NOTEBOOK = os.path.join(HERE, "..", "notebooks", "incremental_scd2_pipeline.py")
WORK = tempfile.mkdtemp(prefix="scd2_test_")

spark = (
    SparkSession.builder.master("local[2]").appName("scd2-test")
    .config("spark.sql.warehouse.dir", os.path.join(WORK, "warehouse"))
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


# ---------------------------------------------------------------- MERGE emulator
# The Delta Lake jar cannot be downloaded in this test environment, so tables are stored as
# Parquet and this small class reproduces the Delta MERGE rules the notebook uses:
#   - a target row is "matched" when the merge condition is true for some source row
#   - matched rows are updated (only if the clause condition is true)
#   - source rows that match NO target row are inserted
class FakeDeltaTable:
    def __init__(self, name):
        self.name, self.target_alias = name, "t"

    @classmethod
    def forName(cls, _spark, name):
        return cls(name)

    def alias(self, a):
        self.target_alias = a
        return self

    def merge(self, source, condition):
        return FakeMerge(self, source, condition)


class FakeMerge:
    def __init__(self, table, source, condition):
        self.table, self.source, self.condition = table, source, condition
        self.matched = None
        self.not_matched = None

    def whenMatchedUpdateAll(self, condition=None):
        self.matched = ("all", condition, None)
        return self

    def whenMatchedUpdate(self, condition=None, set=None):
        self.matched = ("set", condition, set)
        return self

    def whenNotMatchedInsertAll(self):
        self.not_matched = ("all", None)
        return self

    def whenNotMatchedInsert(self, values=None):
        self.not_matched = ("values", values)
        return self

    def execute(self):
        target = spark.table(self.table.name)
        schema, cols = target.schema, target.columns
        # Materialise both sides once, so the generated row ids stay the same in every join below.
        t = target.withColumn("_tid", F.monotonically_increasing_id()).localCheckpoint().alias("t")
        s = self.source.withColumn("_sid", F.monotonically_increasing_id()).localCheckpoint().alias("s")
        pairs = t.join(s, F.expr(self.condition), "inner")

        parts = []
        if self.matched:
            kind, cond, assignments = self.matched
            upd = pairs.filter(F.expr(cond)) if cond else pairs
            if kind == "all":
                upd_rows = upd.select(*[F.col(f"s.{c}").alias(c) for c in cols], F.col("t._tid"))
            else:
                upd_rows = upd.select(*[(F.expr(assignments[c]) if c in assignments else F.col(f"t.{c}")).alias(c)
                                        for c in cols], F.col("t._tid"))
            upd_rows = upd_rows.localCheckpoint()
            parts.append(upd_rows.drop("_tid"))
            kept = t.join(upd_rows.select("_tid"), "_tid", "left_anti")
        else:
            kept = t
        parts.append(kept.select(*cols))

        if self.not_matched:
            kind, values = self.not_matched
            matched_ids = pairs.select(F.col("s._sid")).distinct()
            ins = s.join(matched_ids, "_sid", "left_anti").alias("s")
            exprs = [F.col(f"s.{c}") for c in cols] if kind == "all" else [F.expr(values[c]) for c in cols]
            parts.append(ins.select(*[e.alias(c) for e, c in zip(exprs, cols)]))

        result = parts[0].select(*[F.col(f.name).cast(f.dataType) for f in schema])
        for p in parts[1:]:
            result = result.unionByName(p.select(*[F.col(f.name).cast(f.dataType) for f in schema]))
        rows = result.collect()
        spark.createDataFrame(rows, schema).write.mode("overwrite").format("parquet").saveAsTable(self.table.name)

# ---------------------------------------------------------------- load the notebook code
source = open(NOTEBOOK).read()
cells = source.split("# COMMAND ----------")
ns = {"spark": spark, "display": lambda df: df.show(50, truncate=False), "FakeDeltaTable": FakeDeltaTable}
for cell in cells:
    body = "\n".join(l for l in cell.splitlines() if not l.startswith("# MAGIC"))
    if body.strip() == "" or "display(" in body:
        continue
    body = re.sub(r"^run_pipeline\(\)\s*$", "", body, flags=re.M)   # we call it ourselves
    body = body.replace("from delta.tables import DeltaTable", "DeltaTable = FakeDeltaTable")
    body = body.replace('format("delta")', 'format("parquet")').replace("USING DELTA", "USING PARQUET")
    exec(body, ns)

# Local Spark has no Unity Catalog: use two-part names and a local folder for landing.
LANDING = os.path.join(WORK, "landing", "incremental")
ns.update(BRONZE="sales_bronze", SILVER="sales_silver", GOLD="sales_gold", LANDING=LANDING)

seen_files = set()


def local_ingest_to_bronze(table):
    """Stand-in for Auto Loader: append only files not read before."""
    folder = os.path.join(LANDING, table)
    files = sorted(os.path.join(folder, f) for f in os.listdir(folder) if f.endswith(".parquet")) if os.path.isdir(folder) else []
    new = [f for f in files if f not in seen_files]
    if not new:
        return
    df = (spark.read.parquet(*new)
          .withColumn("_ingested_at", F.current_timestamp())
          .withColumn("_source_file", F.input_file_name()))
    df.write.format("parquet").mode("append").option("mergeSchema", "true").saveAsTable(f"sales_bronze.{table}")
    seen_files.update(new)


ns["ingest_to_bronze"] = local_ingest_to_bronze

# ---------------------------------------------------------------- the fake source database
CITIES = [("Delhi", "Delhi"), ("Mumbai", "Maharashtra"), ("Bengaluru", "Karnataka"), ("Gurugram", "Haryana"),
          ("Pune", "Maharashtra"), ("Jaipur", "Rajasthan"), ("Kolkata", "West Bengal"), ("Chennai", "Tamil Nadu")]
CATS = ["Electronics", "Home", "Fashion", "Grocery", "Sports"]
DAY1 = dt.datetime(2026, 12, 15, 9, 0, 0)
DAY2 = dt.datetime(2026, 12, 16, 11, 30, 0)

db = {"customers": {}, "products": {}, "orders": {}, "order_items": {}}
for i in range(1, 201):
    c, s = CITIES[i % 8]
    db["customers"][i] = dict(customer_id=i, customer_name=f"Customer {i}", email=f"customer{i}@example.com",
                              city=c, state=s, updated_at=DAY1)
for i in range(1, 41):
    db["products"][i] = dict(product_id=i, product_name=f"Product {i}", category=CATS[i % 5],
                             unit_price=Decimal(99 + (i * 37) % 1900).quantize(Decimal("0.01")), updated_at=DAY1)
for i in range(1, 1001):
    status = "cancelled" if i % 20 == 0 else "shipped" if i % 10 == 0 else "delivered"
    db["orders"][i] = dict(order_id=i, customer_id=(i * 7) % 200 + 1,
                           order_date=dt.date(2026, 1, 1) + dt.timedelta(days=(i * 13) % 334),
                           status=status, updated_at=DAY1)
    for k in range(1, i % 3 + 2):
        p = db["products"][(i * 3 + k * 11) % 40 + 1]
        db["order_items"][(i, k)] = dict(order_id=i, item_no=k, product_id=p["product_id"],
                                         quantity=(i + k) % 4 + 1, unit_price=p["unit_price"], updated_at=DAY1)


def day2_changes():
    for cid in range(1, 6):
        db["customers"][cid].update(city="Hyderabad", state="Telangana", updated_at=DAY2)
    for cid, c, s in [(201, "Noida", "Uttar Pradesh"), (202, "Lucknow", "Uttar Pradesh"), (203, "Indore", "Madhya Pradesh")]:
        db["customers"][cid] = dict(customer_id=cid, customer_name=f"Customer {cid}",
                                    email=f"customer{cid}@example.com", city=c, state=s, updated_at=DAY2)
    for pid in (1, 2, 3):
        db["products"][pid].update(unit_price=db["products"][pid]["unit_price"] + 100, updated_at=DAY2)
    shipped = sorted(o for o, r in db["orders"].items() if r["status"] == "shipped")[:30]
    for o in shipped:
        db["orders"][o].update(status="delivered", updated_at=DAY2)
    for k in range(1, 21):
        cid = k if k <= 5 else 195 + k if k <= 8 else k * 9 % 200 + 1
        oid = 1000 + k
        db["orders"][oid] = dict(order_id=oid, customer_id=cid, order_date=DAY2.date(), status="placed", updated_at=DAY2)
        p = db["products"][oid % 40 + 1]
        db["order_items"][(oid, 1)] = dict(order_id=oid, item_no=1, product_id=p["product_id"], quantity=2,
                                           unit_price=p["unit_price"], updated_at=DAY2)


SCHEMAS = {
    "customers": "customer_id INT, customer_name STRING, email STRING, city STRING, state STRING, updated_at TIMESTAMP",
    "products": "product_id INT, product_name STRING, category STRING, unit_price DECIMAL(10,2), updated_at TIMESTAMP",
    "orders": "order_id INT, customer_id INT, order_date DATE, status STRING, updated_at TIMESTAMP",
    "order_items": "order_id INT, item_no INT, product_id INT, quantity INT, unit_price DECIMAL(10,2), updated_at TIMESTAMP",
}
watermark = {t: dt.datetime(1900, 1, 1) for t in SCHEMAS}


def adf_copy(run_id):
    """What the ADF pipeline does: copy rows with old < updated_at <= new, then move the watermark."""
    copied = {}
    for table, schema in SCHEMAS.items():
        rows = list(db[table].values())
        new_wm = max(r["updated_at"] for r in rows)
        if new_wm == watermark[table]:
            copied[table] = 0
            continue
        delta = [r for r in rows if watermark[table] < r["updated_at"] <= new_wm]
        cols = [c.split()[0] for c in schema.split(", ")]
        df = spark.createDataFrame([tuple(r[c] for c in cols) for r in delta], schema)
        out = os.path.join(LANDING, table, f"{table}_{run_id}.parquet")
        df.coalesce(1).write.mode("overwrite").parquet(out + "_dir")
        part = [f for f in os.listdir(out + "_dir") if f.endswith(".parquet")][0]
        os.makedirs(os.path.dirname(out), exist_ok=True)
        shutil.move(os.path.join(out + "_dir", part), out)
        shutil.rmtree(out + "_dir")
        watermark[table] = new_wm
        copied[table] = len(delta)
    return copied


def counts():
    return {f"{l}.{t}": spark.table(f"{l}.{t}").count()
            for l in ("sales_bronze", "sales_silver") for t in SCHEMAS} | \
           {f"sales_gold.{t}": spark.table(f"sales_gold.{t}").count()
            for t in ("dim_customer", "dim_product", "fact_sales", "sales_by_city_month")}


failures = []


def expect(name, actual, expected):
    ok = actual == expected
    print(f"  {'OK  ' if ok else 'FAIL'} {name}: {actual}" + ("" if ok else f" (expected {expected})"))
    if not ok:
        failures.append(name)


# ---------------------------------------------------------------- run 1 (day 1)
print("\n=== RUN 1: day 1, full first load ===")
print("copied:", adf_copy("run1"))
ns["run_pipeline"]()
c1 = counts()
expect("silver.order_items", c1["sales_silver.order_items"], 2000)
expect("dim_customer rows", c1["sales_gold.dim_customer"], 200)
expect("fact_sales rows", c1["sales_gold.fact_sales"], 2000)

# ---------------------------------------------------------------- run 2 (day 2)
day2_changes()
print("\n=== RUN 2: day 2, only changed rows ===")
copied = adf_copy("run2")
print("copied:", copied)
expect("rows copied", copied, {"customers": 8, "products": 3, "orders": 50, "order_items": 20})
ns["run_pipeline"]()
c2 = counts()
expect("bronze.customers (history of every change)", c2["sales_bronze.customers"], 208)
expect("silver.customers (one row per customer)", c2["sales_silver.customers"], 203)
expect("dim_customer rows (203 + 5 old versions)", c2["sales_gold.dim_customer"], 208)
expect("fact_sales rows", c2["sales_gold.fact_sales"], 2020)

dim = spark.table("sales_gold.dim_customer")
print("\n  SCD2 history for customer 1:")
dim.filter("customer_id = 1").orderBy("effective_from").select(
    "customer_id", "city", "effective_from", "effective_to", "is_current").show(truncate=False)
expect("customer 1 versions", dim.filter("customer_id = 1").count(), 2)
expect("customer 1 current city", dim.filter("customer_id = 1 AND is_current").first()["city"], "Hyderabad")

fact = spark.table("sales_gold.fact_sales")
old_order = fact.filter("customer_id = 1 AND order_id < 1000").select("city_at_order").distinct().collect()
new_order = fact.filter("order_id = 1001").first()
expect("customer 1 old orders keep the OLD city", [r[0] for r in old_order], ["Mumbai"])
expect("customer 1 new order (1001) has the NEW city", new_order["city_at_order"], "Hyderabad")
expect("product 1 price in silver", spark.table("sales_silver.products").filter("product_id = 1").first()["unit_price"],
       db["products"][1]["unit_price"])
expect("delivered orders after day 2",
       spark.table("sales_silver.orders").filter("status = 'shipped'").count(), 20)

# ---------------------------------------------------------------- run 3 (nothing new)
print("\n=== RUN 3: nothing changed (re-run must not change anything) ===")
print("copied:", adf_copy("run3"))
ns["run_pipeline"]()
expect("all counts unchanged", counts(), c2)

spark.stop()
shutil.rmtree(WORK, ignore_errors=True)
print("\nRESULT:", "ALL CHECKS PASSED" if not failures else f"FAILED: {failures}")
sys.exit(1 if failures else 0)

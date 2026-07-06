# Databricks notebook source
# Databricks notebook source
# validate_raw_data  (read-only sanity checks on the generated batches)
# -----------------------------------------------------------------------------
# Confirms: files parse, CDC operation mix is correct, all injected bad records
# are present, and batch_004 data is genuinely back-dated. Creates no tables.
# -----------------------------------------------------------------------------

from pyspark.sql import functions as F

RAW = "/Volumes/ecommerce/ecommerce_bronze/landing/raw"
def csv_df(b, f):  return spark.read.csv(f"{RAW}/{b}/{f}", header=True, inferSchema=True)
def csv_str(b, f): return spark.read.csv(f"{RAW}/{b}/{f}", header=True, inferSchema=False)  # all strings
def json_df(b, f): return spark.read.json(f"{RAW}/{b}/{f}")

results = []
def check(name, ok, detail=""):
    status = "PASS" if ok else "FAIL"
    results.append((status, name, str(detail)))
    print(f"[{status}] {name}  {detail}")

# COMMAND ----------

# ---- 1. CDC operation distribution (read back from disk) --------------------
for b, f in [("batch_002","orders_cdc.csv"), ("batch_003","orders_cdc.csv"),
             ("batch_004","orders_cdc.csv"), ("batch_002","customers_cdc.csv"),
             ("batch_003","customers_cdc.csv")]:
    print(f"\n{b}/{f} operation counts:")
    display(csv_df(b, f).groupBy("operation").count().orderBy("operation"))

# Assert the expected mix on the busiest CDC file
o2 = csv_df("batch_002", "orders_cdc.csv")
ops = {r["operation"]: r["count"] for r in o2.groupBy("operation").count().collect()}
check("batch_002 orders has Inserts and Updates", ops.get("I",0) >= 2000 and ops.get("U",0) == 1200, ops)
o3 = csv_df("batch_003", "orders_cdc.csv")
ops3 = {r["operation"]: r["count"] for r in o3.groupBy("operation").count().collect()}
check("batch_003 orders has Updates and Deletes", ops3.get("U",0) == 600 and ops3.get("D",0) == 15, ops3)

# COMMAND ----------

# ---- 2. Injected bad records are present ------------------------------------
o2s = csv_str("batch_002", "orders_cdc.csv")
check("order with missing customer_id",
      o2s.filter("customer_id IS NULL OR customer_id = ''").count() >= 1)
VALID_STATUS = ["created","paid","shipped","delivered","cancelled","returned"]
check("order with invalid status",
      o2s.filter(~F.col("order_status").isin(VALID_STATUS)).count() >= 1)
check("duplicate order_id present",
      o2s.groupBy("order_id").count().filter("count > 1").count() >= 1)

check("product with negative price",
      csv_df("batch_002","products_cdc.csv").filter("price < 0").count() >= 1)
check("order_item with quantity = 0",
      csv_df("batch_002","order_items.csv").filter("quantity = 0").count() >= 1)
check("payment with negative amount",
      csv_df("batch_002","payments.csv").filter("payment_amount < 0").count() >= 1)
check("web_event with missing event_type",
      json_df("batch_002","web_events.json").filter("event_type IS NULL").count() >= 1)

# over-refund: refund_amount greater than the total paid on its order
pay_by_order = spark.read.csv(f"{RAW}/*/payments.csv", header=True, inferSchema=True) \
                    .groupBy("order_id").agg(F.sum("payment_amount").alias("paid"))
over = csv_df("batch_003","refunds.csv").join(pay_by_order, "order_id") \
        .filter("refund_amount > paid").count()
check("refund larger than payment", over >= 1, f"{over} over-refund rows")

# COMMAND ----------

# ---- 3. Late-arriving data is genuinely back-dated --------------------------
o4 = csv_df("batch_004","orders_cdc.csv")
check("batch_004 orders dated before batch (2026-01-22)",
      o4.filter("order_date >= '2026-01-22'").count() == 0,
      f"max order_date = {o4.agg(F.max('order_date')).collect()[0][0]}")
p4 = csv_df("batch_004","payments.csv")
check("batch_004 payments back-dated",
      p4.filter("payment_date >= '2026-01-22'").count() == 0)
r4 = csv_df("batch_004","refunds.csv")
check("batch_004 refunds are for OLD orders (id < 200001)",
      r4.filter("order_id >= 200001").count() == 0)

print("\nSample of the injected bad order rows (batch_002):")
display(o2s.filter("CAST(order_id AS LONG) >= 990001").orderBy("order_id"))
print("Sample of late-arriving orders (batch_004):")
display(o4.select("order_id","order_date","updated_at","operation").limit(5))

# COMMAND ----------

# ---- 4. Summary -------------------------------------------------------------
fails = [r for r in results if r[0] == "FAIL"]
print(f"\n{len(results)} checks run, {len(fails)} failed.")
display(spark.createDataFrame(results, ["status","check","detail"]))
# Databricks notebook source
# Databricks notebook source
# 03_merge_to_silver.py   (PART A of 3 — append tables + framework)
# -----------------------------------------------------------------------------
# Silver = clean + validate + route bad rows to quarantine.
#   PART A: silver_payments, silver_order_items, silver_refunds, silver_web_events
#   PART B (added later): MERGE/UPSERT for silver_products + silver_orders
#   PART C (added later): SCD Type 2 for silver_customers
#
# Pattern: cast types -> _error (first failing rule) ->
#          good rows to Silver (idempotent append by batch), bad rows to quarantine.
# Widget 'batch_id': "ALL" (default) processes batches in order, or one batch.
# -----------------------------------------------------------------------------

# COMMAND ----------

import uuid
from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, TimestampType

CATALOG       = "ecommerce"
BRONZE_SCHEMA = "ecommerce_bronze"
SILVER_SCHEMA = "ecommerce_silver"
AUDIT_SCHEMA  = "ecommerce_audit"
NOTEBOOK_NAME = "03_merge_to_silver"
spark.sql(f"USE CATALOG {CATALOG}")

VALID_PAYMENT_STATUS = ["success", "failed", "pending"]
VALID_EVENT_TYPES    = ["product_view", "add_to_cart", "checkout", "purchase"]

LOG_SCHEMA = StructType([
    StructField("run_id", StringType()),         StructField("batch_id", StringType()),
    StructField("notebook_name", StringType()),  StructField("layer_name", StringType()),
    StructField("status", StringType()),         StructField("rows_read", LongType()),
    StructField("rows_written", LongType()),      StructField("started_at", TimestampType()),
    StructField("finished_at", TimestampType()), StructField("error_message", StringType()),
])

# COMMAND ----------

# ---- Shared framework -------------------------------------------------------
def bronze_batch(table, batch_id):
    return spark.table(f"{BRONZE_SCHEMA}.{table}").filter(F.col("_batch_id") == batch_id)

def quarantine(bad_df, source_table, batch_id, key_col):
    """Route rows carrying a populated _error column into the audit quarantine."""
    full = f"{AUDIT_SCHEMA}.quarantine_records"
    spark.sql(f"DELETE FROM {full} WHERE batch_id='{batch_id}' AND source_table='{source_table}'")
    n = bad_df.count()
    if n == 0:
        return 0
    data_cols = [c for c in bad_df.columns if not c.startswith("_")]
    src = F.col("_source_file") if "_source_file" in bad_df.columns else F.lit(None).cast("string")
    (bad_df
        .withColumn("quarantine_id", F.expr("uuid()"))
        .withColumn("batch_id",      F.lit(batch_id))
        .withColumn("source_table",  F.lit(source_table))
        .withColumn("source_file",   src)
        .withColumn("record_key",    F.col(key_col).cast("string"))
        .withColumn("error_reason",  F.col("_error"))
        .withColumn("raw_record",    F.to_json(F.struct(*[F.col(c) for c in data_cols])))
        .withColumn("created_at",    F.current_timestamp())
        .select("quarantine_id","batch_id","source_table","source_file",
                "record_key","error_reason","raw_record","created_at")
        .write.format("delta").mode("append").saveAsTable(full))
    return n

def write_silver_append(table, batch_id, good_df):
    full = f"{SILVER_SCHEMA}.{table}"
    good_df = good_df.drop("_error", "_source_file", "_ingestion_timestamp")
    if spark.catalog.tableExists(full):
        spark.sql(f"DELETE FROM {full} WHERE _batch_id = '{batch_id}'")
    good_df.write.format("delta").mode("append").saveAsTable(full)
    return good_df.count()

def run_append_table(batch_id, source_table, target_table, df_with_error, key_col):
    n_bad  = quarantine(df_with_error.filter("_error IS NOT NULL"), source_table, batch_id, key_col)
    good   = df_with_error.filter("_error IS NULL").dropDuplicates([key_col])
    n_good = write_silver_append(target_table, batch_id, good)
    print(f"  {target_table:<22} good={n_good:>6}  quarantined={n_bad}")
    return n_good, n_bad

def log_run(batch_id, status, rows_read, rows_written, started, error=None):
    row = [(str(uuid.uuid4()), batch_id, NOTEBOOK_NAME, "silver", status,
            int(rows_read), int(rows_written), started, datetime.now(), error)]
    (spark.createDataFrame(row, LOG_SCHEMA).write.format("delta").mode("append")
        .saveAsTable(f"{AUDIT_SCHEMA}.pipeline_run_log"))

# COMMAND ----------

# ---- Per-table cleaning (PART A) --------------------------------------------
def silver_payments(batch_id):
    df = bronze_batch("bronze_payments", batch_id).select(
        F.col("payment_id").cast("long").alias("payment_id"),
        F.col("order_id").cast("long").alias("order_id"),
        F.lower(F.trim("payment_method")).alias("payment_method"),
        F.lower(F.trim("payment_status")).alias("payment_status"),
        F.col("payment_amount").cast("double").alias("payment_amount"),
        F.col("payment_date").cast("date").alias("payment_date"),
        F.col("_batch_id"), F.col("_source_file"))
    df = df.withColumn("_error",
        F.when(F.col("payment_id").isNull(), "missing payment_id")
         .when(F.col("order_id").isNull(), "missing order_id")
         .when(F.col("payment_amount").isNull() | (F.col("payment_amount") < 0), "negative payment_amount")
         .when(~F.col("payment_status").isin(VALID_PAYMENT_STATUS), "invalid payment_status")
         .otherwise(None))
    return run_append_table(batch_id, "bronze_payments", "silver_payments", df, "payment_id")

def silver_order_items(batch_id):
    df = bronze_batch("bronze_order_items", batch_id).select(
        F.col("order_item_id").cast("long").alias("order_item_id"),
        F.col("order_id").cast("long").alias("order_id"),
        F.col("product_id").cast("long").alias("product_id"),
        F.col("quantity").cast("int").alias("quantity"),
        F.col("unit_price").cast("double").alias("unit_price"),
        F.col("_batch_id"), F.col("_source_file"))
    df = df.withColumn("_error",
        F.when(F.col("order_id").isNull(), "missing order_id")
         .when(F.col("product_id").isNull(), "missing product_id")
         .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "quantity must be > 0")
         .when(F.col("unit_price").isNull() | (F.col("unit_price") < 0), "unit_price must be >= 0")
         .otherwise(None))
    return run_append_table(batch_id, "bronze_order_items", "silver_order_items", df, "order_item_id")

def silver_refunds(batch_id):
    df = bronze_batch("bronze_refunds", batch_id).select(
        F.col("refund_id").cast("long").alias("refund_id"),
        F.col("order_id").cast("long").alias("order_id"),
        F.col("payment_id").cast("long").alias("payment_id"),
        F.col("refund_amount").cast("double").alias("refund_amount"),
        F.lower(F.trim("refund_reason")).alias("refund_reason"),
        F.col("refund_date").cast("date").alias("refund_date"),
        F.col("_batch_id"), F.col("_source_file"))
    # total successfully paid per order, across all batches loaded so far
    paid = (spark.table(f"{SILVER_SCHEMA}.silver_payments")
                 .filter("payment_status = 'success'")
                 .groupBy("order_id").agg(F.sum("payment_amount").alias("_paid")))
    df = df.join(paid, "order_id", "left").withColumn("_error",
        F.when(F.col("refund_id").isNull(), "missing refund_id")
         .when(F.col("order_id").isNull(), "missing order_id")
         .when(F.col("refund_amount").isNull() | (F.col("refund_amount") < 0), "negative refund_amount")
         .when(F.col("_paid").isNotNull() & (F.col("refund_amount") > F.col("_paid")), "refund exceeds payment")
         .otherwise(None)).drop("_paid")
    return run_append_table(batch_id, "bronze_refunds", "silver_refunds", df, "refund_id")

def silver_web_events(batch_id):
    df = bronze_batch("bronze_web_events", batch_id).select(
        F.col("event_id").cast("long").alias("event_id"),
        F.col("customer_id").cast("long").alias("customer_id"),
        F.col("product_id").cast("long").alias("product_id"),
        F.col("session_id").cast("string").alias("session_id"),
        F.lower(F.trim("event_type")).alias("event_type"),
        F.col("event_timestamp").cast("timestamp").alias("event_timestamp"),
        F.col("_batch_id"), F.col("_source_file"))
    df = df.withColumn("_error",
        F.when(F.col("event_id").isNull(), "missing event_id")
         .when(F.col("event_type").isNull() | ~F.col("event_type").isin(VALID_EVENT_TYPES),
               "invalid or missing event_type")
         .otherwise(None))
    return run_append_table(batch_id, "bronze_web_events", "silver_web_events", df, "event_id")


# COMMAND ----------

# ---- PART B: MERGE/UPSERT for products + orders -----------------------------
from pyspark.sql.window import Window

VALID_ORDER_STATUS = ["created","paid","shipped","delivered","cancelled","returned"]

# Target tables must exist before MERGE
spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER_SCHEMA}.silver_products (
  product_id BIGINT, product_name STRING, category STRING, brand STRING,
  price DOUBLE, cost DOUBLE, created_at TIMESTAMP, updated_at TIMESTAMP) USING DELTA""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER_SCHEMA}.silver_orders (
  order_id BIGINT, customer_id BIGINT, order_date DATE, order_status STRING,
  shipping_country STRING, shipping_city STRING, created_at TIMESTAMP, updated_at TIMESTAMP) USING DELTA""")

PRODUCTS_MERGE_SQL = f"""
MERGE INTO {SILVER_SCHEMA}.silver_products t
USING staged_products s ON t.product_id = s.product_id
WHEN MATCHED AND s.operation = 'd' THEN DELETE
WHEN MATCHED AND s.operation = 'u' THEN UPDATE SET
  t.product_name=s.product_name, t.category=s.category, t.brand=s.brand,
  t.price=s.price, t.cost=s.cost, t.updated_at=s.updated_at
WHEN NOT MATCHED AND s.operation IN ('i','u') THEN INSERT
  (product_id, product_name, category, brand, price, cost, created_at, updated_at)
  VALUES (s.product_id, s.product_name, s.category, s.brand, s.price, s.cost, current_timestamp(), s.updated_at)
"""

ORDERS_MERGE_SQL = f"""
MERGE INTO {SILVER_SCHEMA}.silver_orders t
USING staged_orders s ON t.order_id = s.order_id
WHEN MATCHED AND s.operation = 'd' THEN DELETE
WHEN MATCHED AND s.operation = 'u' THEN UPDATE SET
  t.customer_id=s.customer_id, t.order_date=s.order_date, t.order_status=s.order_status,
  t.shipping_country=s.shipping_country, t.shipping_city=s.shipping_city, t.updated_at=s.updated_at
WHEN NOT MATCHED AND s.operation IN ('i','u') THEN INSERT
  (order_id, customer_id, order_date, order_status, shipping_country, shipping_city, created_at, updated_at)
  VALUES (s.order_id, s.customer_id, s.order_date, s.order_status, s.shipping_country, s.shipping_city, current_timestamp(), s.updated_at)
"""

def _stage_latest(good, key):
    """Exact-dedupe, then keep the latest row per key (CDC staging)."""
    w = Window.partitionBy(key).orderBy(F.col("updated_at").desc())
    return good.dropDuplicates().withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

def silver_products_merge(batch_id):
    df = bronze_batch("bronze_products", batch_id).select(
        F.col("product_id").cast("long").alias("product_id"),
        F.trim("product_name").alias("product_name"),
        F.trim("category").alias("category"),
        F.trim("brand").alias("brand"),
        F.col("price").cast("double").alias("price"),
        F.col("cost").cast("double").alias("cost"),
        F.col("updated_at").cast("timestamp").alias("updated_at"),
        F.lower(F.trim("operation")).alias("operation"),
        F.col("_batch_id"), F.col("_source_file"))
    df = df.withColumn("_error",
        F.when(F.col("product_id").isNull(), "missing product_id")
         .when(F.col("price").isNull() | (F.col("price") < 0), "negative or missing price")
         .when(F.col("cost").isNull() | (F.col("cost") < 0), "negative or missing cost")
         .otherwise(None))
    n_bad = quarantine(df.filter("_error IS NOT NULL"), "bronze_products", batch_id, "product_id")
    good  = df.filter("_error IS NULL").drop("_error", "_source_file", "_batch_id")
    staged = _stage_latest(good, "product_id")
    n_good = staged.count()
    staged.createOrReplaceTempView("staged_products")
    spark.sql(PRODUCTS_MERGE_SQL)
    print(f"  silver_products        staged={n_good:>6}  quarantined={n_bad}")
    return n_good, n_bad

def silver_orders_merge(batch_id):
    df = bronze_batch("bronze_orders", batch_id).select(
        F.col("order_id").cast("long").alias("order_id"),
        F.col("customer_id").cast("long").alias("customer_id"),
        F.col("order_date").cast("date").alias("order_date"),
        F.lower(F.trim("order_status")).alias("order_status"),
        F.initcap(F.trim("shipping_country")).alias("shipping_country"),
        F.initcap(F.trim("shipping_city")).alias("shipping_city"),
        F.col("updated_at").cast("timestamp").alias("updated_at"),
        F.lower(F.trim("operation")).alias("operation"),
        F.col("_batch_id"), F.col("_source_file"))
    df = df.withColumn("_error",
        F.when(F.col("order_id").isNull(), "missing order_id")
         .when(F.col("customer_id").isNull(), "missing customer_id")
         .when(~F.col("order_status").isin(VALID_ORDER_STATUS), "invalid order_status")
         .otherwise(None))
    n_bad = quarantine(df.filter("_error IS NOT NULL"), "bronze_orders", batch_id, "order_id")
    good  = df.filter("_error IS NULL").drop("_error", "_source_file", "_batch_id")
    staged = _stage_latest(good, "order_id")
    n_good = staged.count()
    staged.createOrReplaceTempView("staged_orders")
    spark.sql(ORDERS_MERGE_SQL)
    print(f"  silver_orders          staged={n_good:>6}  quarantined={n_bad}")
    return n_good, n_bad

# COMMAND ----------

# ---- PART C: SCD Type 2 for customers ---------------------------------------
spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER_SCHEMA}.silver_customers (
  customer_sk STRING, customer_id BIGINT, first_name STRING, last_name STRING,
  email STRING, country STRING, city STRING, signup_date DATE, customer_segment STRING,
  valid_from TIMESTAMP, valid_to TIMESTAMP, is_current BOOLEAN,
  created_at TIMESTAMP, updated_at TIMESTAMP) USING DELTA""")

TRACKED = ["email", "country", "city", "customer_segment"]
_changed = " OR ".join([f"t.{a} <> s.{a}" for a in TRACKED])

CUSTOMERS_SCD2_SQL = f"""
MERGE INTO {SILVER_SCHEMA}.silver_customers t
USING scd_staged s
ON t.customer_id = s.mergeKey AND t.is_current = true
WHEN MATCHED AND ({_changed})
  THEN UPDATE SET t.is_current = false, t.valid_to = s.valid_from, t.updated_at = s.updated_at
WHEN NOT MATCHED THEN
  INSERT (customer_sk, customer_id, first_name, last_name, email, country, city, signup_date,
          customer_segment, valid_from, valid_to, is_current, created_at, updated_at)
  VALUES (uuid(), s.customer_id, s.first_name, s.last_name, s.email, s.country, s.city, s.signup_date,
          s.customer_segment, s.valid_from, NULL, true, current_timestamp(), s.updated_at)
"""

def silver_customers_scd2(batch_id):
    raw = bronze_batch("bronze_customers", batch_id).select(
        F.col("customer_id").cast("long").alias("customer_id"),
        F.trim("first_name").alias("first_name"),
        F.trim("last_name").alias("last_name"),
        F.lower(F.trim("email")).alias("email"),
        F.initcap(F.trim("country")).alias("country"),
        F.initcap(F.trim("city")).alias("city"),
        F.col("signup_date").cast("date").alias("signup_date"),
        F.lower(F.trim("customer_segment")).alias("customer_segment"),
        F.col("updated_at").cast("timestamp").alias("updated_at"),
        F.col("_batch_id"), F.col("_source_file"))
    raw = raw.withColumn("_error",
        F.when(F.col("customer_id").isNull(), "missing customer_id")
         .when(F.col("email").isNull() | (F.length(F.col("email")) == 0), "missing email")
         .otherwise(None))
    n_bad = quarantine(raw.filter("_error IS NOT NULL"), "bronze_customers", batch_id, "customer_id")
    good  = raw.filter("_error IS NULL").drop("_error", "_source_file", "_batch_id")

    # latest row per customer in this batch; the change takes effect at updated_at
    updates = _stage_latest(good, "customer_id").withColumn("valid_from", F.col("updated_at"))
    n_good = updates.count()
    if n_good == 0:
        print(f"  silver_customers       staged=     0  quarantined={n_bad}")
        return 0, n_bad

    # incoming rows that actually change a TRACKED attribute on an existing current row
    cur = (spark.table(f"{SILVER_SCHEMA}.silver_customers")
                .filter("is_current = true")
                .select(F.col("customer_id").alias("c_id"),
                        *[F.col(a).alias("c_" + a) for a in TRACKED]))
    changed = (updates.join(cur, updates.customer_id == cur.c_id, "inner")
                      .where(" OR ".join([f"{a} <> c_{a}" for a in TRACKED]))
                      .select(updates.columns))

    # SCD2 staging: changed rows twice (NULL key -> insert new version; id key -> expire old)
    scd_staged = (changed.withColumn("mergeKey", F.lit(None).cast("long"))
                  .unionByName(updates.withColumn("mergeKey", F.col("customer_id")))
                  .select("mergeKey", *updates.columns))
    scd_staged.createOrReplaceTempView("scd_staged")
    spark.sql(CUSTOMERS_SCD2_SQL)
    print(f"  silver_customers       staged={n_good:>6}  quarantined={n_bad}")
    return n_good, n_bad 

# COMMAND ----------

# ---- Run --------------------------------------------------------------------
dbutils.widgets.text("batch_id", "ALL")
selected = dbutils.widgets.get("batch_id")
ALL = ["batch_001", "batch_002", "batch_003", "batch_004"]
batches = ALL if selected == "ALL" else [selected]

# SCD2 history is not converge-idempotent like a keyed MERGE, so rebuild it
# cleanly on a full run (single-batch runs apply incrementally).
if selected == "ALL":
    spark.sql(f"TRUNCATE TABLE {SILVER_SCHEMA}.silver_customers")

for batch_id in batches:
    print(f"\n=== Silver — {batch_id} ===")
    started = datetime.now()
    try:
        read_total, write_total = 0, 0
        for fn in [silver_customers_scd2, silver_products_merge, silver_orders_merge,
                   silver_payments, silver_order_items, silver_refunds, silver_web_events]:
            g, b = fn(batch_id)
            write_total += g
            read_total  += g + b
        log_run(batch_id, "SUCCESS", read_total, write_total, started)
        print(f"  -> {batch_id}: processed {read_total}, written {write_total}")
    except Exception as e:
        log_run(batch_id, "FAILED", 0, 0, started, str(e))
        raise

# COMMAND ----------

# ---- Verify (full Silver) ---------------------------------------------------
print("Silver counts:")
for t in ["silver_customers","silver_products","silver_orders","silver_payments",
          "silver_order_items","silver_refunds","silver_web_events"]:
    print(f"  {t:<22} {spark.table(f'{SILVER_SCHEMA}.{t}').count():>7}")

c = spark.table(f"{SILVER_SCHEMA}.silver_customers")
current  = c.filter("is_current = true").count()
distinct = c.select("customer_id").distinct().count()
dup_cur  = c.filter("is_current = true").groupBy("customer_id").count().filter("count > 1").count()
print(f"\nSCD2 invariants:")
print(f"  total rows          = {c.count()}")
print(f"  current rows        = {current}")
print(f"  distinct customers  = {distinct}")
print(f"  current == distinct = {current == distinct}   (must be True)")
print(f"  customers w/ >1 current = {dup_cur}   (must be 0)")

print("\nExample customer history (one that changed):")
hist_id = (c.groupBy("customer_id").count().filter("count > 1")
            .orderBy("customer_id").limit(1).collect()[0]["customer_id"])
display(c.filter(F.col("customer_id") == hist_id)
         .select("customer_id","customer_segment","city","country","email",
                 "valid_from","valid_to","is_current").orderBy("valid_from"))

print("Quarantine breakdown (still 7 — customers add none):")
display(spark.sql(f"""SELECT source_table, error_reason, count(*) n
                      FROM {AUDIT_SCHEMA}.quarantine_records
                      GROUP BY source_table, error_reason ORDER BY source_table, error_reason"""))
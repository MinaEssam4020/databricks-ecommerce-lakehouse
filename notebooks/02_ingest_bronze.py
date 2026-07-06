# Databricks notebook source
# Databricks notebook source
# 02_ingest_bronze.py
# -----------------------------------------------------------------------------
# Ingest raw batch files into the seven Bronze Delta tables.
#   - Data kept AS-IS (read as strings); no dropping, no casting (that's Silver).
#   - Adds metadata: _ingestion_timestamp, _source_file, _batch_id
#   - Idempotent per batch (deletes that _batch_id before re-appending)
#   - Logs rows read/written to ecommerce_audit.pipeline_run_log
# Widget 'batch_id': "ALL" (default) ingests all batches in order, or one batch.
# -----------------------------------------------------------------------------

# COMMAND ----------

import uuid
from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, LongType, TimestampType)

# ---- Configuration ----------------------------------------------------------
CATALOG        = "ecommerce"
BRONZE_SCHEMA  = "ecommerce_bronze"
AUDIT_SCHEMA   = "ecommerce_audit"
LANDING_VOLUME = "landing"
RAW            = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/{LANDING_VOLUME}/raw"
NOTEBOOK_NAME  = "02_ingest_bronze"

spark.sql(f"USE CATALOG {CATALOG}")

# CDC entities: (batch_001 filename, later-batch filename)
CDC_ENTITIES = {
    "bronze_customers": ("customers.csv", "customers_cdc.csv"),
    "bronze_products":  ("products.csv",  "products_cdc.csv"),
    "bronze_orders":    ("orders.csv",    "orders_cdc.csv"),
}
APPEND_CSV = {
    "bronze_order_items": "order_items.csv",
    "bronze_payments":    "payments.csv",
    "bronze_refunds":     "refunds.csv",
}
APPEND_JSON = {"bronze_web_events": "web_events.json"}

# Fixed schema so web_events parses identically across batches
WEB_SCHEMA = StructType([
    StructField("event_id", LongType()),       StructField("customer_id", LongType()),
    StructField("product_id", LongType()),     StructField("session_id", StringType()),
    StructField("event_type", StringType()),   StructField("event_timestamp", StringType()),
    StructField("batch_id", StringType()),
])

LOG_SCHEMA = StructType([
    StructField("run_id", StringType()),        StructField("batch_id", StringType()),
    StructField("notebook_name", StringType()), StructField("layer_name", StringType()),
    StructField("status", StringType()),        StructField("rows_read", LongType()),
    StructField("rows_written", LongType()),    StructField("started_at", TimestampType()),
    StructField("finished_at", TimestampType()),StructField("error_message", StringType()),
])


# COMMAND ----------

# ---- Helpers ----------------------------------------------------------------
def add_meta(df, rel_path, batch_id):
    return (df.withColumn("_ingestion_timestamp", F.current_timestamp())
              .withColumn("_source_file", F.lit(rel_path))
              .withColumn("_batch_id", F.lit(batch_id)))

def write_bronze(table, batch_id, df):
    full = f"{BRONZE_SCHEMA}.{table}"
    if spark.catalog.tableExists(full):                      # idempotent re-run
        spark.sql(f"DELETE FROM {full} WHERE _batch_id = '{batch_id}'")
    df.write.format("delta").mode("append").saveAsTable(full)

def ingest_csv(batch_id, table, filename):
    rel = f"{batch_id}/{filename}"
    df  = spark.read.csv(f"{RAW}/{rel}", header=True, inferSchema=False)   # raw -> strings
    df  = add_meta(df, rel, batch_id)
    n   = df.count()
    write_bronze(table, batch_id, df)
    print(f"  {table:<20} <- {rel:<28} {n:>6} rows")
    return n

def ingest_json(batch_id, table, filename):
    rel = f"{batch_id}/{filename}"
    df  = spark.read.schema(WEB_SCHEMA).json(f"{RAW}/{rel}")
    df  = add_meta(df, rel, batch_id)
    n   = df.count()
    write_bronze(table, batch_id, df)
    print(f"  {table:<20} <- {rel:<28} {n:>6} rows")
    return n

def log_run(batch_id, status, rows_read, rows_written, started, error=None):
    row = [(str(uuid.uuid4()), batch_id, NOTEBOOK_NAME, "bronze", status,
            int(rows_read), int(rows_written), started, datetime.now(), error)]
    (spark.createDataFrame(row, LOG_SCHEMA)
          .write.format("delta").mode("append")
          .saveAsTable(f"{AUDIT_SCHEMA}.pipeline_run_log"))


# COMMAND ----------

# ---- Run --------------------------------------------------------------------
dbutils.widgets.text("batch_id", "ALL")
selected = dbutils.widgets.get("batch_id")
ALL = ["batch_001", "batch_002", "batch_003", "batch_004"]
batches = ALL if selected == "ALL" else [selected]

for batch_id in batches:
    print(f"\n=== Ingesting {batch_id} ===")
    started = datetime.now()
    try:
        total = 0
        for table, (full_f, cdc_f) in CDC_ENTITIES.items():
            total += ingest_csv(batch_id, table, full_f if batch_id == "batch_001" else cdc_f)
        for table, fname in APPEND_CSV.items():
            total += ingest_csv(batch_id, table, fname)
        for table, fname in APPEND_JSON.items():
            total += ingest_json(batch_id, table, fname)
        log_run(batch_id, "SUCCESS", total, total, started)
        print(f"  -> {batch_id} SUCCESS, {total} rows")
    except Exception as e:
        log_run(batch_id, "FAILED", 0, 0, started, str(e))
        print(f"  -> {batch_id} FAILED: {e}")
        raise


# COMMAND ----------

# ---- Verify -----------------------------------------------------------------
print("Bronze row counts:")
for t in ["bronze_customers","bronze_products","bronze_orders","bronze_order_items",
          "bronze_payments","bronze_refunds","bronze_web_events"]:
    print(f"  {t:<20} {spark.table(f'{BRONZE_SCHEMA}.{t}').count():>7}")

print("\nPipeline run log:")
display(spark.sql(f"""SELECT batch_id, layer_name, status, rows_read, rows_written, started_at
                      FROM {AUDIT_SCHEMA}.pipeline_run_log ORDER BY started_at"""))

print("Sample bronze_orders (note the _ metadata columns + raw bad rows preserved):")
display(spark.sql(f"SELECT * FROM {BRONZE_SCHEMA}.bronze_orders LIMIT 5"))
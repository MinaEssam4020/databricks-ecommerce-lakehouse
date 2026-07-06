# Databricks notebook source
# Databricks notebook source
# 00_setup.py
# -----------------------------------------------------------------------------
# Bootstrap the e-commerce lakehouse:
#   1. Catalog + four medallion schemas
#   2. Unity Catalog volume to land raw batch files
#   3. Three audit tables (run log, quarantine, DQ results)
# Safe to re-run: every statement uses IF NOT EXISTS.
# -----------------------------------------------------------------------------



# COMMAND ----------


# ---- Configuration (the ONLY place you edit) --------------------------------
CATALOG       = "ecommerce"          # set to "workspace" if you cannot create a catalog
BRONZE_SCHEMA = "ecommerce_bronze"
SILVER_SCHEMA = "ecommerce_silver"
GOLD_SCHEMA   = "ecommerce_gold"
AUDIT_SCHEMA  = "ecommerce_audit"

LANDING_VOLUME = "landing"           # UC volume that will hold the generated raw files
# Raw files will live under:
#   /Volumes/<CATALOG>/<BRONZE_SCHEMA>/<LANDING_VOLUME>/raw/batch_xxx/
RAW_BASE_PATH  = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/{LANDING_VOLUME}/raw"

print(f"Catalog        : {CATALOG}")
print(f"Raw data path  : {RAW_BASE_PATH}")

# COMMAND ----------

# ---- 1. Catalog -------------------------------------------------------------
# Free Edition = serverless + default storage, so a managed catalog needs no LOCATION.
# If your workspace forbids new catalogs, set CATALOG = "workspace" above and re-run.
try:
    spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
    print(f"Catalog '{CATALOG}' is ready.")
except Exception:
    print(f"Could not create catalog '{CATALOG}'.")
    print("Fix: set CATALOG = 'workspace' in the config cell and re-run.")
    raise

spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

# ---- 2. Medallion schemas ---------------------------------------------------
for schema in [BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA, AUDIT_SCHEMA]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    print(f"Schema ready: {CATALOG}.{schema}")

# COMMAND ----------

# ---- 3. Landing volume + raw/ folder ----------------------------------------
spark.sql(f"CREATE VOLUME IF NOT EXISTS {BRONZE_SCHEMA}.{LANDING_VOLUME}")
print(f"Volume ready: {CATALOG}.{BRONZE_SCHEMA}.{LANDING_VOLUME}")

# Batch sub-folders are created later by 01_generate_fake_data.py.
# Here we just make the base raw/ directory (volume sub-dirs are POSIX-accessible).
dbutils.fs.mkdirs(RAW_BASE_PATH)
print(f"Raw landing directory ready: {RAW_BASE_PATH}")

# COMMAND ----------

# ---- 4. Audit tables --------------------------------------------------------
spark.sql(f"""
CREATE TABLE IF NOT EXISTS {AUDIT_SCHEMA}.pipeline_run_log (
    run_id         STRING,
    batch_id       STRING,
    notebook_name  STRING,
    layer_name     STRING,
    status         STRING,        -- STARTED / SUCCESS / FAILED
    rows_read      BIGINT,
    rows_written   BIGINT,
    started_at     TIMESTAMP,
    finished_at    TIMESTAMP,
    error_message  STRING
) USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {AUDIT_SCHEMA}.quarantine_records (
    quarantine_id  STRING,
    batch_id       STRING,
    source_table   STRING,
    source_file    STRING,
    record_key     STRING,
    error_reason   STRING,
    raw_record     STRING,        -- original row as a JSON string
    created_at     TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {AUDIT_SCHEMA}.dq_results (
    check_id       STRING,
    check_name     STRING,
    table_name     STRING,
    batch_id       STRING,
    failed_records BIGINT,
    status         STRING,        -- PASS / FAIL / WARNING
    checked_at     TIMESTAMP
) USING DELTA
""")

print("Audit tables ready: pipeline_run_log, quarantine_records, dq_results")

# COMMAND ----------

# ---- 5. Verification --------------------------------------------------------
print("Schemas:")
display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))

print("Audit tables:")
display(spark.sql(f"SHOW TABLES IN {AUDIT_SCHEMA}"))

print("Volumes:")
display(spark.sql(f"SHOW VOLUMES IN {BRONZE_SCHEMA}"))
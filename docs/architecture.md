# Architecture

## Overview

This project implements a **Medallion (multi-hop) lakehouse** on Databricks Free Edition. Data flows through progressively refined layers, each stored as Delta tables in Unity Catalog, with three audit side-flows tracking data quality and execution.

```
Fake Data Generator
        |
        v
Raw Batch Files (Unity Catalog Volume: /Volumes/ecommerce/ecommerce_bronze/landing/raw)
   batch_001, batch_002, batch_003, batch_004
        |
        v
+-------------------+
|  BRONZE           |  raw, as-is (strings) + _ingestion_timestamp / _source_file / _batch_id
+-------------------+
        |
        v
+-------------------+
|  SILVER           |  cleaned + validated; CDC MERGE (products, orders); SCD2 (customers)
+-------------------+         bad rows -> quarantine_records
        |
        v
+-------------------+
|  GOLD             |  business aggregations, CREATE OR REPLACE from Silver each run
+-------------------+
        |
        v
  Databricks SQL Dashboard

Audit side-flows (ecommerce_audit):
  quarantine_records   <- row-level invalid records (with raw JSON + reason)
  pipeline_run_log     <- one row per notebook run (rows read/written, status, timings)
  dq_results           <- table-level checks (PASS / FAIL / WARNING)
```

## Catalog & schema layout

Everything lives under a dedicated Unity Catalog catalog, `ecommerce`:

| Schema | Contents |
|---|---|
| `ecommerce_bronze` | 7 raw `bronze_*` tables + the `landing` volume |
| `ecommerce_silver` | 7 cleaned `silver_*` tables |
| `ecommerce_gold` | 7 `gold_*` analytics tables |
| `ecommerce_audit` | `pipeline_run_log`, `quarantine_records`, `dq_results` |

## Free Edition design constraints

Databricks Free Edition runs on **serverless compute + Unity Catalog + default storage**. Two consequences shaped the design:

1. **DBFS is restricted.** Raw files are landed in a **Unity Catalog Volume** (`/Volumes/...`) rather than `dbfs:/` or `/mnt/`.
2. **A managed catalog can be created without a storage location** on serverless default storage, so the project creates its own `ecommerce` catalog for clean isolation.

All SQL uses fully-qualified `catalog.schema.table` names so notebooks run identically on serverless notebook compute or a SQL warehouse.

## Why Gold is rebuilt from Silver each run

Gold tables use `CREATE OR REPLACE TABLE ... AS SELECT` from Silver. This is a deliberate choice for a portfolio-scale dataset: it keeps the logic simple and, crucially, makes **late-arriving data correct automatically**. Because Gold is fully recomputed, a back-dated order (batch_004, dated 2026-01-05) or late refund (dated 2026-01-06) is aggregated onto its true date with no incremental-merge complexity.

## Idempotency

The entire pipeline can be re-run safely:

- **Bronze**: delete-then-append by `_batch_id`.
- **Silver (append tables)**: delete-then-append by `_batch_id`; quarantine cleared per batch+table.
- **Silver (MERGE tables)**: `MERGE INTO` converges to the same state on re-run.
- **Silver (SCD2 customers)**: on a full `ALL` run the table is truncated and history rebuilt cleanly (SCD2 is not converge-idempotent like a keyed merge).
- **Gold**: `CREATE OR REPLACE`.
- **DQ**: `dq_results` truncated at the start of each run.

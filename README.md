# End-to-End E-Commerce Lakehouse Pipeline on Databricks

A production-style **data engineering** project that builds a complete **lakehouse** for a fictional international e-commerce company on **Databricks Free Edition**, using a **Medallion Architecture** (Bronze → Silver → Gold), **Delta Lake**, simulated **Change Data Capture (CDC)**, **MERGE/UPSERT**, **Slowly Changing Dimensions (SCD Type 2)**, row-level **quarantine** + table-level **data quality** checks, **audit logging**, a **Databricks Workflow**, and a **Databricks SQL dashboard**.

![Dashboard](docs/screenshots/dashboard.png)

---

## Project Overview

This project simulates an online store that receives daily/incremental batches of data about customers, products, orders, payments, refunds, and website behaviour. The pipeline ingests that data, cleans and validates it, tracks historical changes, builds analytics-ready tables, and surfaces business insights through an interactive dashboard.

It is intentionally built within the constraints of **Databricks Free Edition** (serverless compute, Unity Catalog, default storage, no external cloud storage) to show that a realistic lakehouse can be delivered without paid-only features.

**Headline numbers from the latest run**

| Metric | Value |
|---|---|
| Total revenue | $14.62M |
| Net revenue (after refunds) | $14.08M |
| Total orders | 9,690 |
| Average order value | $1,508 |
| Refund rate | 3.67% |
| Payment failure rate | 6.74% |

---

## Business Problem

The company wants a single, trustworthy analytics platform to answer questions like:

- How much revenue do we make daily and monthly, and how do refunds affect it?
- Which products, categories, and countries perform best?
- Who are our most valuable customers, and how does spend differ by segment?
- Which refund reasons are most common, and which payment methods fail most?
- How do users move through the funnel: product view → add to cart → checkout → purchase?
- How do we correctly handle **late-arriving** data and **changed** customer/product/order records without corrupting historical analytics?

The full list of business questions lives in [`docs/business_questions.md`](docs/business_questions.md).

---

## Architecture

```
Fake Data Generator
        |
        v
Raw Batch Files  (batch_001 .. batch_004, in a Unity Catalog Volume)
        |
        v
Bronze Delta Tables      raw, as-is + ingestion metadata
        |
        v
Silver Delta Tables      cleaned + validated + CDC MERGE + SCD2 customers
        |
        v
Gold Delta Tables        business aggregations (rebuilt from Silver each run)
        |
        v
Databricks SQL Dashboard

Audit side-flows:
  Silver validation  -> ecommerce_audit.quarantine_records   (row-level bad data)
  Each notebook run  -> ecommerce_audit.pipeline_run_log      (execution log)
  DQ checks          -> ecommerce_audit.dq_results            (table-level PASS/FAIL/WARNING)
```

A more detailed walkthrough is in [`docs/architecture.md`](docs/architecture.md).

---

## Tech Stack

- **Databricks Free Edition** (serverless compute, Unity Catalog, default storage)
- **Python** + **PySpark** for data generation, ingestion, cleaning, CDC/MERGE, and SCD2
- **Spark SQL** / **Databricks SQL** for Gold tables, data quality checks, and dashboard queries
- **Delta Lake** for all tables (ACID, `MERGE INTO`, time travel)
- **Databricks Workflows** for orchestration
- **Unity Catalog Volumes** for raw file landing (DBFS is restricted on Free Edition)
- **GitHub** + Markdown documentation

---

## Dataset

Deterministically generated (fixed random seed) so results are reproducible.

| Entity | Approx. volume | Notes |
|---|---|---|
| Customers | 1,000 initial (+250 via CDC) | SCD Type 2 history |
| Products | 200 | CDC price updates |
| Orders | ~10,000 | CDC inserts/updates/deletes |
| Order items | ~20,000 | line items |
| Payments | ~10,000 | insert-only; success/failed/pending |
| Refunds | ~550 | linked to orders/payments |
| Web events | ~52,000 | funnel events (view/cart/checkout/purchase) |

Countries span Egypt, Saudi Arabia, UAE, Germany, UK, and the USA, across eight product categories. The generator **intentionally injects bad records** (missing keys, invalid statuses, negative amounts, zero quantities, over-refunds, duplicates) to exercise the data-quality machinery.

---

## Batch & CDC Strategy

Four batches simulate an incremental, real-world feed:

| Batch | Theme | Highlights |
|---|---|---|
| `batch_001` | Initial full load | All entities, mostly `operation = I` |
| `batch_002` | New activity + updates | New orders, status changes, price updates, failed payments |
| `batch_003` | Refunds, cancellations, deletes | `returned`/`cancelled` statuses, refunds, `operation = D` |
| `batch_004` | Late-arriving data | Orders/payments/refunds dated earlier but arriving now |

CDC-enabled entities (`customers`, `products`, `orders`) carry `operation` (`I`/`U`/`D`), `updated_at`, and `batch_id`. Details: [`docs/data_model.md`](docs/data_model.md).

---

## Medallion Architecture

### Bronze — raw, trusted-as-received
Files are ingested **as-is** (read as strings, nothing dropped) with metadata columns `_ingestion_timestamp`, `_source_file`, `_batch_id`. Ingestion is **idempotent per batch** (delete-then-append by `_batch_id`).

### Silver — cleaned, validated, conformed
Each record is type-cast and validated. A single `_error` column captures the first failing rule; bad rows are routed to `quarantine_records` (with the original row as JSON) instead of being silently dropped. Good rows are written using:
- **MERGE/UPSERT** for `products` and `orders` (handles `I`/`U`/`D`, exact-dedupe, latest-per-key staging),
- **SCD Type 2** for `customers` (tracks history on email/country/city/segment).

### Gold — business-ready analytics
Seven aggregate tables, **rebuilt from Silver each run** with `CREATE OR REPLACE TABLE`. This is what makes **late-arriving data correct automatically** — because Gold is fully recomputed, a back-dated order or refund lands on its true date without any incremental-merge logic.

| Gold table | Purpose |
|---|---|
| `gold_daily_sales` | revenue, orders, AOV, refunds, net revenue per day |
| `gold_monthly_sales` | monthly rollup |
| `gold_product_performance` | revenue, profit, refund rate per product |
| `gold_customer_lifetime_value` | spend per current customer (uses SCD2 current rows only) |
| `gold_refund_analysis` | refunds by reason |
| `gold_payment_method_performance` | success/failure by method |
| `gold_marketing_funnel` | view → cart → checkout → purchase conversion |

---

## SCD Type 2 (Customers)

When a customer changes a tracked attribute (`email`, `country`, `city`, `customer_segment`), the pipeline **expires** the old row (`is_current = false`, sets `valid_to`) and **inserts** a new current row, preserving full history. Invariant verified every run: **exactly one `is_current = true` row per `customer_id`**.

Example:

| customer_id | customer_segment | valid_from | valid_to | is_current |
|---|---|---|---|---|
| 13 | new | 2026-01-01 | 2026-01-08 | false |
| 13 | vip | 2026-01-08 | (null) | true |

![SCD2](docs/screenshots/silver_scd2.png)

---

## MERGE / UPSERT (Products & Orders)

Delta `MERGE INTO` with **explicit column mappings** applies CDC operations idempotently:

- `WHEN MATCHED AND operation = 'd' THEN DELETE`
- `WHEN MATCHED AND operation = 'u' THEN UPDATE SET ...`
- `WHEN NOT MATCHED AND operation IN ('i','u') THEN INSERT ...`

Source rows are exact-deduplicated and reduced to the latest row per key (by `updated_at`) before the merge, so re-running a batch converges to the same final state.

---

## Data Quality: Two Layers

**Row-level (quarantine)** — individual bad records are isolated in `ecommerce_audit.quarantine_records` with an error reason and the raw row, so nothing is lost and everything is auditable.

![Quarantine](docs/screenshots/quarantine_partA.png)

**Table-level (`dq_results`)** — 13 checks run against Silver/Gold and write `PASS` / `FAIL` / `WARNING`. Latest run: **12 PASS, 1 WARNING, 0 FAIL**. The single WARNING (27 orphaned order items) is *expected and explainable* — it comes from the deleted and quarantined orders, demonstrating the checks catch real referential signals.

![DQ results](docs/screenshots/dq_results.png)

Full rules: [`docs/data_quality_rules.md`](docs/data_quality_rules.md).

---

## Audit Logging

Every major notebook writes to `ecommerce_audit.pipeline_run_log` (`run_id`, `batch_id`, `notebook_name`, `layer_name`, `status`, `rows_read`, `rows_written`, timings, `error_message`), giving a complete execution history across Bronze, Silver, Gold, and DQ.

---

## Databricks Workflow

A six-task sequential job orchestrates the pipeline end-to-end. The whole pipeline is **idempotent**, so the job can be re-run repeatedly with identical results.

```
00_setup → 01_generate_fake_data → 02_ingest_bronze → 03_merge_to_silver → 04_build_gold_tables → 05_data_quality_checks
```

![Workflow](docs/screenshots/workflow_success.png)

Design notes: [`docs/workflow_design.md`](docs/workflow_design.md).

---

## Key Business Insights (latest run)

- **Revenue**: $14.62M gross, $14.08M net; refunds ~3.7% of revenue.
- **Funnel**: 31.1K product views → 13.1K add-to-cart (42% view→cart) → 5.2K checkout (39% cart→checkout) → 2.6K purchases (51% checkout→purchase).
- **Customer segments**: revenue splits roughly evenly across `regular`, `vip`, and `new`, with `regular` the largest share.
- **Payments**: overall failure rate 6.7%; failure varies by method.
- **Refund reasons**: "defective" drives the largest refund amount.

---

## How to Run the Project

1. Create a **Databricks Free Edition** account and workspace.
2. Import the notebooks from `notebooks/` into your workspace.
3. Run `00_setup` once to create the catalog, schemas, volume, and audit tables.
4. Either **run notebooks `01`–`05` in order**, or create the **Workflow** (see `docs/workflow_design.md`) and click **Run now**.
5. Build the **SQL dashboard** from `notebooks/06_dashboard_queries.sql` (one dataset per query, one widget per tile).

All notebooks use serverless compute and fully-qualified `ecommerce.<schema>.<table>` names, so they run on either serverless notebook compute or a SQL warehouse.

---

## Repository Structure

```
databricks-ecommerce-lakehouse/
├── README.md
├── .gitignore
├── notebooks/
│   ├── 00_setup.py
│   ├── 01_generate_fake_data.py
│   ├── 02_ingest_bronze.py
│   ├── 03_merge_to_silver.py
│   ├── 04_build_gold_tables.sql
│   ├── 05_data_quality_checks.sql
│   └── 06_dashboard_queries.sql
├── docs/
│   ├── architecture.md
│   ├── data_model.md
│   ├── data_quality_rules.md
│   ├── workflow_design.md
│   ├── business_questions.md
│   └── screenshots/
└── sample_outputs/       (CSV samples of Gold/DQ tables)
```

---

## Future Improvements

Streaming ingestion (Auto Loader / Structured Streaming), Delta Live Tables, dbt for transformations, CI/CD for Databricks, pytest unit tests, Terraform/IaC, real cloud storage, external API ingestion, and ML use cases (recommendations, churn prediction).

---

*Built as a portfolio project to demonstrate end-to-end data engineering on the Databricks lakehouse.*

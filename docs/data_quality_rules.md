# Data Quality Rules

The pipeline enforces data quality at **two levels**, which work together.

## 1. Row-level quarantine (during Silver processing)

As each Bronze batch is cleaned, every record is validated. The **first** failing rule populates an `_error` column; those rows are written to `ecommerce_audit.quarantine_records` (with the original row stored as a JSON string in `raw_record`) instead of being silently dropped. Valid rows continue to Silver.

| Source | Rule | Error reason |
|---|---|---|
| customers | `customer_id` present | missing customer_id |
| customers | `email` present | missing email |
| products | `product_id` present | missing product_id |
| products | `price >= 0` | negative or missing price |
| products | `cost >= 0` | negative or missing cost |
| orders | `order_id` present | missing order_id |
| orders | `customer_id` present | missing customer_id |
| orders | status in valid set | invalid order_status |
| order_items | `order_id` present | missing order_id |
| order_items | `product_id` present | missing product_id |
| order_items | `quantity > 0` | quantity must be > 0 |
| order_items | `unit_price >= 0` | unit_price must be >= 0 |
| payments | `payment_id` present | missing payment_id |
| payments | `order_id` present | missing order_id |
| payments | `payment_amount >= 0` | negative payment_amount |
| payments | status in valid set | invalid payment_status |
| refunds | `refund_id` present | missing refund_id |
| refunds | `order_id` present | missing order_id |
| refunds | `refund_amount >= 0` | negative refund_amount |
| refunds | `refund_amount <= amount paid` | refund exceeds payment |
| web_events | `event_id` present | missing event_id |
| web_events | event_type valid | invalid or missing event_type |

Exact duplicates are also removed during MERGE staging (e.g. a duplicated order row collapses to one).

## 2. Table-level checks (`05_data_quality_checks.sql` → `dq_results`)

After Silver and Gold are built, 13 checks count violating rows and record a status. `dq_results` is truncated at the start of each run.

| check_id | Check | Status logic |
|---|---|---|
| DQ01 | orders.order_id not null | FAIL if any |
| DQ02 | orders.customer_id not null | FAIL if any |
| DQ03 | orders.order_status valid | FAIL if any |
| DQ04 | orders no duplicate order_id | FAIL if any |
| DQ05 | order_items.quantity > 0 | FAIL if any |
| DQ06 | order_items.unit_price >= 0 | FAIL if any |
| DQ07 | payments.payment_amount >= 0 | FAIL if any |
| DQ08 | payments.payment_status valid | FAIL if any |
| DQ09 | refunds.refund_amount >= 0 | FAIL if any |
| DQ10 | one current record per customer_id | FAIL if any |
| DQ11 | gold_daily_sales revenue not negative | FAIL if any |
| DQ12 | payment failure rate watch | WARNING if > 12% |
| DQ13 | order_items orphans (no parent order) | PASS=0, WARNING<200, else FAIL |

## Latest run result

**12 PASS, 1 WARNING, 0 FAIL.**

- DQ01–DQ11 all PASS with 0 failed records — confirms that row-level quarantine removed bad data upstream, so nothing corrupt reached Silver/Gold.
- DQ12 PASS — overall payment failure rate (~6.7%) is under the 12% threshold; the higher rate in `batch_002` is diluted across all batches.
- DQ13 WARNING — 27 orphaned order items. This is **expected and explainable**: it comes from the 15 deleted orders (batch_003) and the 2 quarantined invalid orders (990001, 990002) whose line items lost their parent. The check correctly surfaces a real referential-integrity signal without flagging it as a hard failure.

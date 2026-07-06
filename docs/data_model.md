# Data Model

## CDC metadata (raw CDC files)

CDC-enabled entities (`customers`, `products`, `orders`) carry:

| Column | Meaning |
|---|---|
| `operation` | `I` = insert, `U` = update, `D` = delete |
| `updated_at` | when the change occurred |
| `batch_id` | source batch |

In `batch_001` these are plain files (`customers.csv`); in later batches they are CDC files (`customers_cdc.csv`).

## Bronze metadata (all bronze tables)

| Column | Meaning |
|---|---|
| `_ingestion_timestamp` | when the row was ingested |
| `_source_file` | relative path of the source file |
| `_batch_id` | batch the row came from |

Bronze keeps data **as-is** (read as strings); no casting or dropping happens here.

---

## Silver tables

### silver_customers (SCD Type 2)
`customer_sk`, `customer_id`, `first_name`, `last_name`, `email`, `country`, `city`, `signup_date`, `customer_segment`, `valid_from`, `valid_to`, `is_current`, `created_at`, `updated_at`

Tracked attributes (trigger a new version): `email`, `country`, `city`, `customer_segment`.

### silver_products (MERGE/UPSERT)
`product_id`, `product_name`, `category`, `brand`, `price`, `cost`, `created_at`, `updated_at`

### silver_orders (MERGE/UPSERT)
`order_id`, `customer_id`, `order_date`, `order_status`, `shipping_country`, `shipping_city`, `created_at`, `updated_at`

Valid statuses: `created`, `paid`, `shipped`, `delivered`, `cancelled`, `returned`.

### silver_order_items (append)
`order_item_id`, `order_id`, `product_id`, `quantity`, `unit_price`, `_batch_id`

### silver_payments (append)
`payment_id`, `order_id`, `payment_method`, `payment_status`, `payment_amount`, `payment_date`, `_batch_id`

Valid statuses: `success`, `failed`, `pending`.

### silver_refunds (append)
`refund_id`, `order_id`, `payment_id`, `refund_amount`, `refund_reason`, `refund_date`, `_batch_id`

### silver_web_events (append)
`event_id`, `customer_id`, `product_id`, `session_id`, `event_type`, `event_timestamp`, `_batch_id`

Valid event types: `product_view`, `add_to_cart`, `checkout`, `purchase`.

---

## Gold tables

### gold_daily_sales
`order_date`, `total_orders`, `total_revenue`, `total_customers`, `average_order_value`, `total_refunds`, `net_revenue`

### gold_monthly_sales
`sales_month`, `total_orders`, `total_revenue`, `total_customers`, `average_order_value`, `net_revenue`

### gold_product_performance
`product_id`, `product_name`, `category`, `brand`, `total_quantity_sold`, `total_revenue`, `total_profit`, `refund_count`, `refund_rate`

### gold_customer_lifetime_value
`customer_id`, `customer_name`, `country`, `city`, `customer_segment`, `total_orders`, `total_spent`, `average_order_value`, `first_order_date`, `last_order_date`

Uses only current SCD2 customer rows (`is_current = true`).

### gold_refund_analysis
`refund_reason`, `total_refunds`, `total_refund_amount`, `refund_rate`

### gold_payment_method_performance
`payment_method`, `total_payments`, `successful_payments`, `failed_payments`, `failure_rate`, `total_payment_amount`

### gold_marketing_funnel
`event_date`, `product_views`, `add_to_cart_events`, `checkout_events`, `purchase_events`, `view_to_cart_rate`, `cart_to_checkout_rate`, `checkout_to_purchase_rate`

---

## Audit tables

### ecommerce_audit.pipeline_run_log
`run_id`, `batch_id`, `notebook_name`, `layer_name`, `status`, `rows_read`, `rows_written`, `started_at`, `finished_at`, `error_message`

### ecommerce_audit.quarantine_records
`quarantine_id`, `batch_id`, `source_table`, `source_file`, `record_key`, `error_reason`, `raw_record`, `created_at`

### ecommerce_audit.dq_results
`check_id`, `check_name`, `table_name`, `batch_id`, `failed_records`, `status`, `checked_at`

---

## Key business rules

- **Revenue** = `SUM(quantity * unit_price)` from order items, **excluding cancelled orders**. Returned orders count as revenue and are offset by refunds in `net_revenue`.
- **Net revenue** = gross revenue − refunds.
- A shared `gold_order_facts` temp view (one row per non-cancelled order) feeds daily/monthly/CLV tables so the revenue definition is consistent everywhere.
- **Refund rate** (KPI) uses a revenue denominator; **payment failure rate** uses a payment-count denominator — they are intentionally different ratio types.

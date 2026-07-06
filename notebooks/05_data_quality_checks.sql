-- Databricks notebook source
-- Databricks notebook source
-- 05_data_quality_checks.sql
-- Table-level DQ checks -> ecommerce_audit.dq_results (PASS / FAIL / WARNING).
-- Complements row-level quarantine; most checks should PASS post-cleaning.


-- Fresh results each run
TRUNCATE TABLE ecommerce.ecommerce_audit.dq_results;


-- COMMAND ----------

-- check_id, check_name, table_name, batch_id, failed_records, status, checked_at
-- 1. silver_orders.order_id not null
INSERT INTO ecommerce.ecommerce_audit.dq_results
SELECT 'DQ01', 'orders_order_id_not_null', 'silver_orders', 'ALL',
       COUNT(*), CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END, current_timestamp()
FROM ecommerce.ecommerce_silver.silver_orders WHERE order_id IS NULL;


-- COMMAND ----------

-- 2. silver_orders.customer_id not null
INSERT INTO ecommerce.ecommerce_audit.dq_results
SELECT 'DQ02', 'orders_customer_id_not_null', 'silver_orders', 'ALL',
       COUNT(*), CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END, current_timestamp()
FROM ecommerce.ecommerce_silver.silver_orders WHERE customer_id IS NULL;

-- COMMAND ----------

-- 3. silver_orders.order_status is valid
INSERT INTO ecommerce.ecommerce_audit.dq_results
SELECT 'DQ03', 'orders_status_valid', 'silver_orders', 'ALL',
       COUNT(*), CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END, current_timestamp()
FROM ecommerce.ecommerce_silver.silver_orders
WHERE order_status NOT IN ('created','paid','shipped','delivered','cancelled','returned');

-- COMMAND ----------

-- 4. silver_orders has no duplicate order_id
INSERT INTO ecommerce.ecommerce_audit.dq_results
SELECT 'DQ04', 'orders_no_duplicate_id', 'silver_orders', 'ALL',
       COUNT(*), CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END, current_timestamp()
FROM (SELECT order_id FROM ecommerce.ecommerce_silver.silver_orders
      GROUP BY order_id HAVING COUNT(*) > 1);

-- COMMAND ----------

-- 5. silver_order_items.quantity > 0
INSERT INTO ecommerce.ecommerce_audit.dq_results
SELECT 'DQ05', 'order_items_quantity_positive', 'silver_order_items', 'ALL',
       COUNT(*), CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END, current_timestamp()
FROM ecommerce.ecommerce_silver.silver_order_items WHERE quantity <= 0;

-- COMMAND ----------

-- 6. silver_order_items.unit_price >= 0
INSERT INTO ecommerce.ecommerce_audit.dq_results
SELECT 'DQ06', 'order_items_unit_price_nonneg', 'silver_order_items', 'ALL',
       COUNT(*), CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END, current_timestamp()
FROM ecommerce.ecommerce_silver.silver_order_items WHERE unit_price < 0;

-- COMMAND ----------

-- 7. silver_payments.payment_amount >= 0
INSERT INTO ecommerce.ecommerce_audit.dq_results
SELECT 'DQ07', 'payments_amount_nonneg', 'silver_payments', 'ALL',
       COUNT(*), CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END, current_timestamp()
FROM ecommerce.ecommerce_silver.silver_payments WHERE payment_amount < 0;

-- COMMAND ----------

-- 8. silver_payments.payment_status is valid
INSERT INTO ecommerce.ecommerce_audit.dq_results
SELECT 'DQ08', 'payments_status_valid', 'silver_payments', 'ALL',
       COUNT(*), CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END, current_timestamp()
FROM ecommerce.ecommerce_silver.silver_payments
WHERE payment_status NOT IN ('success','failed','pending');

-- COMMAND ----------

-- 9. silver_refunds.refund_amount >= 0
INSERT INTO ecommerce.ecommerce_audit.dq_results
SELECT 'DQ09', 'refunds_amount_nonneg', 'silver_refunds', 'ALL',
       COUNT(*), CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END, current_timestamp()
FROM ecommerce.ecommerce_silver.silver_refunds WHERE refund_amount < 0;


-- COMMAND ----------

-- 10. only one current record per customer_id (SCD2 invariant)
INSERT INTO ecommerce.ecommerce_audit.dq_results
SELECT 'DQ10', 'customers_one_current_per_id', 'silver_customers', 'ALL',
       COUNT(*), CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END, current_timestamp()
FROM (SELECT customer_id FROM ecommerce.ecommerce_silver.silver_customers
      WHERE is_current = true GROUP BY customer_id HAVING COUNT(*) > 1);

-- COMMAND ----------

-- 11. gold_daily_sales revenue is not negative
INSERT INTO ecommerce.ecommerce_audit.dq_results
SELECT 'DQ11', 'gold_daily_revenue_nonneg', 'gold_daily_sales', 'ALL',
       COUNT(*), CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END, current_timestamp()
FROM ecommerce.ecommerce_gold.gold_daily_sales WHERE total_revenue < 0;

-- COMMAND ----------

-- 12. WARNING-style: overall payment failure rate above 12%?
INSERT INTO ecommerce.ecommerce_audit.dq_results
SELECT 'DQ12', 'payments_failure_rate_watch', 'silver_payments', 'ALL',
       SUM(CASE WHEN payment_status='failed' THEN 1 ELSE 0 END),
       CASE WHEN SUM(CASE WHEN payment_status='failed' THEN 1 ELSE 0 END) / COUNT(*) > 0.12
            THEN 'WARNING' ELSE 'PASS' END,
       current_timestamp()
FROM ecommerce.ecommerce_silver.silver_payments;

-- COMMAND ----------

-- 13. referential: order_items pointing to a missing order (orphans)
INSERT INTO ecommerce.ecommerce_audit.dq_results
SELECT 'DQ13', 'order_items_orphans', 'silver_order_items', 'ALL',
       COUNT(*),
       CASE WHEN COUNT(*) = 0 THEN 'PASS' WHEN COUNT(*) < 200 THEN 'WARNING' ELSE 'FAIL' END,
       current_timestamp()
FROM ecommerce.ecommerce_silver.silver_order_items oi
LEFT JOIN ecommerce.ecommerce_silver.silver_orders o ON oi.order_id = o.order_id
WHERE o.order_id IS NULL;

-- COMMAND ----------

-- Audit: record the DQ run
INSERT INTO ecommerce.ecommerce_audit.pipeline_run_log
SELECT uuid(), 'ALL', '05_data_quality_checks', 'audit',
       (SELECT CASE WHEN COUNT(*) = 0 THEN 'SUCCESS' ELSE 'SUCCESS_WITH_FAILURES' END
        FROM ecommerce.ecommerce_audit.dq_results WHERE status = 'FAIL'),
       (SELECT COUNT(*) FROM ecommerce.ecommerce_audit.dq_results),
       (SELECT COUNT(*) FROM ecommerce.ecommerce_audit.dq_results WHERE status = 'PASS'),
       current_timestamp(), current_timestamp(), CAST(NULL AS STRING);

-- COMMAND ----------

-- Verify: full results
SELECT check_id, check_name, table_name, failed_records, status
FROM ecommerce.ecommerce_audit.dq_results ORDER BY check_id;

-- COMMAND ----------

-- Summary by status
SELECT status, COUNT(*) AS n
FROM ecommerce.ecommerce_audit.dq_results GROUP BY status ORDER BY status;
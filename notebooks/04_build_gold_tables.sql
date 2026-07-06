-- Databricks notebook source
-- Databricks notebook source
-- 04_build_gold_tables.sql
-- Gold = business-ready tables, rebuilt from Silver each run (late data safe).

-- COMMAND ----------

USE CATALOG ecommerce;


-- COMMAND ----------

CREATE OR REPLACE TEMP VIEW gold_order_facts AS
SELECT o.order_id, o.order_date, o.customer_id, o.order_status,
       o.shipping_country, o.shipping_city,
       SUM(oi.quantity * oi.unit_price) AS revenue
FROM ecommerce.ecommerce_silver.silver_orders o
JOIN ecommerce.ecommerce_silver.silver_order_items oi ON o.order_id = oi.order_id
WHERE o.order_status <> 'cancelled'
GROUP BY o.order_id, o.order_date, o.customer_id, o.order_status,
         o.shipping_country, o.shipping_city;

-- COMMAND ----------

CREATE OR REPLACE TABLE ecommerce.ecommerce_gold.gold_daily_sales AS
WITH daily_orders AS (
  SELECT order_date,
         COUNT(DISTINCT order_id)    AS total_orders,
         COUNT(DISTINCT customer_id) AS total_customers,
         ROUND(SUM(revenue), 2)      AS total_revenue
  FROM gold_order_facts GROUP BY order_date
),
daily_refunds AS (
  SELECT refund_date AS order_date, ROUND(SUM(refund_amount), 2) AS total_refunds
  FROM ecommerce.ecommerce_silver.silver_refunds GROUP BY refund_date
)
SELECT COALESCE(d.order_date, r.order_date)                         AS order_date,
       COALESCE(d.total_orders, 0)                                 AS total_orders,
       COALESCE(d.total_revenue, 0)                                AS total_revenue,
       COALESCE(d.total_customers, 0)                              AS total_customers,
       ROUND(COALESCE(d.total_revenue,0) / NULLIF(d.total_orders,0), 2) AS average_order_value,
       COALESCE(r.total_refunds, 0)                                AS total_refunds,
       ROUND(COALESCE(d.total_revenue,0) - COALESCE(r.total_refunds,0), 2) AS net_revenue
FROM daily_orders d FULL OUTER JOIN daily_refunds r ON d.order_date = r.order_date
ORDER BY order_date;

-- COMMAND ----------

CREATE OR REPLACE TABLE ecommerce.ecommerce_gold.gold_monthly_sales AS
WITH monthly_orders AS (
  SELECT DATE_FORMAT(order_date, 'yyyy-MM') AS sales_month,
         COUNT(DISTINCT order_id)    AS total_orders,
         COUNT(DISTINCT customer_id) AS total_customers,
         ROUND(SUM(revenue), 2)      AS total_revenue
  FROM gold_order_facts GROUP BY DATE_FORMAT(order_date, 'yyyy-MM')
),
monthly_refunds AS (
  SELECT DATE_FORMAT(refund_date, 'yyyy-MM') AS sales_month, SUM(refund_amount) AS total_refunds
  FROM ecommerce.ecommerce_silver.silver_refunds GROUP BY DATE_FORMAT(refund_date, 'yyyy-MM')
)
SELECT o.sales_month, o.total_orders, o.total_revenue, o.total_customers,
       ROUND(o.total_revenue / NULLIF(o.total_orders,0), 2)            AS average_order_value,
       ROUND(o.total_revenue - COALESCE(r.total_refunds,0), 2)         AS net_revenue
FROM monthly_orders o LEFT JOIN monthly_refunds r ON o.sales_month = r.sales_month
ORDER BY o.sales_month;

-- COMMAND ----------

CREATE OR REPLACE TABLE ecommerce.ecommerce_gold.gold_product_performance AS
WITH refunded_orders AS (SELECT DISTINCT order_id FROM ecommerce.ecommerce_silver.silver_refunds),
prod AS (
  SELECT oi.product_id, oi.order_id, oi.quantity, oi.unit_price,
         p.product_name, p.category, p.brand, p.cost,
         CASE WHEN r.order_id IS NOT NULL THEN 1 ELSE 0 END AS is_refunded
  FROM ecommerce.ecommerce_silver.silver_order_items oi
  JOIN ecommerce.ecommerce_silver.silver_products p ON oi.product_id = p.product_id
  LEFT JOIN refunded_orders r ON oi.order_id = r.order_id
)
SELECT product_id, product_name, category, brand,
       SUM(quantity)                                   AS total_quantity_sold,
       ROUND(SUM(quantity * unit_price), 2)            AS total_revenue,
       ROUND(SUM(quantity * (unit_price - cost)), 2)   AS total_profit,
       COUNT(DISTINCT CASE WHEN is_refunded = 1 THEN order_id END) AS refund_count,
       ROUND(COUNT(DISTINCT CASE WHEN is_refunded = 1 THEN order_id END)
             / NULLIF(COUNT(DISTINCT order_id), 0), 4) AS refund_rate
FROM prod
GROUP BY product_id, product_name, category, brand;

-- COMMAND ----------

CREATE OR REPLACE TABLE ecommerce.ecommerce_gold.gold_customer_lifetime_value AS
WITH cust_orders AS (
  SELECT customer_id,
         COUNT(*)            AS total_orders,
         ROUND(SUM(revenue), 2) AS total_spent,
         MIN(order_date)     AS first_order_date,
         MAX(order_date)     AS last_order_date
  FROM gold_order_facts GROUP BY customer_id
)
SELECT c.customer_id,
       CONCAT(c.first_name, ' ', c.last_name) AS customer_name,
       c.country, c.city, c.customer_segment,
       COALESCE(co.total_orders, 0)           AS total_orders,
       ROUND(COALESCE(co.total_spent, 0), 2)  AS total_spent,
       ROUND(COALESCE(co.total_spent,0) / NULLIF(co.total_orders,0), 2) AS average_order_value,
       co.first_order_date, co.last_order_date
FROM ecommerce.ecommerce_silver.silver_customers c
LEFT JOIN cust_orders co ON c.customer_id = co.customer_id
WHERE c.is_current = true;

-- COMMAND ----------

CREATE OR REPLACE TABLE ecommerce.ecommerce_gold.gold_refund_analysis AS
SELECT refund_reason,
       COUNT(*)                                                          AS total_refunds,
       ROUND(SUM(refund_amount), 2)                                      AS total_refund_amount,
       ROUND(COUNT(*) / (SELECT COUNT(*) FROM ecommerce.ecommerce_silver.silver_refunds), 4) AS refund_rate
FROM ecommerce.ecommerce_silver.silver_refunds
GROUP BY refund_reason
ORDER BY total_refunds DESC;

-- COMMAND ----------

CREATE OR REPLACE TABLE ecommerce.ecommerce_gold.gold_payment_method_performance AS
SELECT payment_method,
       COUNT(*)                                                       AS total_payments,
       SUM(CASE WHEN payment_status = 'success' THEN 1 ELSE 0 END)    AS successful_payments,
       SUM(CASE WHEN payment_status = 'failed'  THEN 1 ELSE 0 END)    AS failed_payments,
       ROUND(SUM(CASE WHEN payment_status = 'failed' THEN 1 ELSE 0 END) / COUNT(*), 4) AS failure_rate,
       ROUND(SUM(payment_amount), 2)                                  AS total_payment_amount
FROM ecommerce.ecommerce_silver.silver_payments
GROUP BY payment_method
ORDER BY failure_rate DESC;

-- COMMAND ----------

CREATE OR REPLACE TABLE ecommerce.ecommerce_gold.gold_marketing_funnel AS
SELECT CAST(event_timestamp AS DATE) AS event_date,
       SUM(CASE WHEN event_type='product_view' THEN 1 ELSE 0 END) AS product_views,
       SUM(CASE WHEN event_type='add_to_cart'  THEN 1 ELSE 0 END) AS add_to_cart_events,
       SUM(CASE WHEN event_type='checkout'     THEN 1 ELSE 0 END) AS checkout_events,
       SUM(CASE WHEN event_type='purchase'     THEN 1 ELSE 0 END) AS purchase_events,
       ROUND(SUM(CASE WHEN event_type='add_to_cart' THEN 1 ELSE 0 END)
             / NULLIF(SUM(CASE WHEN event_type='product_view' THEN 1 ELSE 0 END),0), 4) AS view_to_cart_rate,
       ROUND(SUM(CASE WHEN event_type='checkout' THEN 1 ELSE 0 END)
             / NULLIF(SUM(CASE WHEN event_type='add_to_cart' THEN 1 ELSE 0 END),0), 4) AS cart_to_checkout_rate,
       ROUND(SUM(CASE WHEN event_type='purchase' THEN 1 ELSE 0 END)
             / NULLIF(SUM(CASE WHEN event_type='checkout' THEN 1 ELSE 0 END),0), 4) AS checkout_to_purchase_rate
FROM ecommerce.ecommerce_silver.silver_web_events
GROUP BY CAST(event_timestamp AS DATE)
ORDER BY event_date;

-- COMMAND ----------

INSERT INTO ecommerce.ecommerce_audit.pipeline_run_log
SELECT uuid(), 'ALL', '04_build_gold_tables', 'gold', 'SUCCESS',
       (SELECT COUNT(*) FROM ecommerce.ecommerce_silver.silver_orders),
       (SELECT COUNT(*) FROM ecommerce.ecommerce_gold.gold_daily_sales)
       + (SELECT COUNT(*) FROM ecommerce.ecommerce_gold.gold_monthly_sales)
       + (SELECT COUNT(*) FROM ecommerce.ecommerce_gold.gold_product_performance)
       + (SELECT COUNT(*) FROM ecommerce.ecommerce_gold.gold_customer_lifetime_value)
       + (SELECT COUNT(*) FROM ecommerce.ecommerce_gold.gold_refund_analysis)
       + (SELECT COUNT(*) FROM ecommerce.ecommerce_gold.gold_payment_method_performance)
       + (SELECT COUNT(*) FROM ecommerce.ecommerce_gold.gold_marketing_funnel),
       current_timestamp(), current_timestamp(), CAST(NULL AS STRING);

-- COMMAND ----------

SELECT 'gold_daily_sales' AS gold_table, COUNT(*) AS n FROM ecommerce.ecommerce_gold.gold_daily_sales
UNION ALL SELECT 'gold_monthly_sales', COUNT(*) FROM ecommerce.ecommerce_gold.gold_monthly_sales
UNION ALL SELECT 'gold_product_performance', COUNT(*) FROM ecommerce.ecommerce_gold.gold_product_performance
UNION ALL SELECT 'gold_customer_lifetime_value', COUNT(*) FROM ecommerce.ecommerce_gold.gold_customer_lifetime_value
UNION ALL SELECT 'gold_refund_analysis', COUNT(*) FROM ecommerce.ecommerce_gold.gold_refund_analysis
UNION ALL SELECT 'gold_payment_method_performance', COUNT(*) FROM ecommerce.ecommerce_gold.gold_payment_method_performance
UNION ALL SELECT 'gold_marketing_funnel', COUNT(*) FROM ecommerce.ecommerce_gold.gold_marketing_funnel
ORDER BY gold_table;

-- COMMAND ----------

SELECT * FROM ecommerce.ecommerce_gold.gold_product_performance ORDER BY total_revenue DESC LIMIT 10;


-- COMMAND ----------

SELECT * FROM ecommerce.ecommerce_gold.gold_daily_sales ORDER BY order_date;

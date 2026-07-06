-- Databricks notebook source
-- Databricks notebook source
-- 06_dashboard_queries.sql
-- Query library for the Databricks SQL dashboard. Gold tables only.
-- Each cell = one dashboard visual. No tables created here.

-- COMMAND ----------

-- KPI TILES (single numbers) ------------------------------------------------
-- Total revenue, net revenue, total orders, AOV (all-time)
SELECT
  ROUND(SUM(total_revenue), 2)                       AS total_revenue,
  ROUND(SUM(net_revenue), 2)                          AS net_revenue,
  SUM(total_orders)                                   AS total_orders,
  ROUND(SUM(total_revenue) / NULLIF(SUM(total_orders),0), 2) AS average_order_value
FROM ecommerce.ecommerce_gold.gold_daily_sales;

-- COMMAND ----------

-- KPI: overall refund rate (refund amount / gross revenue)
SELECT ROUND(
  (SELECT SUM(total_refund_amount) FROM ecommerce.ecommerce_gold.gold_refund_analysis)
  / NULLIF((SELECT SUM(total_revenue) FROM ecommerce.ecommerce_gold.gold_daily_sales), 0)
, 4) AS refund_rate;

-- COMMAND ----------

-- KPI: overall payment failure rate
SELECT ROUND(SUM(failed_payments) / NULLIF(SUM(total_payments),0), 4) AS payment_failure_rate
FROM ecommerce.ecommerce_gold.gold_payment_method_performance;

-- COMMAND ----------

-- LINE: revenue over time (gross vs net) ------------------------------------
SELECT order_date, total_revenue, net_revenue
FROM ecommerce.ecommerce_gold.gold_daily_sales
ORDER BY order_date;

-- COMMAND ----------

-- BAR: top 10 products by revenue -------------------------------------------
SELECT product_name, category, total_revenue, total_profit, refund_rate
FROM ecommerce.ecommerce_gold.gold_product_performance
ORDER BY total_revenue DESC
LIMIT 10;

-- COMMAND ----------

-- BAR/MAP: revenue by country -----------------------------------------------
SELECT o.shipping_country AS country,
       ROUND(SUM(oi.quantity * oi.unit_price), 2) AS revenue,
       COUNT(DISTINCT o.order_id)                 AS orders
FROM ecommerce.ecommerce_silver.silver_orders o
JOIN ecommerce.ecommerce_silver.silver_order_items oi ON o.order_id = oi.order_id
WHERE o.order_status <> 'cancelled'
GROUP BY o.shipping_country
ORDER BY revenue DESC;

-- COMMAND ----------

-- BAR: revenue by customer segment ------------------------------------------
SELECT customer_segment,
       COUNT(*)                       AS customers,
       ROUND(SUM(total_spent), 2)     AS revenue,
       ROUND(AVG(total_spent), 2)     AS avg_spend_per_customer
FROM ecommerce.ecommerce_gold.gold_customer_lifetime_value
GROUP BY customer_segment
ORDER BY revenue DESC;

-- COMMAND ----------

-- PIE/BAR: payment method breakdown -----------------------------------------
SELECT payment_method, total_payments, successful_payments,
       failed_payments, failure_rate, total_payment_amount
FROM ecommerce.ecommerce_gold.gold_payment_method_performance
ORDER BY total_payment_amount DESC;

-- COMMAND ----------

-- BAR: refund reasons -------------------------------------------------------
SELECT refund_reason, total_refunds, total_refund_amount
FROM ecommerce.ecommerce_gold.gold_refund_analysis
ORDER BY total_refunds DESC;

-- COMMAND ----------

-- FUNNEL (Rates): view -> cart -> checkout -> purchase (all-time totals) ------------
SELECT
    ROUND(
        SUM(add_to_cart_events) / NULLIF(SUM(product_views), 0),
        4
    ) AS view_to_cart_rate,

    ROUND(
        SUM(checkout_events) / NULLIF(SUM(add_to_cart_events), 0),
        4
    ) AS cart_to_checkout_rate,

    ROUND(
        SUM(purchase_events) / NULLIF(SUM(checkout_events), 0),
        4
    ) AS checkout_to_purchase_rate

FROM ecommerce.ecommerce_gold.gold_marketing_funnel;

-- COMMAND ----------

-- TOP CUSTOMERS (table tile): top 10 by lifetime value ----------------------
SELECT customer_name, country, customer_segment, total_orders, total_spent
FROM ecommerce.ecommerce_gold.gold_customer_lifetime_value
ORDER BY total_spent DESC
LIMIT 10;

-- COMMAND ----------

-- FUNNEL: view -> cart -> checkout -> purchase (all-time totals) ------------
SELECT
    ROUND(
        SUM(add_to_cart_events) / NULLIF(SUM(product_views), 0),
        4
    ) AS view_to_cart_rate,

    ROUND(
        SUM(checkout_events) / NULLIF(SUM(add_to_cart_events), 0),
        4
    ) AS cart_to_checkout_rate,

    ROUND(
        SUM(purchase_events) / NULLIF(SUM(checkout_events), 0),
        4
    ) AS checkout_to_purchase_rate

FROM ecommerce.ecommerce_gold.gold_marketing_funnel;
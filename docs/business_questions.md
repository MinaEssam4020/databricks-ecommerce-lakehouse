# Business Questions

The lakehouse was designed to answer the following questions. Each maps to a Gold table and is visualised on the dashboard.

| # | Business question | Answered by | Latest finding |
|---|---|---|---|
| 1 | How much revenue do we make daily? | `gold_daily_sales` | $14.62M gross across the period |
| 2 | How much revenue do we make monthly? | `gold_monthly_sales` | Single active month in the sample window |
| 3 | What is net revenue after refunds? | `gold_daily_sales.net_revenue` | $14.08M net (~3.7% lost to refunds) |
| 4 | Which products perform best? | `gold_product_performance` | Top products ~$150–170K revenue each |
| 5 | Which products are most profitable? | `gold_product_performance.total_profit` | Profit tracked per product |
| 6 | Which customers are most valuable? | `gold_customer_lifetime_value` | Top customers by total spend / order count |
| 7 | Which customer segments drive revenue? | `gold_customer_lifetime_value` | Revenue spread across regular / vip / new |
| 8 | Which countries generate the most revenue? | revenue-by-country query | 6 countries (EG, SA, AE, DE, UK, US) |
| 9 | What is the refund rate? | `gold_refund_analysis` + daily sales | ~3.67% of revenue |
| 10 | Which refund reasons are most common? | `gold_refund_analysis` | "defective" largest by amount |
| 11 | Which payment methods fail most? | `gold_payment_method_performance` | Failure rate varies by method; overall 6.74% |
| 12 | How do users move through the funnel? | `gold_marketing_funnel` | 31.1K views → 13.1K cart → 5.2K checkout → 2.6K purchase |
| 13 | How do late-arriving orders affect analytics? | Gold rebuilt from Silver | Late batch_004 data lands on correct historical dates |
| 14 | How are changed customer records handled? | `silver_customers` (SCD2) | Full history preserved; one current row per customer |

## Funnel conversion (latest run)

- View → Cart: **42.08%**
- Cart → Checkout: **39.36%**
- Checkout → Purchase: **50.8%**

## Notes

- Revenue excludes cancelled orders; returned orders count as revenue and are offset by refunds in net revenue.
- Customer-level metrics use only the **current** SCD2 record per customer, so a customer who changed segment is counted once, under their latest segment.
- Date clustering in the daily series reflects the generator's fixed per-batch dates plus the intentionally back-dated late-arriving batch.

+++
kind = "METRIC_DEFINITION"
headline = "Net revenue"
tables = ["acme.sales.orders", "acme.sales.refunds", "acme.sales.customers"]
updated = 2026-11-30T00:00:00Z

[sql]
alias = "net_revenue"
expression = """
WITH period_orders AS (
  SELECT o.order_id, o.amount
  FROM acme.sales.orders o
  JOIN acme.sales.customers c ON c.customer_id = o.customer_id
  WHERE o.status = 'COMPLETED'
    AND o.order_ts >= :start AND o.order_ts < :end
    AND NOT (<test accounts filter from rules/test-accounts, on c>)
)
SELECT (
  (SELECT SUM(amount) FROM period_orders)
  - (SELECT COALESCE(SUM(r.amount), 0) FROM acme.sales.refunds r
     WHERE r.order_id IN (SELECT order_id FROM period_orders))
) / 100 AS net_revenue
"""
+++

Net revenue for a period is the sum of `orders.amount` over `COMPLETED` orders placed in the period by non-test customers, minus all refunds on those orders, divided by 100 (USD). Periods are half-open: `order_ts >= start AND order_ts < end`.

Use this definition for every revenue question. Gross bookings and refund rate are built from the same orders.

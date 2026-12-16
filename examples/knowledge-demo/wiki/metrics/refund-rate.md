+++
kind = "METRIC_DEFINITION"
headline = "Refund rate"
tables = ["acme.sales.orders", "acme.sales.refunds", "acme.sales.customers"]
updated = 2026-11-30T00:00:00Z
+++

Refunds on those orders divided by their amount, as a percentage.

"Those orders" are the `COMPLETED` orders from non-test customers placed in the period, as in [Net revenue](/metrics/net-revenue).

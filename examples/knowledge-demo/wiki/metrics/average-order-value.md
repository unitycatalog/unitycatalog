+++
kind = "METRIC_DEFINITION"
headline = "Average order value"
tables = ["acme.sales.orders", "acme.sales.customers"]
updated = 2026-11-30T00:00:00Z
+++

Net revenue divided by the number of `COMPLETED` orders from non-test customers in the same period.

Both halves use the same filters as net revenue, so a test account cannot raise the average.

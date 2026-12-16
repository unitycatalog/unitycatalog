+++
kind = "JOIN_HINT"
headline = "Refunds to orders"
tables = ["acme.sales.orders", "acme.sales.refunds"]
updated = 2026-11-30T00:00:00Z

[join]
left = "acme.sales.refunds"
right = "acme.sales.orders"
keys = [{ left = "order_id", right = "order_id" }]
cardinality = "MANY_TO_ONE"
+++

`refunds.order_id = orders.order_id`, `MANY_TO_ONE`. Aggregate refunds per order before joining, or a refund-heavy order is counted once for every refund row.

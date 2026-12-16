+++
kind = "JOIN_HINT"
headline = "Orders to customers"
tables = ["acme.sales.orders", "acme.sales.customers"]
updated = 2026-11-30T00:00:00Z

[join]
left = "acme.sales.orders"
right = "acme.sales.customers"
keys = [{ left = "customer_id", right = "customer_id" }]
cardinality = "MANY_TO_ONE"
+++

`orders.customer_id = customers.customer_id`, `MANY_TO_ONE`. Many orders belong to one customer, so join the customer table only when a question needs its columns.

+++
kind = "FILTER"
headline = "Completed orders only"
tables = ["acme.sales.orders"]
updated = 2026-11-30T00:00:00Z

[sql]
expression = "status = 'COMPLETED'"
+++

Cancelled and pending orders never count toward revenue. Apply this filter before any sum over `orders.amount`.

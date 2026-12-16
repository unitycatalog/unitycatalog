+++
kind = "METRIC_DEFINITION"
headline = "Gross bookings"
tables = ["acme.sales.orders", "acme.sales.customers"]
updated = 2026-11-30T00:00:00Z
+++

The same sum before refunds, divided by 100.

Gross bookings count every `COMPLETED` order from a non-test customer, so they are always at least net revenue for the same period.

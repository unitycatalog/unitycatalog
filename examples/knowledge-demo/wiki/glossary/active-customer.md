+++
kind = "BUSINESS_TERM"
headline = "Active customer"
tables = ["acme.sales.customers", "acme.sales.orders"]
updated = 2026-11-30T00:00:00Z
+++

A non-test customer with at least one `COMPLETED` order in the 90 days ending on the reporting date: `order_ts >= <date> - 89 days AND order_ts < <date> + 1 day`.

A customer whose last order is older than that window is not active, even if the account is still open.

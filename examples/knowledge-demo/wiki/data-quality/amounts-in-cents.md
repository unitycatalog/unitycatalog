+++
kind = "DATA_QUALITY"
headline = "Amounts in cents"
tables = ["acme.sales.orders", "acme.sales.refunds"]
updated = 2026-11-30T00:00:00Z
+++

Every amount column holds integer cents. Divide the sum by 100 to report dollars, and never add an amount to a value that is already in dollars.

+++
kind = "FILTER"
headline = "Test accounts"
tables = ["acme.sales.customers"]
updated = 2026-11-30T00:00:00Z

[sql]
expression = "is_test OR email LIKE '%@acme-test.internal'"
+++

Exclude these. Internal test accounts carry the `is_test` flag, and the email domain catches accounts that were created before the flag existed.

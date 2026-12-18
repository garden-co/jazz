---
"jazz-tools": patch
---

Rust callers can use `Query::referenced_tables(&schema)` to validate a query and get its distinct source tables, including intermediate references in include paths. History reads report their underlying table.

---
"jazz-tools": patch
---

Preparing a query, and the identity checks on writes, no longer rehash the whole schema to get its version id; they use the one kept when the schema was built.

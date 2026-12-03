---
"jazz-tools": patch
---

Open local-first clients faster for apps with long migration histories: each schema version is hashed once instead of once per version the migration walk scans past. Opening a fresh store under a synthetic 80-table schema with 60 migrations drops from 9.3 s to 5.4 s natively.

---
"jazz-tools": patch
---

Hash each schema version once when a store is opened along the app's migrations, instead of once per version the migration walk scans past. This is one part of the slow local-first open for apps with long migration histories. A local phase measured natively (`Db::open` of a fresh in-memory store, synthetic app with 80 tables and 60 migrations) drops from 9.3 s to 5.4 s.

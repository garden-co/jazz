---
"jazz-tools": patch
---

Open local-first clients much faster for apps with long migration histories: a store that starts empty, like a browser page's in-memory store, now creates each table once with every column its migrations added, instead of altering it once per migration, and no longer re-reads every earlier version's schema for each version it admits. Opening a fresh store under a synthetic 80-table schema with 60 migrations drops from 5.4 s to under 1 s natively.

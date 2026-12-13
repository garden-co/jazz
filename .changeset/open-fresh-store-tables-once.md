---
"jazz-tools": patch
---

Open a fresh store much faster under an app with a long migration history, as a local-first page does on every load. A store that starts empty, like a browser page's in-memory store, now creates each table once with every column its migrations added, instead of altering it once per migration. Admitting a version no longer re-reads every earlier version's schema, and compiling a schema hashes it once instead of once per policy. On a synthetic app with 80 tables and 60 migrations, opening the WASM runtime's in-memory store from Node drops from 15.5 s (2.0.0-beta.7) to 2.2 s, and the page's long task in headless Chromium from 13.1 s to 1.9 s, on a slow 2-core machine.

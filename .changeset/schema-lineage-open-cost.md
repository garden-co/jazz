---
"jazz-tools": patch
---

Opening a client is faster for apps with a long migration history. A browser page opens its main-thread store from scratch on every load and admits every schema version the app ships along its migrations; that work no longer copies every earlier version's names at each version, no longer names versions it never serves, and compiles each shipped schema once instead of three times. For an app with 80 tables and 60 migrations, the open (including reading the app's migrations) drops from about 770 ms to about 410 ms natively.

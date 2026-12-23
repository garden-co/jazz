---
"jazz-tools": patch
---

Reads on read workers no longer slow down with the number of tables. A worker added up its schema's memory for `/health` after every read, which took SQLite a walk over the whole schema (over 10 ms per read with 151 tables); it now does so when it opens and at most once a minute after that.

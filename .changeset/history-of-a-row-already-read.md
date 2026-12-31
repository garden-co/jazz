---
"jazz-tools": patch
---

The history of a row now lists the version a device already holds. Before, a remote history read in a native client could come back empty, without an error, if that version was the whole answer: the row had only one version, or the read asked for the newest with `limit(1)` or `one`. It happened while the device didn't know yet which transaction wrote the version. A live history with such an answer stayed empty until the row changed, also in TypeScript.

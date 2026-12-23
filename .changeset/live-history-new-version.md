---
"jazz-tools": patch
---

Keep a live query on a table's history running when a new version arrives. It could fail with "Reading history at a snapshot is not supported", depending on timing, and a local history read could fail the same way for a moment.

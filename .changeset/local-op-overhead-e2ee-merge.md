---
"jazz-tools": patch
---

Local writes and reads are cheaper again. Since 2.0.0-beta.5, each local write moved its large internal state through every layer of the commit, and each read of a store that hadn't received a namespace yet ran an extra SQLite query. Writes now keep that state in one place, and the store remembers that it has no namespace yet. In instruction counts, a local update under a row policy costs about 19% less, and a two-query task detail read about 5% less. Nothing else changes.

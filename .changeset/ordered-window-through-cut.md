---
"jazz-tools": patch
---

An ordered, limited query (`orderBy(...).limit(n)`) that reads through a cut — a snapshot read, or a client's settled read while it holds newer rows from other writers — now returns its rows in the order of an index that matches its ordering. Before, Jazz read every row matching the filter, checked the read policy on each and sorted them all before applying the limit, even when such an index existed. Now SQLite merges the index-ordered current rows with the few rows changed since the cut, and stops once the limit is reached, so rows past the window are never policy-checked. Results are unchanged.

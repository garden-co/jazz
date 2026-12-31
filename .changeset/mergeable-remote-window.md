---
"jazz-tools": patch
---

Limited remote reads in mergeable transactions now fetch replacement rows when staged writes move rows off a page. This covers plain reads of one stored table without branch copies, including pages with an offset.

Pages can still come back short for complex queries, history, views, branched tables, policies affected by staged writes, reads scoped to another user and pages too large to widen.

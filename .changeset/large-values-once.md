---
"jazz-tools": patch
---

Fix local-first clients downloading large values about three times over. Each part of a large value is normally sent once, also when several places read it at the same time.

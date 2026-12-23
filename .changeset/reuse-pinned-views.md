---
"jazz-tools": patch
---

Servers reuse the view a pinned session reads and writes through instead of rebuilding it (a whole schema clone) on every thin request, cutting fixed CPU per query and write.

---
"jazz-tools": patch
---

A tick after writes that hold no large values no longer opens a large-value reclaim transaction: one probe statement says whether there is anything to reclaim.

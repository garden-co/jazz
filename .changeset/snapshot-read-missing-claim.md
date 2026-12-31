---
"jazz-tools": patch
---

A read in a serializable transaction no longer fails with "column index out of range" when it depends on a claim that the user's session doesn't have.

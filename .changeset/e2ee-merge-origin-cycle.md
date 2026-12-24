---
"jazz-tools": patch
---

Encryption: reading an encrypted text column whose merge metadata refers back to itself now leaves the row `merge-pending` instead of using memory without end.

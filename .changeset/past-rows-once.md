---
"jazz-tools": patch
---

Make reads as of a past time, and a user's own reads in serializable transactions, faster when an access rule looks into another table and many rows of that table changed since then.

---
"jazz-tools": patch
---

Thin writes now use the authenticated claims of the connection that issued them. When two connections for the same user have different claims, opening the second could previously change which writes the first was allowed to make.

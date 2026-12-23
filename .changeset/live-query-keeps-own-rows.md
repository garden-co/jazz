---
"jazz-tools": patch
"jazz-napi": patch
---

A live query now keeps all of a session's own rows when another session of the same account is open with different claims. Before, rows the session had just written could be missing from its live query, and from later reads of the same query.

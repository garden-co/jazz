---
"jazz-tools": patch
"jazz-napi": patch
---

One-shot reads from a session with claims open fresh again, at the present and at a transaction's snapshot: the server sends every row the read returns instead of only what changed since the client last settled. With two sessions of one account open under different claims and a live query open, a one-shot `remote` read of the same query could leave out rows the session itself had written. A client that already stored such a position needs no reset: the server no longer uses it for these reads. Subscriptions still resume.

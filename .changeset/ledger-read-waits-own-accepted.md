---
"jazz-tools": patch
---

A ledger read waits up to 5 seconds for its transaction's own accepted writes to settle when a cross-shard hold stands below them, instead of failing with `NotObserved` at once.

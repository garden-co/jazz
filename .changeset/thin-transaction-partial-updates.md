---
"jazz-tools": patch
---

Fix `applyDiffs` and `editedFrom` inside thin-client transactions: they failed at commit with "large-value cell is not observed" (since at least beta.5). Document how concurrent writes behave on the thin client: text merges with `editedFrom`, and whole-value text and counter writes are last-writer-wins.

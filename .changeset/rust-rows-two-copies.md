---
"jazz-tools": patch
---

**Rust: a live list no longer keeps a stale copy of a row that is on two branches.** In a list of every branch, `Rows` could keep the old version of such a row after a change, if the list held nothing but that row's two copies.

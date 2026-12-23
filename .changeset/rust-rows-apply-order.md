---
"jazz-tools": patch
---

Rust: `Rows::apply` keeps a subscribed query's order when one delta moves, changes or adds several rows. Before, it applied each change on its own, which could leave the right rows in the wrong order until the subscription was opened again. The docs of `Delta` now say how to apply one yourself: take out every removed and updated row, then insert the updated and added ones together by ascending index.

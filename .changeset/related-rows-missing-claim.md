---
"jazz-tools": patch
---

Reading rows together with their related rows no longer fails with "column index out of range" (on Durable Objects: "incorrect SQL parameter count") when the related table's read permission ends by comparing a claim that the user's session doesn't have, such as `open = true or session.claims.editor = true`. The same is fixed for joins. The comparison is false, as in every other read.

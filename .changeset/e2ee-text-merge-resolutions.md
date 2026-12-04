---
"jazz-tools": patch
---

Behind the `e2ee-text-merge` gate, the authority accepts a resolution row of `__e2ee_merge_resolutions` only from a session that may update the target row, and refuses the rest in order (`authorization-denied`, `no-such-pending`, `already-resolved`, `stale-inputs`, `malformed`). Only Core inserts mark and copy rows, and merge rows are placed with their target row for sharding.

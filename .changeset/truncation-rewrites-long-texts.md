---
"jazz-tools": patch
---

`jazz.truncateHistory()` now also rewrites long texts and other large values, so the core drops content that the kept version no longer shows. Before, a long value kept its earlier edits, including text they had replaced. Edits made offline still apply after a truncation if the version they were built on is kept.

- **Rows you truncated earlier:** call `truncateHistory()` on them again to rewrite their long values too.
- **Pasting back removed text:** an offline edit that puts back a long passage from a removed version can be refused with `base_truncated`. The user's earlier edits stay.
- **Large tables:** the call works in short steps, so other writes continue. If rows with the same long text keep changing, it throws with status `503` and removes nothing. Retry later.
- **Going back to an older version:** the older core still reads the data, but refuses some offline edits to long values truncated by this version.

---
"jazz-tools": patch
---

`jazz.truncateHistory()` now also stores a row's long texts and other large values fresh, and does its work in short steps, so other writes continue. Edits made offline still apply if the version they were built on is kept.

- **Reusing removed content:** an offline edit that reuses content of a removed version can be refused with `base_truncated`. The user's earlier edits stay.
- **Busy rows:** if rows with the same long text keep changing, the call throws with status `503` and removes nothing. Retry later.
- **Going back to an older version:** the older core still reads the data, but refuses some offline edits to long values truncated by this version.

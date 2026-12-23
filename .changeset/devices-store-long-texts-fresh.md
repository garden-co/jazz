---
"jazz-tools": patch
---

After `jazz.truncateHistory()`, devices, tabs and edge servers that sync a row now also store its long texts and other large values fresh, as the core does. They do it in the background, a little at a time. Edits made offline still apply if the version they were built on is kept. One that reuses content of a removed version can be refused with `base_truncated`, also through an edge server.

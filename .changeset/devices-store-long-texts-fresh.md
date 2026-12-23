---
"jazz-tools": patch
---

After `jazz.truncateHistory()`, devices, tabs and edge servers that sync a row now also store its long texts and other large values fresh, as the core does. They do it in the background, a little at a time. Edits made offline still apply as before.

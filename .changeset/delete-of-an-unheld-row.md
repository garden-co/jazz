---
"jazz-tools": patch
---

Deleting a row that was no longer on the device could stop the browser from syncing until it reconnected, and changes made in the meantime were lost if the page was closed or reloaded first. The delete now goes through, and so do later changes.

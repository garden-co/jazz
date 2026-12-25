---
"jazz-tools": patch
---

Deleting a row that was no longer on the device could stop the browser from syncing until it reconnected, and changes made in the meantime were lost if the page was closed or reloaded first. The delete now goes through, and so do later changes. Update your server too: that also helps people who haven't loaded your new version yet. If someone deletes a row they created but may not read, their app may no longer be able to restore it once the server has confirmed the delete. Someone who can read the row still can.

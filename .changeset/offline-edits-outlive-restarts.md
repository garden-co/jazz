---
"jazz-tools": patch
---

Fix offline edits of large text or bytes values that could be hidden or lost after the app restarted. If another change to the same row was confirmed or arrived before the edit had been sent, the device showed the value without the edit. If the user then changed the value again, the first edit was lost on the server too. If an earlier version has already hidden an edit on a device, it can stay hidden after the update. Let the app send its waiting changes before anyone edits that value again.

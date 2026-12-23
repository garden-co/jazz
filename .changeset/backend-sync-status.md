---
"jazz-tools": patch
---

A backend's `db.getSyncStatus()`, `db.onSyncStatusChange()` and `db.getPendingUploadRows()` report its connection and its unsent writes. They always said `connecting` with no pending uploads, so `synced` never became `true`. Every `Db` of one backend client shares its connection, so each reports the uploads of all of them.

---
"jazz-tools": patch
---

`db.encryption.onReport` has a new report, `row-unreadable-to-others`. It tells an app which rows this device wrote that no other device can read, because they were encrypted under a key the server refused. Its `repair` field says whether Jazz is waiting for the space's real key to encrypt the row again (`"waiting-for-key"`), or can't because the user may not update the row (`"refused"`).

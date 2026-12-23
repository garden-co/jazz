---
"jazz-tools": patch
---

Encrypted apps: updating an encrypted column no longer fails with "the row does not exist or the session may not read it" when the device first has to check the space's key, as after reopening the app or reconnecting. The update waits for the key, as inserts do. A failure that isn't about the row now keeps its own error.

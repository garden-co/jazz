---
"jazz-tools": patch
---

`startTestJazz` (`jazz-tools/testing`) no longer lets go of its ports during `redeploy()`. Another process could take one before the app listened on it again, and the test then hung until its timeout. Clients still see their connections drop, and can reconnect once the new version runs. When a port is already in use, `startTestJazz` now fails with that error instead of hanging.

---
"jazz-tools": patch
---

End-to-end encryption: a space whose members this client changed is now taken off the retry queue as soon as any delivery pass serves it (the app's `db.encryption.keys.deliver()`, a reconnect or the background pass), so no extra pass runs for it later. A delivery retry that failed offline now always waits 2 s, as documented, even after earlier failures online.

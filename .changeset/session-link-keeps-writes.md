---
"jazz-tools": patch
---

Native sessions (Swift, Go, Rust `JazzSession`, C `jazz_session_call`) kept in memory no longer lose a device account's last writes when it links to the app's sign-in. `linkDeviceAccount` closes the device's client and opens one for the linked user, and in memory nothing kept the writes that client hadn't uploaded yet. It now first waits up to 10 seconds for them to reach the server. If they haven't, the link is refused (nothing is linked, the device account stays signed in with its writes) and can be tried again once they have synced. Sessions with a persistent store were not affected.

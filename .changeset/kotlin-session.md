---
"jazz-tools": patch
---

Jazz for Kotlin has `JazzSession`, as TS's and Swift's: it follows who is signed in (a device account, your sign-in's bearer token, or no one) and hands out a `Jazz` client per user (`client()`, the same until `clientEpoch` changes; `clients`, a `Flow` of them). It has `snapshot()` and `snapshots`, `refresh()`, the device-account calls, `linkDeviceAccount()` (a guest who signs up goes on as that user at once, with a client whose writes carry their login), `signOut()`, `retry()` and `close()`. `JazzException` gains `Replaced` (a client kept past a change of user, for good) and `NoUser` (no one signed in); code with an exhaustive `when` over `JazzException` needs the two new cases.

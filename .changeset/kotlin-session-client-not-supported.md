---
"jazz-tools": patch
---

Jazz for Kotlin: `signOut()` and `link()` on a `JazzSession`'s client fail with `JazzException.NotSupported`, as in the other languages, instead of `JazzException.Refused`. The client and its session stay open, as before: use `JazzSession.signOut()` and `JazzSession.linkDeviceAccount()`.

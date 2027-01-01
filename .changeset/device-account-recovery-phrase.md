---
"jazz-tools": patch
---

**Rust, Swift, Kotlin, Go and C: a device account no longer hands out a recovery phrase that recovers nothing.** `recoveryCreate` returned 24 words on a device account although nothing was registered for them. It is now refused with the code `device-account`, and so are `recoveryRegister` and `recoveryRestore`, as in TypeScript. A device account's recovery is its account secret: a device that signs in with it still becomes active by itself.

If your app registered a separate phrase for a device account, that phrase no longer restores a device there. Use the account secret. `recoveryList` still shows the old recovery key, and `recoveryRetire` removes it. Accounts your own sign-in manages are unchanged.

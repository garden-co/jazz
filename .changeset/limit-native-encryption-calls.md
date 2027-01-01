---
"jazz-tools": patch
---

Fix C `encryptionCall` ignoring the limit and the cancel of its `call`, except for `waitUntilReady`. While the server was out of reach, a call could take about a minute to come back, and `recoveryRegister` didn't come back at all. Every encryption operation now ends at its limit or at a cancel, with the `interrupted` error other calls give. Calls without a limit don't change.

Only the wait ends. An operation that had started goes on in the background and can still take effect, though the error says `"queued": false`: check before you repeat it. The same holds in Rust for `Encryption::call` on a handle from `Jazz::controlled`.

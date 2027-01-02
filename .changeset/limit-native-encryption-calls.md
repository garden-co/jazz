---
"jazz-tools": patch
---

Fix C `encryptionCall` ignoring the limit and the cancel of its `call`, except for `waitUntilReady`. While the server was out of reach, a call could take about a minute to come back, and `recoveryRegister` didn't come back at all. A call now ends at its limit or at a cancel, with the `interrupted` error other calls give. Calls without a limit don't change.

An operation that is interrupted before it has its turn does nothing. After that only the wait ends: the operation goes on and can still take effect, though the error says `"queued": false`. The README says for each operation how to find out. `answer`, `challenge`, `completeRemovals` and `discardWaitingWrite` aren't cut short once they have started, because their results can't be had again, and `reports` is never cut short. The same holds in Rust for `Encryption::call`, and over UniFFI for `encryption_call`, on a handle from `controlled`.

---
"jazz-tools": patch
---

E2EE: a device account's key setup is faster, natively and in the browser. A start reads and verifies the account once where it used to repeat the same read, and in the browser `db.encryption.ready()` on a new device recovers with the account secret in the same pass that verifies the account.

The `accountSecret()` callback of a device account may now be called earlier in the browser: before the runtime has verified the account, including on starts whose verification then fails. Its result is used only once the account is verified, as before.

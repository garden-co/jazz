---
"jazz-tools": minor
---

Add `jazz.forAccount(accountId)` and `client.forAccount(accountId)` for trusted backends to act under an existing account's permissions, including device accounts. Writes record the `jazz:impersonation` identity. Upgrade the core and main backend before using this API from a remote client.

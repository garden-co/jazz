---
"jazz-tools": patch
---

End-to-end encryption: `db.encryption.devices.completeRemovals()` no longer loses the outcomes of the requests it tried when a failure of the account ends the call afterwards. It still rejects with that failure's `EncryptionError` (same `code` and `message`); the error now also carries `outcomes`, the requests tried before it with their outcomes in the order tried, so a refused request among them is still seen. When no request was tried first, `outcomes` is unset. In Rust, `E2eeClient::complete_removal_requests` returns the new `ClientError::RemovalsIncomplete { outcomes, source }` in that case; the error is unchanged when no request was tried. For now the outcomes are TypeScript-only: a Rust app's `Encryption::call("completeRemovals", …)`, and the Swift, Kotlin and Go bindings, still fail with the failure's own `Error::Encryption` code and message, without them.

---
"jazz-tools": patch
"jazz-napi": patch
"jazz-wasm": patch
---

Encrypted text merges in the bindings (still behind the `e2ee-text-merge` gate, off by default):

- Every binding crate takes the gate: `jazz-wasm`, `jazz-app-support` and `jazz-ffi` (Swift, Kotlin and Go) gain an `e2ee-text-merge` feature, as `jazz-napi` has.
- **Wire:** a link whose server `Hello` names no authority now keeps the features the carrier negotiated. NAPI and WASM `connectUpstream` take them, so an app with an encrypted text column no longer refuses that link for lacking `FEATURE_ENCRYPTED_TEXT_MERGE`.
- **Metrics:** `mergeResolutionMetrics` reports how saving merged values is going on a device: unsaved merges and the oldest one's age, and merges saved by trigger. It is in TS (`db.encryption.mergeResolutionMetrics()`), Swift, Kotlin, Go (`MergeResolutionMetrics`) and Rust (`Encryption::merge_resolution_metrics`).
- **TS types:** `EncryptionReport` names `merge-fallback`, `merge-mismatch` and `merge-resolution-refused`. A new `UnreadableCode` type lists `unreadableRows`' codes, `merge-pending` among them.
- **Fix:** in Rust and the FFI, a text edit (`edit_text`, `editedFrom`) of an encrypted text cell whose merge inputs aren't held yet now fails `merge-pending` instead of "no such row".

Without the gate nothing else changes.

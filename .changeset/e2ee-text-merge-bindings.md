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
- **Fix:** `migrations create` for a `schema.ts` project that adds an encrypted text column leaves Jazz's system tables (`__e2ee_merge_resolutions`) out of the migration, as the Rust writer does, and its witnesses' `s.bytes().merge(...)` (the column as stored) now loads.

Outside the gate:

- The `connectUpstream` fallback (a server `Hello` that names no authority) now takes every feature the carrier negotiated (compression, scope views, serializable branch reads, affix predicates, ...), where it took none.
- `migrations create` for a `schema.ts` app leaves Jazz's system tables out of every migration, as the Rust writer already did.
- A migration witness may give a `bytes` column a text strategy only for the stored column of an encrypted text column, which its version declares encrypted; `generate` used to accept it on any `bytes` column. In `schema.ts`, Rust refuses it on a plain `bytes` column, as before.
- New API: `mergeResolutionMetrics` in every language and the `UnreadableCode` type.

---
"jazz-tools": minor
"jazz-wasm": minor
"jazz-napi": minor
"jazz-rn": minor
---

A closed database now reports `error.code === "closed"` (was `storage`, or `GenericFailure` from napi). This covers a call made after `close()`/`shutdown()`, a write refused by a closing database ("database is closing or closed"), and a wait the close ended, such as a pending `wait({ tier: "global" })` ("database is closed"). The TypeScript runtime's own "runtime is closed" errors, a closed backend client and a closed `createJazz` handle carry the same code, so callers can tell "ended by close, write kept" apart from a real storage failure. Thin clients also see it: a request a closing server refuses now answers `"closed"` (was `"storage"`). On React Native, a call into a closed foreground runtime, or into the native runtime after its teardown, throws with `code: "closed"` too (it had no code). Messages are unchanged apart from the code name in a native error's prefix (`Closed: …`). Rust: `ErrorCode::Closed` (`"closed"`); the sync wire still carries it as `storage`, so peers that predate it are unaffected.

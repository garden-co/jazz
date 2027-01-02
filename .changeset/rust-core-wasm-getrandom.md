---
"jazz-tools": patch
---

Rust: an app that depends on `jazz-core` now builds for `wasm32-unknown-unknown` without adding its own `getrandom` 0.2 dependency with the `js` feature.

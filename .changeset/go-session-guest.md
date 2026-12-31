---
"jazz-tools": patch
---

**Go: an app can now keep a session from linking the guest.** `SessionOptions.LinkGuest` is now a `*bool`. Left unset, a new user who signs in on a device with a guest takes over the guest's account and data, as before and as in TypeScript, Rust, Swift and Kotlin. Setting it to false turns that off: the guest stays until the app calls `LinkDeviceAccount`. Before, `LinkGuest: false` had no effect, and the new user got the guest's account anyway.

**When you upgrade:** an app that sets `LinkGuest` no longer compiles. Remove `LinkGuest: true`, which is the default. Replace `LinkGuest: false` with a pointer: `off := false`, then `LinkGuest: &off`.

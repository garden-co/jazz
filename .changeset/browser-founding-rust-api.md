---
"jazz-tools": patch
---

Device accounts founded under the app id their backend states: Rust API changes.

**Breaking changes**

- **`jazz` (`jazz-core`) `tools::websocket_prelude_auth::AuthConfig`:** gains a public field, `local_first_founding: Option<String>`. Struct literals that name every field without `..Default::default()` need it.
- **`jazz-server` `portable::guest::admit_guest`:** takes the stated founding (`stated_founding: Option<&str>`) after the stated audience.
- **`jazz-server` `portable::admission::GuestVerifier`:** takes 4 arguments, the founding among them.

The other Rust changes are additions: `identity::verify_client_runtime_author_founded_until_at`, `binding_host::verify_self_signed_founded`, `Binding::admit_founded_device_account_session`, and a trailing optional `founding` on the napi and wasm self-signed opens, `acceptSubscriberWithSelfSignedProof` and `admitLocalFirstSession`.

---
"jazz-tools": patch
---

The Rust backend's Jazz endpoint (`jazz-app-support`, feature `unstable-endpoint`) admits browsers' device accounts, as `createJazz` does: an app's browser guests behind a Rust backend found their accounts under the app's id, work on apps that encrypt, and share encrypted spaces with the app's Node and native clients.

- `GET <base>/apps/<id>/accounts/founding` names the app id once the core reports `localFirstFounding` (`GET /apps/<id>/backend/features`). It answers `{}` for a core that founds under the endpoint only, and 503 while the core can't be asked. A yes is kept for good, a no for five minutes.
- A device key's proof `POST`ed as the founding route's plain-text body gets where that key's account was founded, so a browser restoring the key opens that account: `founded` is `"app"`, `"endpoint"` (this endpoint's own URLs only) or `null`. A `GET`, a `POST` without a valid proof, or a body declared or found longer than 4096 bytes gets only `{ appId }`. Every founding answer carries `Access-Control-Allow-Origin: *`, so a page on another origin can read it without a preflight.
- A device-account proof signed for the endpoint's URL is admitted. The endpoint vouches for it as `local_first_audience`, and for the browser's `auth.local_first_founding` once it checks that names this app and that the core supports it. While that support is unknown, the socket closes with 1013 for the client to retry.
- `backend-link` takes an endpoint URL as the `audience`, for browser accounts founded under their endpoint.
- New: `Endpoint::public_url`, the URL browsers reach the endpoint at (TS `publicUrl`). Without it, the request's `Host` (and a same-host `Origin`) names the endpoint. A caller reaching the backend directly can forge that `Host`, so production backends should set it.

- A browser's or device's thin-client transactions (`jazz-tools/thin`) commit through the Rust endpoint. The backend's client for the session now names the device's account, and states the vouched audience and founding to the core, as `createJazz` does.

**Breaking changes**

- **`jazz` (`jazz-core`) `tools::websocket_prelude_auth::AuthConfig`:** gains a public field, `local_first_audience: Option<String>`. Struct literals that name every field without `..Default::default()` need it. With `backend_secret` and `jwt_token`, the native transport states it, and `local_first_founding`, as the prelude's top-level `local_first_audience` and `local_first_founding`.
- **`AuthConfig` serialization:** `local_first_founding` and `local_first_audience` are no longer serialised when `None`, so the native prelude matches `websocket_prelude_v1.json` again.

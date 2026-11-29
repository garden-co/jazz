---
"jazz-tools": patch
---

The Rust backend's Jazz endpoint (`jazz-app-support`, feature `unstable-endpoint`) admits browsers' device accounts, as `createJazz` does: an app's browser guests behind a Rust backend found their accounts under the app's id, work on apps that encrypt, and share encrypted spaces with the app's Node and native clients.

- `GET <base>/apps/<id>/accounts/founding` names the app id once the core reports `localFirstFounding` (`GET /apps/<id>/backend/features`). It answers `{}` for a core that founds under the endpoint only, and 503 while the core can't be asked. A yes is kept for good, a no for five minutes.
- A device-account proof signed for the endpoint's URL is admitted. The endpoint vouches for it as `local_first_audience`, and for the browser's `auth.local_first_founding` once it checks that names this app and that the core supports it. While that support is unknown, the socket closes with 1013 for the client to retry.
- `backend-link` takes an endpoint URL as the `audience`, for browser accounts founded under their endpoint.
- New: `Endpoint::public_url`, the URL browsers reach the endpoint at (TS `publicUrl`). Without it, the request's `Host` (and a same-host `Origin`) names the endpoint. A caller reaching the backend directly can forge that `Host`, so production backends should set it.

No breaking changes.

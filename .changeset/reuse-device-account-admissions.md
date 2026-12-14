---
"jazz-tools": patch
---

`createJazz` can reuse the core's admission of a device account's key for plain requests (`forReqUser`, `withAttribution`, `accountFor`) for the session TTL, one hour by default. Each request still verifies its proof. Reuse is off by default with `guestKeyAfterLink: "revoke"`, for Ed25519 proofs under `"unpublished-only"` or `"refuse"`, and when the core cannot confirm its stage allows reuse. Set `deviceAccountReuseSeconds` to choose an explicit duration. Use 0 to ask the core on every request.

The core's `found-local-first` response includes `classicalKeys` as pinned in `device-account-admin-commands-v2`. Under `"refuse"` it also includes `unpublishedRemain` when the core can determine it with a bounded lookup. The backend asks again on each request by default when the core reports unpublished accounts or omits this summary. Backends that ignore the new fields continue to work, and older cores without stage metadata serve requests with reuse off by default.

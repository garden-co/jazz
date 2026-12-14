---
"jazz-tools": patch
---

`createJazz` reuses the core's admission of a device account's key for an hour (the `sessionTtlSeconds` default), so a device's plain requests (`forReqUser`, `withAttribution`, `accountFor`) no longer wake the core on every call. Each request's proof is still checked. Reuse is off by default with `guestKeyAfterLink: "revoke"`, and while the core's `deviceAccounts.classicalKeys` is `"refuse"` and some device account hasn't published a post-quantum key. Set `deviceAccountReuseSeconds` to override either way (0 asks the core every time).

The core's `found-local-first` answer now also names its `classicalKeys` stage (and, under `"refuse"`, `unpublishedRemain`), pinned as `device-account-admin-commands-v2`. A backend that ignores the fields is unaffected; with a core that doesn't send them, `createJazz` reads the stage from `device-account-keys` at most every 10 minutes.

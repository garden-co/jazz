---
"jazz-tools": patch
---

Browser device accounts work on apps that encrypt, and browsers share encrypted spaces with the app's Node and native clients. A browser now learns its app's id from its backend (`createJazz`, when its core supports it) and founds new device accounts under it, states that namespace beside its proof for the backend to vouch for, and uses it as its end-to-end encryption domain and private-store scope. Device accounts founded before keep their endpoint namespace and their account ids; browser storage stays on the endpoint scope. On its first run offline, an app that encrypts waits to reach its backend once before it founds its device account; a plain app founds under the endpoint and keeps it. When the server refuses an account's credential (other than an expired or missing one, which the session renews), `db.encryption.ready()` now fails at once with the server's reason instead of after its timeout.

Restoring a device key a browser doesn't keep (`restoreDeviceAccount(key)`) asks the backend where that key's account was founded and opens that account. A core downgraded to a release before this one refuses device accounts that browsers founded under the app id until it is upgraded again.
In a browser, restoring a key the device doesn't keep now needs the backend: offline it rejects with `device_account_restore_needs_backend`.

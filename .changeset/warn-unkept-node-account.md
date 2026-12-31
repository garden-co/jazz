---
"jazz-tools": patch
---

`createJazzClient` from `jazz-tools/backend` now warns when it creates a device account that nothing keeps: the app stores its data on disk but passes no `store` for the account. Each start then gets a new account, and what the earlier one left on disk, unsent writes included, can't be opened any more. To keep the account, pass an `AccountStore` as `store`, or keep its key yourself (`exportDeviceKey()`) and restore it at the next start (`restoreDeviceAccount(key)`), which doesn't warn. The client still opens as before.

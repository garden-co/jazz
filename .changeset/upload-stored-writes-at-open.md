---
"jazz-tools": patch
---

Writes that an earlier run or visit left unsent now upload before the app first reads or writes, and Jazz no longer says too early that they are synced:

- **Node:** opening a client for an account whose store is on disk opens that store at once, not at the first query. `pendingUploads` and `getPendingUploadRows()` count the writes it still holds, and `waitForSync()` and `shutdown({ waitForSync: true })` wait for them. If the store can't be opened, the client still opens and the user can still sign out: the console, `waitForSync()` and every read or write say which store it is and why, where `waitForSync()` used to resolve. An app with encrypted columns still fails to open, and the error names the store.
- **Browser, signing out with `clearOnSignOut`:** the writes the store holds, every tab's and earlier visits', get up to five seconds to upload before the wipe, also when the page hasn't used a table yet. (An app that once had encryption and dropped it is an exception: there, these writes are wiped, with a warning.) Signing out can take up to five seconds longer for that. Before, such writes were deleted without an upload or a warning. If the store can't be opened, it is still wiped, and the console says that unsent writes may have been lost.

`waitForSync()` in a browser still waits only for the current tab's own writes.

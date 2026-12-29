---
"jazz-tools": patch
---

**Go: an app that sets `DataDir` but not `Storage` now keeps its data on disk.** Before, it kept everything in memory, although the documentation of `Config.Storage` named disk as the default. Closing the app lost every write the server didn't have yet, and a session on a device account started with a new account each time.

- **Not changed:** `Storage: jazz.StorageMemory` keeps data in memory, also with a `DataDir`. So does an app that sets neither. Apps that set `jazz.StoragePersistent` work as before.
- **When you upgrade:** from the first start on, an app that sets only `DataDir` writes its data there and finds it again the next time it opens. Data that was only in memory before isn't recovered. Device keys already in the folder are kept. If the folder holds a store from an earlier run with `jazz.StoragePersistent`, the app opens it again, including writes that were never sent.
- **`AppID` is needed.** An app that sets `DataDir` but no `AppID` opened in memory before and is now refused (`jazz.ErrRefused`). Set an `AppID` and keep it the same, or set `Storage: jazz.StorageMemory`.
- **One open app per store:** opening a store that another app or process has open is refused (`jazz.ErrRefused`). `OpenSession` returns no error for this; the session's `Snapshot` has the status `error` and the kind `storeHeld`. If several processes share one `DataDir`, such as the workers of a backend, give each its own.
- **The folder must be writable.** To keep the old behavior, set `Storage: jazz.StorageMemory`.

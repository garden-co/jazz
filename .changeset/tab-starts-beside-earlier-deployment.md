---
"jazz-tools": patch
---

A tab opened after a deploy now starts while a tab of the previous deployment is still open. This is about deploys that change the address of Jazz's worker file: a new Jazz version, a changed assets folder, or a `deploymentId` in Next.js. Only one of the two workers can have the account's local store.

- By default (`localFirst: "background"`), the new tab runs on the thin client meanwhile, and moves to the local store once the other tab closes or reloads. The `Db`, its live queries and its writes carry on. Until then `snapshot.localFirst` is `false`, and `snapshot.localFirstUnavailable.error` is a `StoreHeldByAnotherTabError`. Operations on encrypted columns wait for the local store, for up to 30 seconds. The tab stores nothing on the device in the meantime: a change made then that hasn't reached the server is lost if the tab is closed first, even if the tab has moved to the local store since.
- With `localFirst: "now"`, the start fails with a `StoreHeldByAnotherTabError` after about 5 seconds. A session from `startJazzClient` or a provider then starts by itself once the other tab lets go. `createJazzClient` rejects, and you can call it again.

A tab with encrypted tables no longer gets stuck when the other tab closes within a second or two of it opening. Before, it could say it was ready while reads failed or got no answer and inserts weren't stored.

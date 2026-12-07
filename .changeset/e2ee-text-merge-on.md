---
"jazz-tools": minor
"jazz-napi": minor
"jazz-wasm": minor
---

Encrypted text columns: a `text`, `markdown` or `html` merge strategy now works on an encrypted `string` column. Concurrent edits merge on your users' devices as they would on a plain text column, and the server never sees the text. The `e2ee-text-merge` cargo feature is now a no-op: the feature is always on. Every build advertises `FEATURE_ENCRYPTED_TEXT_MERGE`, still negotiated per link. Roll an encrypted text column out in order:

1. Upgrade your servers and relays: a client of an app with an encrypted text column refuses to connect to one that doesn't support encrypted text.
2. Release your app's clients on this version.
3. Deploy the column once clients on an older Jazz are gone (mobile users may not update for a while). From then on, an older client can't open the app at all, since it can't read the schema. This can't be undone: the app keeps the `__e2ee_merge_resolutions` system table the column adds, even if you drop the column.

See the [Encrypted text](https://jazz.tools/docs/e2ee/text) docs. TS `EncryptionReport` also names `merge-resolution-unreadable`: a merge another device saved that doesn't decrypt here, which this device then computes itself.

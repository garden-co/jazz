---
"jazz-tools": minor
"jazz-napi": minor
"jazz-wasm": minor
---

Encrypted text columns: a `text`, `markdown` or `html` merge strategy now works on an encrypted `string` column. Concurrent edits merge on your users' devices as they would on a plain text column, and the server never sees the text. The `e2ee-text-merge` cargo feature is now a no-op: the feature is always on. Every build advertises `FEATURE_ENCRYPTED_TEXT_MERGE`, and an app with an encrypted text column still refuses a link to a peer that doesn't (an older client, relay or server), so upgrade servers and relays before you deploy such an app. Once an app deploys an encrypted text column, clients on an older Jazz can't open that app at all (they can't read its schema), so release the app's clients on this version first and deploy the column after. See the [Encrypted text](https://jazz.tools/docs/e2ee/text) docs. TS `EncryptionReport` also names `merge-resolution-unreadable`: a merge another device saved that doesn't decrypt here, which this device then computes itself.

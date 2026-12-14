---
"jazz-tools": minor
"jazz-napi": minor
"jazz-wasm": minor
---

Encrypted text merges are on. The `e2ee-text-merge` gate is gone: no flag or build feature is needed. The `e2ee-text-merge` cargo feature is kept as a no-op, so builds that name it still compile. This replaces the earlier notes that said encrypted text merges were behind the `e2ee-text-merge` gate, off by default.

What it does: a `text`, `markdown` or `html` merge strategy now works on an encrypted `string` column. Concurrent edits, offline ones included, merge on your users' devices as they would on a plain text column, and the server never sees the text. A device saves the merged value so others read it without merging again. A cell whose merge isn't known yet reads as `merge-pending`. `editedFrom` edits the merged value. Devices report `merge-fallback`, `merge-mismatch`, `merge-resolution-refused` and `merge-resolution-unreadable`, and `mergeResolutionMetrics` shows how saving merges is going. Every build advertises `FEATURE_ENCRYPTED_TEXT_MERGE`, still negotiated per link.

Roll an encrypted text column out in order:

1. Upgrade your servers and relays: a client of an app with an encrypted text column refuses to connect to one that doesn't support encrypted text.
2. Release your app's clients on this version.
3. Deploy the column once clients on an older Jazz are gone (mobile users may not update for a while). From then on, an older client can't open the app at all, since it can't read the schema. This can't be undone: the app keeps the `__e2ee_merge_resolutions` system table the column adds, even if you drop the column.

See the [Encrypted text](https://jazz.tools/docs/e2ee/text) docs.

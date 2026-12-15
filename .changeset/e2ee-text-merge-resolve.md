---
"jazz-tools": patch
---

Encrypted text merges: key holders now save merges as resolution rows, so readers stop deriving them. The writer saves its own merged write as soon as the write settles; a device holding the row in a live query saves a mark still unresolved after 2 s plus up to 2 s; a device writing the row saves the row's unresolved marks at once. One-shot reads never save, and each resolution is a commit of its own, never part of an app's transaction. A `merged` value is always freshly sealed under the newest key held, and a write whose stored value does not decrypt is saved as `unreadable`. Refusals are handled: `already-resolved` adopts the stored resolution, `stale-inputs` retries once, `authorization-denied` stops for that row, others are reported as `merge-resolution-refused`. `E2eeClient::merge_resolution_metrics` reports unresolved marks and their age, and resolutions by trigger, including how often the live-query fallback saved instead of the writer.

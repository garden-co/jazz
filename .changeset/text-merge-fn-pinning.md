---
"jazz-tools": patch
---

Text-merging columns merge with their pinned merge-function version (`mergeFn`, default 1, so existing apps don't change). A write needing a merge by a version the server doesn't implement is rejected with reason `unsupported_merge_function` instead of being merged by another version, and a deploy refuses a column pinned to an unknown version. `jazz.app.json` takes an optional `defaultMergeFn`, which text columns take when a deploy introduces them; existing columns keep theirs.

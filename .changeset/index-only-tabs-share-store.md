---
"jazz-tools": patch
---

A browser tab running a build of the app that differs only in single-column indexes now shares the local store with tabs of the other build. Before, it waited for them to close and eventually reported "another tab runs another build". Single-column indexes don't change the schema version, so such tabs sync as usual. The store keeps the indexes of the build that opened it until it reopens.

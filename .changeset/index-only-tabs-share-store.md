---
"jazz-tools": patch
---

Deploying a build of the app that only adds or removes indexes no longer reloads or blocks open tabs. A tab of the new build now shares the local store with tabs of the old one: the store admits the new build's schema beside its own and builds its indexes before the tab reads. This covers both single-column indexes (`.indexOnly`) and composite indexes (`.compositeIndex`), as long as the two builds' schemas differ in nothing else, including columns and policies. Before, a single-column index change left the new tab waiting for the old tabs to close, and a composite index change reloaded every open tab.

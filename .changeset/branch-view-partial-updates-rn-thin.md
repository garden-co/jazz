---
"jazz-tools": patch
---

`applyDiffs` and `editedFrom` now work in branch views on React Native and in the thin client too. The thin client uses them only with a server that negotiates the new `FEATURE_THIN_VIEW_PARTIAL_UPDATES` wire feature. Against an older server, such as one running beta.0, the edit throws an explicit error and everything else keeps working. Older thin clients are unaffected. On React Native the edit needs a native build of the same version; an older native build throws instead of writing to the root.

---
"jazz-tools": patch
---

Fix pages with encrypted text that briefly disappeared from a draft over a fixed version of main (a snapshot) when you edited another column. It happened when edits of that text in main had just been merged and the merged text was not saved yet, and main's page hadn't changed since. The page came back once your edit was saved. No text was lost or shown wrongly. This fix is in the app, so update the app.

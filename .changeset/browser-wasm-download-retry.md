---
"jazz-tools": patch
---

Download the browser WASM binary again once when the browser fails the download. Chromium can fail one of a page's and its worker's concurrent downloads of a binary larger than its in-memory HTTP cache allows (Incognito windows, automated browsers), which stopped Jazz from starting.

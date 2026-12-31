---
"jazz-tools": patch
---

One-shot `remote` reads in React Native, or in a browser tab behind its worker, no longer miss rows the server just sent. If the server's messages for one answer arrived separately, the read could leave out the newest rows, or come back empty on a new store. One-shot `local-first` reads that wait for the server had the same problem and are fixed too.

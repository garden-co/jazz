---
"jazz-tools": patch
---

Report byte progress for large-value uploads and downloads (`write.progress()`, `write.onProgress()`, `db.onDownloadProgress()`, `db.transfers`), in the browser, Node and React Native, and in the Swift, Kotlin and Go clients (whose streaming writes now return a handle that follows the upload), and resume interrupted uploads from the chunks the server already holds. Large values are now pushed in batches instead of being read into memory whole. Servers and clients negotiate end-to-end chunk acknowledgements and resume through new Hello feature bits, so older peers keep working.

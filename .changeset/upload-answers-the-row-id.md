---
"jazz-tools": patch
---

**Native clients (`jazz-ffi`): finishing a streamed upload no longer has to read the row back.** `uploadFinish` reads the whole row back, the uploaded value included, which takes several times the file's size in memory. With `"answer": "id"` it answers `{"id"}` and doesn't read the row back. In UniFFI, `Upload.finish_id()` does the same beside `finish()`. The write, its durability tier and its refusals don't change, and without `"answer"` you get the row as before. A live query that selects the file can still load it, and a value of up to 64 KiB is still loaded as it is written.

`uploadBegin` now also answers the row's `"id"`, for a new row too, and UniFFI has `Upload.row_id()`. An older library answers no `"id"` there and ignores `"answer"`, so check for the `"id"` before you rely on it.

The upload functions of the Go, Swift and Kotlin packages still return what they did, and still load the file as they finish.

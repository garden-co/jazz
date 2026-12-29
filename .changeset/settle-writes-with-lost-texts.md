---
"jazz-tools": patch
---

For clients that open their own store on the device (Node, Swift, Kotlin, Go and Rust; nothing changes in browsers and React Native): when the device no longer holds the long text of a waiting write, for example after a disk error, the client now asks the server whether it already has that write. If the server has it, the write settles and the client goes on uploading. Before, that write and everything after it stayed on the device. If the person also lost access to that row, lists leave it out instead of failing.

If the server doesn't show whether it has the write, the whole device still stops uploading, and the app now gets a mutation error with the code `outcome_unknown` that names the rows, each time it starts. Waiting for that write, for any later write or with `db.waitForSync()` ends with the same code instead of never ending. The later writes are saved on the device, so don't make them again. To upload again, copy the unsent rows, delete the local store and save them once more. Deleting the store removes every unsent edit, so copy them first. The docs on mutation errors list the steps.

---
"jazz-tools": patch
---

A disk error no longer stops a device from uploading. If the disk failed to save the server's answer to a write with a long text, and the text was then edited, the device deleted the old text while the write still needed it. After a restart it could no longer send that write, or anything written after it. Now it keeps the text until the answer is saved.

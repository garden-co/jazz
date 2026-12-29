---
"jazz-tools": patch
---

When reading the disk fails while a client uploads, the waiting writes are now sent on a later try, in their order. Before, they stayed on the device until the store was opened again. If one long text can't be read at all, what was written before it is still sent, lists still load, and the error is reported once.

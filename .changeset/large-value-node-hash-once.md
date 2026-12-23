---
"jazz-tools": patch
---

Reads of large text, JSON and bytes values hash each chunk node once, instead of every time they load it: a server replaying a value's edit tail loaded the same nodes for every edit, and every whole-value read hashed every node again. Large-value reads such as a 4 MB file download or scrubbing a 64 MB track get several times faster.

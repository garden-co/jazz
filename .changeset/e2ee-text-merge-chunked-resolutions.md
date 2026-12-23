---
"jazz-tools": patch
---

Encrypted text merges: a saved merge of a note larger than about 64 KB is now read whole. Before, it read as empty, so a device that had not worked out that merge itself treated it as unreadable, and its editor's next write could drop other writers' text for everyone. A saved merge that does not decrypt is never treated as unreadable any more: the device works the merge out from its inputs, fetching them if it lacks them (the row is `merge-pending` meanwhile), and reports `merge-resolution-unreadable`.

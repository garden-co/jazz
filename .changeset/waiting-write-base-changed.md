---
"jazz-tools": patch
---

An `update` or `upsert` that had to wait, and whose text, counter or other merging column changed meanwhile, now fails with a `WriteBaseChangedError` (`code: "write_base_changed"`), and nothing of it is stored. A write waits, for example, behind an earlier one that still loads its row, or for the key of an encrypted space. Read the row and write again, or, outside a transaction, pass `editedFrom`, which merges the edit. Without a `wait()`, `db.onMutationError` gets the event, with the row and what was to be written in `event.write`. For an encrypted table that is decrypted content, so don't log it.

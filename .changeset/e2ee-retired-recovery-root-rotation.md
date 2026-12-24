---
"jazz-tools": patch
---

End-to-end encryption: retiring a recovery key now changes the keys of the account's spaces too, as removing a device does. Each space whose current key was shared with the account before the retirement gets a new one before the next write by someone who may update its space row, or at once with `db.encryption.keys.rotate(space)`. Before, only the account's own key changed. Recovery keys retired on an earlier release count as well, so after an update such a space changes its key once. Clients on earlier releases don't make this change.

In Rust, `SupersededEnvelope::removed_device_id` is now `target_id`: the removed device or the retired recovery root.

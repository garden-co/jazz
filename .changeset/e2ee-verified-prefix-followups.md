---
"jazz-tools": patch
---

Encryption: a write that falls back to the current key at its deadline now stops, with nothing written, when the device's private store doesn't answer its read in time, instead of going ahead. A device record of a newer release's format now counts as this device's only while the private store has not been wiped and set up again since this tab opened it. A key fetch that replays a space's key history in full and finds a version the device already checked missing, though the server accepted it before the read, now fails with `stale-state` and keeps the device's keys. Failing to save the record of how far a device checked a space's key history no longer fails the key fetch.

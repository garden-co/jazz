---
"jazz-tools": patch
---

Encryption: a device record of a newer release's format now counts as this device's only while the private store has not been wiped and set up again since this tab opened it. A key fetch that replays a space's key history in full and finds a version the device already checked missing, though the server accepted it before the read, now fails with `stale-state` and keeps the device's keys. That check applies when the server's authority answered the read of the versions. A key history that differs from the checked one is still always refused; it is reported as `chain-fork` when the authority answered every read behind it, and otherwise fails with `stale-state` until a later fetch reads it again. Failing to save the record of how far a device checked a space's key history no longer fails the key fetch.

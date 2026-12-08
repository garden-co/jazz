---
"jazz-tools": patch
---

Encryption: a device now remembers how far it has checked each space's key history, in a signed record of its own in the private store, and when it fetches the space's keys again it reads and checks only what was added since, so fetching keys stays fast as a space's key changes many times. A fetch that brings no new key no longer rewrites the space's held-key document; the device instead reads its small device record to notice another tab's sign-out wipe, as it does before letting a write use a key it already holds. If the server shows a device a key history that doesn't start with the one it checked, the device reports the new `chain-fork` report (space, depth, the version it checked and the one shown), keeps its keys and refuses that space's key fetch with the `chain-fork` error code; its other spaces are unaffected, and only wiping the device's encryption data accepts another history. Older releases sharing the same private store ignore the new record.

---
"jazz-tools": patch
---

Encryption: a device now remembers how far it has checked each space's key history, in a signed record of its own in the private store, and later reads and checks only what was added since. Fetching a space's keys again, rotating them and delivering them no longer re-reads and re-checks the whole history, so they stay fast as a space's key changes many times. If the server shows a device a key history that doesn't start with the one it checked, the device reports the new `chain-fork` report (space, depth, the version it checked and the one shown), keeps its keys and refuses the server's version; only wiping the device's encryption data accepts another history. Older releases sharing the same private store ignore the new record.

For direct users of the `jazz-e2ee` crate: `SpaceChain`'s `root`, `versions` and `application` are no longer public fields; read them with `SpaceChain::root()`, `SpaceChain::versions()` and `SpaceChain::application()`. A chain's verified rows and domain can no longer be changed after it is replayed.

A refused fork fails that space's key fetch with the `chain-fork` error code; the device's account stays verified, so its other spaces are unaffected.

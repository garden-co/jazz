---
"jazz-tools": patch
---

A returning device's background key pass now reads its spaces in batches of up to 16 per transaction, and each account those spaces name once per batch instead of once per space. Each delivery's transaction still reads its recipients' account rows at its cut. On a reopen this cuts the account rows the server sends by up to 16 times; with post-quantum account keys that is about 10 KB less per space. A space that fails in a batch holds back no other space: the batch writes nothing and each of its spaces runs its own pass. A space whose pass stalls fails alone at its 15 s bound and runs alone after that; the other spaces of its batch are served. Offline, every space fails with the offline reason, as before.

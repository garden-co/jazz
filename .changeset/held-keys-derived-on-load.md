---
"jazz-tools": patch
---

Opening an encrypted space that has rotated many times is faster. A device used to store every key of a space in its private store, one sealed record per rotation. It now stores only the keys it can't work out again from a newer key, and recovers the earlier keys from the space's history when it opens the store. For a space rotated 1,000 times, a new member's first load drops from about 350 ms to 130 ms natively, and reopening from 150–230 ms to 70–100 ms. The stored format is unchanged. A client on an earlier release that opens the same store holds only the stored keys until it is online again.

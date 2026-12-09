---
"jazz-tools": patch
---

The server no longer reads the whole value of every earlier write in a commit that writes the same plaintext text column several times: those values are only needed for encrypted columns' merge records.

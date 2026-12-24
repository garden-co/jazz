---
"jazz-tools": patch
---

Encryption: the browser's built-in key store asks for every save to be flushed to disk (`durability: "strict"`), so a power cut is less likely to undo a saved key.

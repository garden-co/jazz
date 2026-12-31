---
"jazz-rn": patch
---

React Native and Expo apps with a long schema history open again. An app sends its native build every schema version it has shipped, and no session opened once that passed 1 MiB. The limit is now 16 MiB, and a schema over it fails with an error that says so, whose `code` is `schema_too_large` (it was `invalid_argument`).

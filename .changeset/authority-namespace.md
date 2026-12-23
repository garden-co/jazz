---
"jazz-tools": patch
---

Set `JAZZ_AUTHORITY_NAMESPACE` on native Jazz servers to give multiple cores of one logical database the same UUID. The server refuses to replace an existing namespace. Leave the variable unset to keep automatic namespace generation.

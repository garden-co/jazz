---
"jazz-tools": patch
---

After the server refuses the encryption key a device made for a new space, that device's next write is no longer encrypted under the refused key. The server used to store such a write, and only that device could read it. When the refusal was for missing permission, the write now fails with `space-pending`.

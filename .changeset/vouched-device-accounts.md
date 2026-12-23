---
"jazz-tools": patch
---

A trusted backend can vouch for a device account whose session it states on a sync connection: with `deviceAccountVouched: true` in that session, the server admits it whatever `classicalKeys` is set to. Only a connection with the backend secret can say so, and a device that signs in itself is checked as before. Older servers ignore the field and keep answering `post_quantum_required` where `classicalKeys` refuses the session.

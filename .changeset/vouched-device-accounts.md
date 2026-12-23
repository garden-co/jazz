---
"jazz-tools": patch
---

A trusted backend can vouch for a device account whose session it states on a sync connection: with `deviceAccountVouched: true` in that session, the server admits it whatever `classicalKeys` is set to, once the account has signed in or published its key. Only a connection with the backend secret can say so, and a device that signs in itself is checked as before. Older servers ignore the field and keep answering `post_quantum_required` where `classicalKeys` refuses the session.

Behaviour change, whatever `classicalKeys` is set to (`"accept"` included) and whether or not the backend vouches: once a device account's key is revoked (`guestKeyAfterLink: "revoke"`), the server refuses the sessions a backend states for that account and ends the open ones. Before, it kept admitting them.

---
"jazz-tools": patch
---

`jazz.forUser(userId, { claims })` on the main backend (`createJazz`): the database as an existing user, under their permissions and with writes attributed to them, for a user your own code has already verified (an OAuth or MCP token, a signed webhook) when there is no request for `forReqUser`. It does not call `authenticate`: the caller vouches for the user and the claims, and the permissions see exactly the claims passed (`{}` when none). It matches a trusted backend client's `client.forUser`, never creates an account (`NoJazzAccountError` for a user without one), copies the claims deeply at call time, and rejects an empty user id or claims that aren't plain data.

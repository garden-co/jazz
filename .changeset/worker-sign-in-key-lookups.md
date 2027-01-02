---
"jazz-tools": patch
---

`trustWorkload` and `fromJWT` with a `jwksUrl` now work in a Cloudflare Worker. Fetching the provider's keys failed there, so every such sign-in got a 503. A provider that answers with a redirect is still refused.

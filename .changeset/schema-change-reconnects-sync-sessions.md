---
"jazz-tools": patch
---

A server that admits a new schema version now ends its sync sessions with a retryable "reconnect later" instead of restating every live subscription in place. Clients reconnect and resume, so they're sent only what changed. A session pinned to a permissions bundle also resumes when the deploy re-pins it to a new bundle: the server works out what the old bundle showed it and sends the difference, so rows that both bundles show aren't sent again. Thin sessions keep the in-place restatement, as before.

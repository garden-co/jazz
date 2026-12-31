---
"jazz-tools": patch
---

Docs: `deviceAccounts.classicalKeys` and `encryption.classicalKeys` explain that a new app's first user decides `"refuse"` even on an older release, which then locks that user out. To avoid it, set `"accept"` from the start on new apps or environments that older clients can reach, and with `remote()`, `vercel()` or Durable Objects, deploy the backend first. To recover, lower both settings to `"unpublished-only"`, let users open the updated app, then optionally raise them again (on `encryption.systemPolicies` 2).

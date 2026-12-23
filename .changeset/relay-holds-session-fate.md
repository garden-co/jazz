---
"jazz-tools": patch
---

Sync: a write's `wait({ tier: "global" })` in a browser tab (over its worker) or a React Native app (over its native relay) now resolves only once a read through that worker or relay sees the write. Before, the worker or relay could pass on the server's acceptance before it knew the position the write landed at, and a serializable read right after (such as an encrypted space's key delivery after the space's first write) could fail with "found a row not accepted at its cut". When the server's position reaches the worker after the acceptance, the Global wait now resolves with it, one message later.

---
"jazz-tools": patch
---

Pages with a guest (device) account start faster. Deriving the account's key on each load built a large lookup table for a few signatures; every signing path now sets the small table the thin client already used before it derives its first key. Account IDs, keys, tokens and signatures are unchanged, and nothing new is stored. A server that only verifies tokens is unaffected. A Node process that signs tokens itself takes about 0.25 ms longer per token, and checks them about 6% slower.

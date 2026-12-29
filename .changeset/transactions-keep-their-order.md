---
"jazz-tools": patch
---

A transaction whose commit has to wait is stored before the writes made after it. There are two exceptions, where writes made later may be stored first:

- An app switches from the thin client to local-first while a transaction is still waiting.
- A stream in the waiting transaction sends nothing for two seconds. It may itself be waiting for one of those later writes.

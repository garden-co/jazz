---
"jazz-tools": patch
---

A gather read inside a serializable transaction now follows the transaction's staged rows to existing rows the snapshot's answer never listed: a staged row that links to an existing row (a new team under an existing one, or an existing team moved under another), and a staged change that makes an existing row a seed. The read returns those rows and what they reach, and the commit conflicts if they change before it.

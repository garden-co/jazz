---
"jazz-tools": patch
---

Reads of large text, JSON and bytes values hash each chunk node once, instead of every time they load it: replaying a value's edit tail loaded the same nodes for every edit. With several writers typing into a 100 KB markdown note, the server's CPU drops about 10× on the same workload (local runs).

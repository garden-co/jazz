---
"jazz-tools": patch
---

Fix writes from one browser tab being rejected with "a write's base names another node's commit this store cannot resolve" when they update a row another tab of the same browser wrote shortly before. If the shared worker had already synced the other tab's write but this tab hadn't heard yet, the worker refused the new write, and every later write from that tab built on it failed too. Such writes now commit. Tables with `history: "latest"` (presence rows written by every tab) hit this most often.

---
"jazz-tools": patch
---

`jazz-tools generate` writes Blood bindings (`jazz_app.blood`) beside a `package.blood` that depends on `jazz`, or with `--lang blood`. The Blood package (`packages/jazz-blood`, experimental, tested on Linux x86_64) opens an app as one of its users through the main backend's `/jazz`.

---
"jazz-tools": patch
---

A Cloudflare Worker running Jazz is less than half the size: about 27.5 MiB instead of 63 MiB of Workers' 64 MiB limit, so apps with more code of their own fit again. Vercel and other backend functions shrink by about 37 MB. The Inspector's files, which every backend carries, now hold one compressed WebAssembly build instead of two uncompressed ones. The Inspector works as before, and nothing needs to change in your app or its config. In an app with encrypted columns, the in-page Inspector now says why it can't show rows.

---
"jazz-tools": patch
"jazz-napi": patch
"jazz-rn": patch
---

Native clients and the server now use reqwest 0.13. They trust the same certificate authorities as before: native clients trust the operating system's roots that parse beside the webpki roots, and still open when the OS store is empty, missing or holds nothing usable; the server trusts the webpki roots. A Rust program that also depends on a crate turning on reqwest 0.12's native-roots feature (such as rivetkit) no longer changes which roots Jazz's clients trust or makes them fail to build.

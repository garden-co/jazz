---
"jazz-tools": patch
"jazz-wasm": patch
---

The local-first client now picks one of two Wasm builds from your schema. An app without end-to-end encryption loads a smaller build, about 24% smaller gzipped. An app whose schema uses encryption loads the full build, as before. The page and its worker load the same build, and a store written under one build opens under the other.

Your build output contains both `.wasm` files, but a browser fetches only one. If a service worker precaches every `.wasm`, cache only `jazz_wasm_plain_bg` (without encryption) or `jazz_wasm_bg` (with it). An app that sets `runtimeSources.wasmUrl`, `baseUrl`, `wasmSource`, `wasmModule` or `brokerWorkerUrl` keeps the full build.

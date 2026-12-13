---
"jazz-tools": patch
---

NitroUI apps no longer crash at startup with "Property 'structuredClone' doesn't exist". NitroUI's Hermes lacks `structuredClone`, `AbortController` and `AbortSignal`, which Jazz uses; the new `jazz-tools/nitro-ui/globals` installs plain-JS versions where they are missing, and `jazz-nitro-ui/bundler` imports it first in the app's entry.

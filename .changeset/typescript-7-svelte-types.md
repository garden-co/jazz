---
"jazz-tools": patch
---

`JazzProvider` from `jazz-tools/svelte` now has its real types under NodeNext module resolution. Before, it was typed as `any` there, so TypeScript may now report wrong or unknown props that it missed. Bundler resolution already had these types.

The package is now built with TypeScript 7.1.

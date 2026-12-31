---
"jazz-tools": patch
---

A local-first browser client with a long migration history opens much faster. Its in-page store now opens the app's current schema version alone, instead of replaying every version the app ever shipped on each page load. For an app with 80 tables and 60 migrations, the longest freeze of the page drops from about 750 ms to 160 ms on a reload, and from about 980 ms to 390 ms on a first load.

Run `npx jazz-tools generate` after upgrading: it adds what the client needs for this (`currentVersion`) to `jazz.generated.ts`. Without it, the client opens along the migrations as before.

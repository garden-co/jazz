---
"jazz-tools": patch
---

Fix native backends failing to read a table that has an encrypted column unless the query named its columns: "row is missing projected field". A backend holds no keys, so its rows now come back without the encrypted columns, as they do in TypeScript. This covers the Rust client and the C interface (`jazz_open_user`), for one-off reads and live queries. Selecting an encrypted column by name, or filtering on it, is still refused.

Generated row types still have a field for each encrypted column. On a backend, a generated Rust row therefore can't be read whole: select the plain columns. In Go, a required encrypted column reads as its zero value, such as `""`. Swift and Kotlin aren't affected, as they don't open backend clients.

---
"jazz-tools": patch
---

Swift, Kotlin and Go (jazz-ffi) queries filter and sort by who wrote a row. `$createdBy.account` and `$updatedBy.account` compare the author's account id (`eq`, `ne`, `in`, `notIn`) and sort. `$createdBy.identity` and `$updatedBy.identity` compare the exact login, `{"issuer", "subject"}` (`eq`, `ne`). Before, every condition on an author column was refused with "has no column". Conditions on a whole author (`$createdBy`) aren't supported in jazz-ffi yet. Use `.account` or `.identity`.

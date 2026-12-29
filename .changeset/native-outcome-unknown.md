---
"jazz-tools": patch
---

Swift, Kotlin and Go can tell a write whose outcome is unknown from a refused one: waiting for it fails with `JazzError.outcomeUnknown`, `JazzException.OutcomeUnknown` or `ErrOutcomeUnknown`, and every `MutationError` has a `code`, as in TypeScript. A `switch` over `JazzError` without a `default`, and a `when` over `JazzException` without an `else`, need the new case. In Go, a `MutationError` literal without field names stops compiling: name the fields.

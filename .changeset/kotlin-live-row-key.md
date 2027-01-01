---
"jazz-tools": patch
---

**Kotlin: a live row with `select` or `include` equals the same row from a read.** A `JazzRow` from `watch` or `subscribe` held `$key`, which Jazz uses to tell results apart, in its `json`. So it was never equal to the row that `all` or `one` gives.

---
"jazz-tools": patch
---

Reading one array item of a large JSON value by pointer no longer returns part of a number. Jazz reads such a document 16 KiB at a time, and a number that one of those steps cut in two was taken as complete: `123456` could read as `1`, with no error. An integer with hundreds of digits, cut before its exponent, could fail the read instead. A number that reaches the end of what has been read so far now waits for the next step. Stored values were never affected.

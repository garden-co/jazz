---
"jazz-tools": patch
---

An update of a row that isn't loaded on the device now says when the server just hasn't answered. After waiting 10 seconds, it used to fail as if the row didn't exist or the session couldn't read it. It now fails with the code `row_not_loaded`. Nothing was saved then, so trying again is safe. When the server has answered, the error stays the same. While the server can't be reached, the connection error also stays as it was.

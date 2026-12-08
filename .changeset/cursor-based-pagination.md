---
"jazz-tools": minor
---

Add `.after(lastRow)` to Jazz queries for cursor-based pagination. The next page starts just after the last row you saw. When rows have the same sort value, Jazz uses their IDs to decide which comes next.

Upgrade servers and replicas before clients use `.after()`. Older versions reject the entire sync message if it contains a cursor query.

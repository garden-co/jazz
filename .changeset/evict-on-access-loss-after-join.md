---
"jazz-tools": patch
---

While a live query is open and the client is connected, a row that arrives because it joins a related row the client already has (a team added under an org the user reads through its teams) now leaves the client when the row that granted access to it is deleted. Before, it stayed until it was next written.

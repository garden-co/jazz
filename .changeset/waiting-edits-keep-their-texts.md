---
"jazz-tools": patch
---

A write of a long text or another large value in a browser tab now gets its answer, and the tab's later writes go ahead, also when another tab has replaced the text meanwhile.

- Before, a write could wait forever when another tab of the same login replaced the same text before the server had confirmed it, and the first tab then lost its connection to its shared worker, for example because the user went to another page and back. Neither `wait({ tier: "global" })` nor `wait({ tier: "local" })` settled for it or for any later write in that tab, and the tab could not read the row. Later writes were never sent, and were lost when the tab was closed or reloaded.
- A tab now keeps the text of each write until the server has answered, so it can send the write again.
- A tab that is already stuck loses those writes when it reloads to update: its shared worker never received them, so they exist only in that tab's memory.

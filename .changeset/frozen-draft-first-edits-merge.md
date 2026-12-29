---
"jazz-tools": patch
---

Fix words lost without an error when two people make their first edits of a page in a draft over a fixed version of main (a snapshot), and main's page hasn't changed since that version. One save each was enough. Both people's words are now kept. The lost words are still in the page's history on the server.

---
"jazz-tools": patch
---

Policy denial messages now name the table on every path. UPDATE and UPSERT (WITH CHECK), the USING check on updates, DELETE and RESTORE refusals now end with "in `<table>`", as INSERT refusals already did, e.g. ``authorization_denied: UPDATE policy (WITH CHECK) denied the new row in `todos` ``. Each message keeps its existing lead, so matching on "DELETE policy denied" or "read policy denied UPDATE" still works. The messages stay within what the writer may know: the table, the operation and the check. They never include a policy's conditions, and a refused delete still reads the same whether or not the row exists.

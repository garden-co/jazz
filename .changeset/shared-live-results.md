---
"jazz-tools": patch
---

**Live lists share a result only if everything that shapes it is the same.** Lists that read the same thing are kept as one in memory. Three differences were missed, all in queries built with the engine's own `Query`:

- **An optional `Query::include`.** If the same list without it was opened first, the list with it wasn't told when an included row changed.
- **The branch that included rows are read in.** The same list open in two branches was told of the first branch's changes in both.
- **The names of the tables in a flat join.** The second list got its columns under the first one's names.

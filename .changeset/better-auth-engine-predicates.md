---
"jazz-tools": patch
---

`where` takes `startsWith` and `endsWith` on string columns. They compare bytes, so they are case-sensitive, and a missing value never matches. The query engine evaluates them; a server older than this client refuses a read that uses them, and the client does not send it. Query JSON built by hand (the FFI's `where`, `QueryBuilder` JSON) also takes an OR group, `{ "or": [[…], […]] }`: it holds when every condition of any one alternative holds.

The Better Auth adapter now passes `starts_with`, `ends_with` and `OR` clauses to the engine, which filters, sorts and pages. Before, it filtered prefixes and suffixes in JavaScript after the read, and refused `OR` with `UnsupportedBetterAuthQueryError`. `OR` clauses mean what Better Auth's SQL adapters make of them: every `AND` clause holds, and at least one `OR` clause does. Unlike SQL `LIKE`, `starts_with`/`ends_with` treat `%`, `_` and `\` literally and never ignore case; `ne` (as before) also matches a `null` column, where SQL's `<>` does not.

---
"jazz-tools": minor
---

Migrations can make an optional column required, and a required column optional.

```ts
migrate: {
  tasks: {
    priority: m.require({ default: 0 }), // a null reads as 0 from now on
    assignee: m.optional({ backwardsDefault: "nobody" }), // what the older schema reads for a null
  },
},
```

Stored rows stay as they are. `migrations create` writes the step and leaves you the default to choose. In `jazz.app.json` the steps are `{ "require": "int", "default": 0 }` and `{ "optional": "string", "backwardsDefault": "nobody" }`. References, encrypted columns, `branchBy` columns and columns with a merge strategy can't change yet.

**Before you use `m.optional`:** once it is deployed, clients on an earlier Jazz version can't sync until they update, and the server's store can't be opened by an earlier Jazz version again. That version's error suggests deleting the store: don't, upgrade Jazz again instead. `m.require` has neither limit.

---
"jazz-tools": minor
---

Migrations can make an optional column required.

```ts
migrate: {
  tasks: {
    priority: m.require({ default: 0 }), // a null reads as 0 from now on
  },
},
```

Stored rows stay as they are: clients on the older schema go on reading `null`. `migrations create` writes the step, with the default the column declares or a TODO for you to fill in. In `jazz.app.json` the step is `{ "require": "int", "default": 0 }`. References, encrypted columns, `branchBy` columns and columns with a merge strategy can't change yet, and neither can a required column become optional.

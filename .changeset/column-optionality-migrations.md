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

Stored rows stay as they are: clients on the older schema go on reading `null`. `migrations create` writes the step, with the default the column declares or a TODO for you to fill in. In `jazz.app.json` the step is `{ "require": "int", "default": 0 }`. For a foreign key, the default is the id of a row, which you create yourself: Jazz doesn't check that it exists. Encrypted columns, `branchBy` columns and columns with a merge strategy can't change yet, and neither can a required column become optional.

A deployed default can't change: a deploy that edits it is refused, naming the column and both defaults. Other edits to a deployed migration with an `m.require` step are refused too.

Once such a migration is deployed, don't roll the server back to 2.0.0-beta.11 or earlier: it won't start, and clients stop syncing until you update it again. They keep the writes they made meanwhile.

Clients on 2.0.0-beta.11 keep the values of columns added with or after `m.require`, and have them once they are updated.

In React Native, ship such a migration with a new native build: an app on 2.0.0-beta.11's native build can't open its database with it.

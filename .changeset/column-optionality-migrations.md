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

**Upgrade clients before deploying the first `m.require` migration.** The server disconnects and refuses clients without support (including 2.0.0-beta.11). They keep local writes but cannot sync until updated. Returning to the optional schema does not remove this requirement.

Stored rows stay as they are. Updated clients on the older schema go on reading `null`. `migrations create` writes the step, with the default the column declares or a TODO for you to fill in. In `jazz.app.json` the step is `{ "require": "int", "default": 0 }`. For a foreign key, the default is the id of a row, which you create yourself: Jazz doesn't check that it exists. Encrypted columns, `branchBy` columns and columns with a merge strategy can't change yet, and neither can a required column become optional.

A deployed default can't change: a deploy that edits it is refused, naming the column and both defaults. Other edits to a deployed migration with an `m.require` step are refused too.

Once such a migration is deployed, don't roll the server back to 2.0.0-beta.11 or earlier: it won't start, and clients stop syncing until you update it again. They keep the writes they made meanwhile.

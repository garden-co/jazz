---
"jazz-tools": minor
---

You can now undo a schema change you deployed. Put `schema.ts` back as it was, run `npx jazz-tools generate` and deploy, and keep the undone change's migration. Before, `generate` and `migrations create` refused ([#6776](https://github.com/garden-co/jazz/issues/6776)).

- **No data is lost.** What clients wrote under the later version stays in the store and shows again when the schema is at that version again. Clients still on the later version keep working.
- **You can go on with a different change** from the earlier version. Undoing a change together with a column reorder works too ([#6777](https://github.com/garden-co/jazz/issues/6777)).
- **You can remove a composite index** you added last.
- **Open tabs** of the later version reload, as after any deploy. If you deploy the later version again unchanged, its tabs wait until tabs of the earlier version reload or close.
- **`generate` no longer lists files to delete** when `schema.ts` is back at an earlier version. Jazz can't know which versions were deployed, and deleting the files of one that was breaks the app's history. Keep them all: that is always fine. If you followed the old list for a deployed version, restore its migration and snapshot from version control. The error of a deploy that needs them now names the migration.
- **Still refused:** going back to a version from before the app had encryption.

After undoing an added enum variant, rows can still have a value your types don't list, so handle values your code doesn't know. See [Going back to an earlier version](https://jazz.tools/docs/schemas/migrations#going-back-to-an-earlier-version).

`jazz.app.json` can now hold a migration without `from`, which leads from the current version to the one the app went back from. Earlier `jazz-tools` versions refuse such a file, so upgrade everywhere you run `generate` first. Files of apps that never go back stay the same.

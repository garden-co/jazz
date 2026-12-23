---
"jazz-tools": patch
---

Errors about missing migrations now say what to do, and no longer suggest removing a version you may have deployed.

- **A deploy refused with "already published with different predecessors"** says to restore every file deleted from `migrations/`, not only the one it names. It also says what to do when two branches led to the same version and were deployed to different stores: keep both migrations, and deploy to each store from a branch without the other's. Making a new version, as it said before, doesn't help there.
- **`generate`,** where no migration leads from a version, says to restore a deleted migration from version control, or to add one.
- **`migrations create`** refuses going back to a version from before the app had encryption in every case where `generate` does. After an index recorded with beta.11 or earlier, it could say to deploy.

---
"jazz-tools": patch
---

Edits made offline are no longer refused when the browser's shared worker or the native relay has lost the row they were made on. They are saved and uploaded, and the server decides.

An offline edit in the middle of a long text or file no longer blocks everything the user writes after it. Before, this could happen when the worker or relay had an older version of the row: nothing more was uploaded, and there was no error.

**Going back to 2.0.0-beta.12 or older:** if you can, let devices upload their offline edits before you go back. While such an edit is still waiting to upload:

- **A short edit** still reaches the server, but syncing can then stop until the app restarts (in a browser, until all its tabs are closed). Until then, new changes don't arrive, and a counter can show too high a value. After a restart, everything syncs again.
- **An edit in the middle of a long text or file** blocks all uploads until you update Jazz again. Then everything is uploaded. One case loses the long edit: the tab that made it has been closed, and another tab was open on the older version for more than about 10 minutes. The app then gets a `WriteRejected` error for it.

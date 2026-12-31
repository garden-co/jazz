import type { Db } from "jazz-tools";
import { keyless, type BackendClientSession } from "jazz-tools/backend";
import { KeyDeliveryPendingError, unreadableRows } from "jazz-tools/client";
import { app } from "../jazz.generated.js";
import { textSaver } from "./text-saver.js";

// #region e2ee-read-write-ts
export async function createProjectWithTask(db: Db) {
  // Jazz adds you as the project's first member, and your first encrypted write makes its key.
  const project = await db.insert(app.projects, { name: "Spring tour" }).wait({ tier: "global" });
  const projectId = project.id;

  await db.insert(app.tasks, { projectId, title: "Call the venue" }).wait({ tier: "global" });
  // tasks[0].title is "Call the venue". The server stored only the encrypted value.
  return db.all(app.tasks.where({ projectId, title: "Call the venue" }));
}
// #endregion e2ee-read-write-ts

// #region e2ee-unreadable-rows-ts
export async function readTaskPage(db: Db, projectId: string) {
  const page = await db.all(app.tasks.where({ projectId }).limit(20));
  const missing = unreadableRows(page);
  // When `missing` isn't empty, this page is incomplete: `page.length + missing.length` rows matched.
  return { page, missing };
}
// #endregion e2ee-unreadable-rows-ts

// #region e2ee-keyless-backend-ts
const backendApp = keyless(app);

export async function readTasksOnBackend(client: BackendClientSession) {
  return client.db.all(backendApp.tasks); // each task.title is undefined
}
// #endregion e2ee-keyless-backend-ts

// #region e2ee-add-members-ts
export async function shareProject(db: Db, otherAccountId: string) {
  const project = await db.insert(app.projects, { name: "Plans" }).wait({ tier: "global" });
  await db.encryption.members
    .add(app.projects, project.id, otherAccountId)
    .wait({ tier: "global" });
  return db.encryption.members.list(app.projects, project.id);
}
// #endregion e2ee-add-members-ts

// #region e2ee-upsert-creator-ts
export async function upsertProject(db: Db, projectId: string, accountId: string) {
  return db.transaction((tx) => {
    tx.upsert(app.projects, projectId, { name: "Plans" });
    return tx.encryption.members.add(app.projects, projectId, accountId);
  });
}
// #endregion e2ee-upsert-creator-ts

// #region e2ee-add-member-in-transaction-ts
export async function addMemberWithOtherWrites(db: Db, projectId: string, otherAccountId: string) {
  const written = await db.transaction(async (tx) => {
    await tx.encryption.members.add(app.projects, projectId, otherAccountId);
  });
  await written.wait({ tier: "global" });
}
// #endregion e2ee-add-member-in-transaction-ts

// #region e2ee-deliver-keys-ts
export async function deliverKeysNow(db: Db) {
  const { delivered } = await db.encryption.keys.deliver();
  return delivered;
}
// #endregion e2ee-deliver-keys-ts

// #region e2ee-waiting-writes-ts
export async function readTasksWithStatus(db: Db, projectId: string) {
  const tasks = await db.all(app.tasks.where({ projectId }));
  const writes = await db.encryption.waitingWrites.list();
  const waiting = new Set(writes.flatMap((write) => write.rows.map((row) => row.id)));
  // Mark these in your UI, for example "Waiting for the project's owner".
  return tasks.map((task) => ({ task, waiting: waiting.has(task.id) }));
}
// #endregion e2ee-waiting-writes-ts

// #region e2ee-key-delivery-pending-ts
export async function addMemberWithKey(db: Db, projectId: string, otherAccountId: string) {
  try {
    await db.encryption.members
      .add(app.projects, projectId, otherAccountId)
      .wait({ tier: "global" });
  } catch (error) {
    if (error instanceof KeyDeliveryPendingError) {
      // The member was added; Jazz delivers the key later. Don't add again.
      for (const { row, reason } of error.members)
        console.warn("key pending", row.accountId, reason);
      return;
    }
    throw error;
  }
}
// #endregion e2ee-key-delivery-pending-ts

// #region e2ee-remove-member-ts
export async function removeMember(db: Db, projectId: string, otherAccountId: string) {
  const removed = await db.encryption.members.remove(app.projects, projectId, otherAccountId);
  if (removed > 0) {
    try {
      await db.encryption.keys.rotate({ table: "projects", id: projectId });
    } catch (error) {
      // `rotation-needs-key`: try again once this device holds the key.
      // Until the key changes, new writes still use the old one.
      console.warn("key not rotated", (error as { code?: string }).code);
    }
  }
  return removed;
}
// #endregion e2ee-remove-member-ts

// #region e2ee-on-report-ts
export function watchEncryptionFailures(db: Db) {
  return db.encryption.onReport((report) => {
    if (report.type === "rotation-check-failed")
      console.warn("rotation check failed", report.space, report.reason);
    if (report.type === "rotation-failed")
      console.warn("key not rotated", report.space, report.reason);
    if (report.type === "delivery-failed")
      console.warn("key delivery failed", report.space, report.reason);
    if (report.type === "row-unreadable-to-others") {
      if (report.repair === "repaired")
        console.info("others can read this again", report.table, report.id);
      else console.warn("only this device can read", report.table, report.id, report.repair);
    }
    if (report.type === "compaction-failed")
      console.warn("old key deliveries not removed", report.space, report.reason);
  });
}
// #endregion e2ee-on-report-ts

// #region e2ee-text-edit-ts
export async function savePage(db: Db, pageId: string, editedFrom: string, body: string) {
  // `editedFrom` is the text the editor started from: edits made since on
  // other devices are kept, as in a plain text column.
  const saved = await db.transaction(async (tx) => {
    tx.update(app.pages, pageId, { body }, { editedFrom: { body: editedFrom } });
  });
  await saved.wait({ tier: "global" });
}
// #endregion e2ee-text-edit-ts

// #region e2ee-text-saver-use-ts
export function savePageAsTyped(
  db: Db,
  pageId: string,
  start: string,
  show: (body: string) => void,
  showError: (error: unknown) => void,
) {
  let open = true;
  let pause = 1000;
  let timer: ReturnType<typeof setTimeout> | undefined;

  const saver = textSaver({
    start,
    show,
    save: async (body, editedFrom, onStored) => {
      const saved = await db.transaction(async (tx) => {
        tx.update(app.pages, pageId, { body }, { editedFrom: { body: editedFrom } });
      });
      await saved.wait({ tier: "local" });
      onStored();
      await saved.wait({ tier: "global" });
      clearTimeout(timer);
      pause = 1000;
      showError(undefined);
    },
    onError: (error) => {
      showError(error);
      clearTimeout(timer);
      if (!open) return;
      // Without this, the text waits for the next change. Each try in a row waits longer.
      timer = setTimeout(() => {
        pause = Math.min(pause * 2, 60_000);
        void saver.retry();
      }, pause);
    },
  });

  return {
    ...saver,
    /** Call this when the editor closes. Text that was refused until then isn't saved. */
    close() {
      open = false;
      clearTimeout(timer);
    },
  };
}
// `showError` gets the error of a refused save, and `undefined` once a save has worked again.
// Call `changed(text, shown)` on every change in the editor, where `shown` is the text it
// showed before, and `delivered(page.body)` whenever a live query delivers the page.
// With `textFieldSync` or `markdownSync`, call `changed(body, editedFrom)` in `onChange`.
// `show` then calls the field's `apply(body)`, or dispatches the transaction that
// `applyMarkdown(view.state, body)` returns, if there is one.
// #endregion e2ee-text-saver-use-ts

// #region e2ee-text-merge-pending-ts
export async function readPages(db: Db, projectId: string) {
  const pages = await db.all(app.pages.where({ projectId }));
  // Pages still fetching the earlier versions they need to merge: they come
  // back in a later read, or by themselves in a subscription.
  const merging = unreadableRows(pages).filter((row) => row.code === "merge-pending");
  const saved = await db.encryption.mergeResolutionMetrics();
  return { pages, merging, waitingMs: saved.oldestUnresolvedMs };
}
// #endregion e2ee-text-merge-pending-ts

// #region e2ee-compact-ts
export async function compactOldDeliveries(db: Db, projectId: string) {
  const space = { table: "projects", id: projectId };
  let complete = false;
  while (!complete) {
    ({ complete } = await db.encryption.keys.compact(space));
  }
}
// #endregion e2ee-compact-ts

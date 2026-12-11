import type { Db, TransactionScope, WriteResult } from "jazz-tools";
import { app, type ActivityKind, type Crew, type Show, type Task } from "../../../jazz.generated";
import { type TaskStatus } from "../../../app-extras";

export const STATUS_LABELS: Record<TaskStatus, string> = {
  todo: "To do",
  doing: "In progress",
  done: "Done",
  blocked: "Blocked",
};

/** The signed-in person: their account and their crew profile row. */
export type Me = { account: string; profile: Crew };

/** An activity row: who did what to which task, and when. */
function activityEntry(
  me: Me,
  task: Pick<Task, "id" | "showId">,
  kind: ActivityKind,
  detail?: string,
) {
  return {
    showId: task.showId,
    taskId: task.id,
    actorId: me.profile.id,
    kind,
    detail,
  };
}

function newInviteCode() {
  // Full UUID entropy: the link is a reusable bearer capability.
  return crypto.randomUUID();
}

type ShowInput = Pick<Show, "name" | "venue" | "date" | "doors">;

/**
 * Stable ids for the chief's membership and a show's first invite. Every
 * write of these rows, including a repair from another tab, lands on the same
 * row instead of adding a second one.
 */
function chiefMembershipId(showId: string, account: string) {
  return nameBasedId(`stage-plan/chief/${showId}/${account}`);
}
function firstInviteId(showId: string) {
  return nameBasedId(`stage-plan/first-invite/${showId}`);
}

/** A mergeable transaction that the helpers below stage their rows into. */
type Tx = TransactionScope<"mergeable">;

/**
 * Creates a show with the creator as crew chief and a first invite code, in
 * one transaction: the membership's and invite's policies look up the show,
 * and they see the show inserted earlier in the same transaction.
 *
 * Everything applies locally at once, offline too. The returned writes let a
 * caller wait for the server to accept them.
 */
export async function createShow(db: Db, me: Me, input: ShowInput) {
  const created = await db.transaction((tx) => stageShow(tx, me, input));
  return { show: created.value, writes: [created] as WriteResult<unknown>[] };
}

/** Stages a show with its crew chief and first invite into `tx`. */
async function stageShow(tx: Tx, me: Me, input: ShowInput) {
  const show = tx.insert(app.shows, { ...input, chiefAccount: me.account });
  const [membershipId, inviteId] = await Promise.all([
    chiefMembershipId(show.id, me.account),
    firstInviteId(show.id),
  ]);
  tx.upsert(app.showCrew, membershipId, chiefMembership(show.id, me));
  tx.upsert(app.showInvites, inviteId, { showId: show.id, code: newInviteCode() });
  return show;
}

function chiefMembership(showId: string, me: Me) {
  return { showId, crewId: me.profile.id, account: me.account, role: "chief" as const };
}

/** A name-based (version 5) UUID, so the same name always gives the same id. */
async function nameBasedId(name: string) {
  const namespace = hexBytes("6f9d1c8e2b4a4e7d9c3a5b1e8f2d7a64");
  const bytes = new Uint8Array([...namespace, ...new TextEncoder().encode(name)]);
  const hash = new Uint8Array(await crypto.subtle.digest("SHA-1", bytes)).slice(0, 16);
  hash[6] = (hash[6]! & 0x0f) | 0x50;
  hash[8] = (hash[8]! & 0x3f) | 0x80;
  const hex = [...hash].map((byte) => byte.toString(16).padStart(2, "0")).join("");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function hexBytes(hex: string) {
  return Uint8Array.from(hex.match(/../g)!, (pair) => parseInt(pair, 16));
}

export async function addTask(
  db: Db,
  me: Me,
  showId: string,
  title: string,
  status: TaskStatus,
  rank: number,
) {
  const result = await db.transaction((tx) => {
    const task = tx.insert(app.tasks, {
      showId,
      title,
      status,
      rank,
    });
    tx.insert(app.activity, activityEntry(me, task, "created", STATUS_LABELS[status]));
    return task;
  });
  return result.value;
}

/** Moves a task to a column (and position); logs a move when the column changes. */
export function moveTask(db: Db, me: Me, task: Task, status: TaskStatus, rank: number) {
  return db.transaction((tx) => {
    tx.update(app.tasks, task.id, { status, rank });
    if (status !== task.status)
      tx.insert(app.activity, activityEntry(me, task, "moved", STATUS_LABELS[status]));
  });
}

/** Rank that puts a task after every task in the column. */
export function rankAfter(tasks: Pick<Task, "rank">[]) {
  return tasks.reduce((max, task) => Math.max(max, task.rank), 0) + 1;
}

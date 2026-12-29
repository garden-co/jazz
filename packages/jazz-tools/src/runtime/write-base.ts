import type { ColumnDescriptor, Value } from "../drivers/types.js";
import type { BranchView } from "./client.js";
import type { Session } from "./context.js";
import { structuralValuesEqual } from "./structural-values.js";
import { WriteBaseChangedError } from "./write-base-changed-error.js";

/**
 * A row as this device's store has it now: its values by column, `"absent"`
 * if the store doesn't hold it, `"unreadable"` if it can't be read at once
 * (its key isn't here, or the runtime has no such read).
 */
export type HeldRow = ReadonlyMap<string, Value> | "absent" | "unreadable";

/** Who makes a write: two writes with the same writer come from one author. */
export interface Writer {
  readonly session?: Session;
  readonly attribution?: string;
}

/** The client a write runs on, as far as its base needs it. */
export interface WriteBaseClient {
  preparationOwner(): object;
  heldRow(table: string, id: string, branch: BranchView | undefined): HeldRow;
  /** Throws the refusal naming the key an unreadable row waits for, if one can still come. */
  requireRowKey(table: string, id: string): void;
}

/** What a write was made from, and what it writes. */
export interface MadeWrite {
  readonly operation: "Update" | "Upsert";
  readonly table: string;
  readonly id: string;
  readonly branch?: BranchView;
  readonly writer: Writer;
  /** The table's columns, as the app reads them. */
  readonly columns: readonly ColumnDescriptor[];
  /** The columns the write replaces, by name, as it stores them. */
  readonly replaces: Readonly<Record<string, unknown>>;
  /** What the app passed: reported if the write is not stored. */
  readonly values: Readonly<Record<string, unknown>>;
}

/** The bases of the writes waiting on each client, by the row they write. */
const waiting = new WeakMap<object, Map<string, Set<WriteBase>>>();
/** The write being stored in this step, from its check to its store. */
let storing: WriteBase | undefined;
const nextStored = (base: WriteBase) => {
  storing = base;
};
let captured = 0;
const rowKey = (table: string, id: string) => `${table}\n${id.toLowerCase()}`;

/**
 * The version of a row an update or upsert was made from, kept while the
 * write waits: for a key, for a row to load, or behind an earlier write.
 *
 * {@link check} compares the columns that merge (`merge` in the schema) with
 * the row as it is when the write is stored, in the same synchronous step as
 * the store, and refuses the write if one of them changed.
 */
export class WriteBase {
  /** The row when the write was made. */
  private seen: HeldRow;
  /** The row as it is unless someone else changed it: `seen`, then the author's own writes. */
  private expected: HeldRow;
  private readonly watching = new Set<object>();
  /** The order the waiting writes were made in. */
  private readonly made = ++captured;

  /**
   * Take the base of a write that has to wait, in the same step as the app's
   * call; `undefined` if it replaces no column that merges.
   */
  static capture(client: WriteBaseClient, write: MadeWrite): WriteBase | undefined {
    const merging = write.columns.filter(
      (column) => column.merge_strategy && write.replaces[column.name] !== undefined,
    );
    if (merging.length === 0) return undefined;
    // The app may change its objects while the write waits.
    const made = { ...write, replaces: { ...write.replaces }, values: { ...write.values } };
    return new WriteBase(client, made, merging);
  }

  private constructor(
    client: WriteBaseClient,
    private readonly write: MadeWrite,
    private readonly merging: readonly ColumnDescriptor[],
  ) {
    this.seen = this.expected = this.read(client);
    this.watch(client);
  }

  get writer(): Writer {
    return this.write.writer;
  }

  get branch(): BranchView | undefined {
    return this.write.branch;
  }

  private read(client: WriteBaseClient): HeldRow {
    return client.heldRow(this.write.table, this.write.id, this.write.branch);
  }

  /** Follow its author's writes on `client` until {@link release}. */
  private watch(client: WriteBaseClient): void {
    const owner = client.preparationOwner();
    if (this.watching.has(owner)) return;
    this.watching.add(owner);
    let rows = waiting.get(owner);
    if (!rows) waiting.set(owner, (rows = new Map()));
    const key = rowKey(this.write.table, this.write.id);
    const bases = rows.get(key);
    if (bases) bases.add(this);
    else rows.set(key, new Set([this]));
  }

  /** The write was stored or failed. */
  release(): void {
    const key = rowKey(this.write.table, this.write.id);
    for (const owner of this.watching) {
      const rows = waiting.get(owner);
      const bases = rows?.get(key);
      if (bases?.delete(this) && bases.size === 0) rows!.delete(key);
    }
    this.watching.clear();
  }

  /**
   * The row was loaded for this write, which found none: nobody saw an
   * earlier version here, so the write is made from this one.
   */
  loaded(client: WriteBaseClient): void {
    if (this.expected === "absent") this.seen = this.expected = this.read(client);
  }

  /** Throws unless the columns that merge hold what the write was made from. */
  check(client: WriteBaseClient): void {
    this.watch(client);
    if (this.write.operation === "Update") this.loaded(client);
    if (this.expected === "unreadable") this.refuse(this.merging, "unreadable");
    const now = this.read(client);
    // Someone wrote it with a key this device still waits for: so does this
    // write. With no key to wait for, it can't be compared and counts as changed.
    if (now === "unreadable") client.requireRowKey(this.write.table, this.write.id);
    const changed = this.merging.filter(
      (column) => !sameCell(this.expected, now, column.name) || this.skipsOwn(column),
    );
    if (changed.length > 0) this.refuse(changed, "changed");
    nextStored(this);
  }

  /**
   * As {@link check}, when the transaction the write was staged in commits.
   * A staged text is what the row will hold; a staged counter is added to it.
   */
  checkStaged(client: WriteBaseClient): void {
    const now = this.read(client);
    const changed = this.merging.filter(
      (column) => column.merge_strategy !== "Counter" && !sameCell(this.expected, now, column.name),
    );
    if (changed.length > 0) this.refuse(changed, "changed");
  }

  madeAfter(other: WriteBase | undefined): boolean {
    return other === undefined || this.made > other.made;
  }

  /**
   * Whether the write's text was made without its author's own write before
   * it, which was still waiting too. A text nearer to that write's than to
   * the one read before was made from it.
   */
  private skipsOwn(column: ColumnDescriptor): boolean {
    const text = this.write.replaces[column.name];
    if (this.expected === this.seen || typeof text !== "string") return false;
    const seen = textCell(this.seen, column.name);
    const own = textCell(this.expected, column.name);
    // The very text read before: the author undid their edits.
    if (seen === undefined || own === undefined || text === seen) return false;
    const size = editSize(own, text);
    // Only typed, or only deleted, since: made from it, however near `seen` is.
    if (size === Math.abs(own.length - text.length)) return false;
    return size > editSize(seen, text);
  }

  private refuse(columns: readonly ColumnDescriptor[], why: "changed" | "unreadable"): never {
    const { operation, table, id, values } = this.write;
    throw new WriteBaseChangedError(
      operation,
      table,
      id,
      columns.map((column) => column.name),
      values,
      why,
    );
  }

  /** Whether nobody but the author changed the columns that merge so far. */
  isCurrent(now: HeldRow): boolean {
    if (this.expected === "unreadable") return false;
    return this.merging.every((column) => sameCell(this.expected, now, column.name));
  }

  /** The author's own write was just stored: this one follows it. */
  follow(now: HeldRow): void {
    if (!this.isCurrent(now)) this.expected = now;
  }
}

/**
 * Run `store`, which stores a write by `writer` in this step: to `row`, or
 * to any rows (a transaction's commit). What it changes is not something its
 * author missed in the writes they made after it, which still wait on
 * `client`. (One made before it can still wait too: in a transaction.)
 */
export function storeOwnWrite<T>(
  client: WriteBaseClient,
  writer: Writer,
  row: { readonly table: string; readonly id: string } | undefined,
  store: () => T,
): T {
  const write = storing;
  storing = undefined;
  const rows = waiting.get(client.preparationOwner());
  if (!rows?.size) return store();
  const following: { base: WriteBase; read: () => HeldRow }[] = [];
  const own = (base: WriteBase) =>
    base.writer.session === writer.session && base.writer.attribution === writer.attribution;
  const written = row && rowKey(row.table, row.id);
  for (const [key, bases] of written === undefined ? rows : [[written, rows.get(written)]]) {
    const [table, id] = (key as string).split("\n") as [string, string];
    const reader = rowReader(client, table, id);
    const before = reader();
    const after = reader();
    for (const base of (bases as Set<WriteBase> | undefined) ?? [])
      if (own(base) && base.madeAfter(write) && base.isCurrent(before(base.branch)))
        following.push({ base, read: () => after(base.branch) });
  }
  const result = store();
  for (const { base, read } of following) base.follow(read());
  return result;
}

/** Makes reads of one row at one moment: once per branch, however many writes wait for it. */
function rowReader(client: WriteBaseClient, table: string, id: string) {
  return () => {
    const read = new Map<BranchView | undefined, HeldRow>();
    return (branch: BranchView | undefined): HeldRow => {
      let held = read.get(branch);
      if (held === undefined) read.set(branch, (held = client.heldRow(table, id, branch)));
      return held;
    };
  };
}

function sameCell(left: HeldRow, right: HeldRow, column: string): boolean {
  if (typeof left === "string" || typeof right === "string") return left === right;
  return structuralValuesEqual(left.get(column), right.get(column));
}

/** A text cell, null read as empty (as merges read it). */
function textCell(row: HeldRow, column: string): string | undefined {
  if (typeof row === "string") return undefined;
  const value = row.get(column);
  if (value?.type === "Text") return value.value;
  return value?.type === "Null" ? "" : undefined;
}

/** How much one contiguous edit from `from` to `to` removes and adds. */
function editSize(from: string, to: string): number {
  const shorter = Math.min(from.length, to.length);
  let start = 0;
  while (start < shorter && from[start] === to[start]) start++;
  let end = 0;
  while (end < shorter - start && from[from.length - 1 - end] === to[to.length - 1 - end]) end++;
  return from.length + to.length - 2 * (start + end);
}

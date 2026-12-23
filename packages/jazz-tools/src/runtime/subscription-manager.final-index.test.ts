/**
 * One delta's removals carry the row's index before the delta, its additions
 * and updates the index after all of it. Whatever mix of rows leaves, moves,
 * arrives or changes in one delta, every reducer must end on the view the
 * engine described. White-box on purpose: it feeds the reducers deltas
 * directly, to cover mixes a live query produces only by timing.
 */
import { describe, expect, it } from "vitest";
import type { RuntimeSubscriptionDelta, Value, WasmRow } from "../drivers/types.js";
import { applyDelta } from "../reconcile-array.js";
import { applySubscriptionDelta, SubscriptionManager } from "./subscription-manager.js";

type Item = { id: string; title: string };

const id = (n: number) => `00000000-0000-4000-8000-${n.toString(16).padStart(12, "0")}`;
const occurrenceKey = (rowId: string) =>
  Uint8Array.from([
    2,
    ...rowId
      .replaceAll("-", "")
      .match(/../g)!
      .map((hex) => Number.parseInt(hex, 16)),
    ...Array.from({ length: 9 }, () => 0),
  ]);
function wasmRow({ id: rowId, title }: Item): WasmRow {
  const values: Value[] = [{ type: "Text", value: title }];
  const row = { id: rowId, values };
  Object.defineProperty(row, "valuesByColumn", { value: new Map([["title", values[0]!]]) });
  return row;
}
const transform = (row: WasmRow): Item => ({
  id: row.id,
  title: (row.values[0] as { type: "Text"; value: string }).value,
});

/**
 * The delta from `before` to `after` as the engine reports it. `moved` rows
 * are reported as updates even when their value is unchanged, then without it.
 */
function deltaBetween(
  before: readonly Item[],
  after: readonly Item[],
  moved: ReadonlySet<string>,
): RuntimeSubscriptionDelta {
  const old = new Map(before.map((item) => [item.id, item]));
  const kept = new Set(after.map((item) => item.id));
  const delta: RuntimeSubscriptionDelta = { added: [], removed: [], updated: [] };
  after.forEach((item, index) => {
    const change = { sourceId: item.id, occurrenceKey: occurrenceKey(item.id), index };
    const previous = old.get(item.id);
    if (!previous) delta.added.push({ ...change, row: wasmRow(item) });
    else if (previous.title !== item.title)
      delta.updated.push({ ...change, row: wasmRow(item) } as (typeof delta.updated)[number]);
    else if (moved.has(item.id)) delta.updated.push(change as (typeof delta.updated)[number]);
  });
  before.forEach((item, index) => {
    if (kept.has(item.id)) return;
    delta.removed.push({ sourceId: item.id, occurrenceKey: occurrenceKey(item.id), index });
  });
  return delta;
}

const items = (...ns: number[]): Item[] => ns.map((n) => ({ id: id(n), title: `r${n}` }));

/** Applies the delta with the manager and with both reducers of its output. */
function expectView(before: Item[], after: Item[], moved: Item[] = []): void {
  const manager = new SubscriptionManager<Item>();
  const opening = manager.handleDelta(
    { ...deltaBetween([], before, new Set()), reset: true },
    transform,
  );
  const reduced = applySubscriptionDelta<Item>([], opening);
  const adapter = [...opening.all!];
  const result = manager.handleDelta(
    deltaBetween(before, after, new Set(moved.map((item) => item.id))),
    transform,
  );
  expect(manager.all()).toEqual(after);
  expect(applySubscriptionDelta(reduced, { delta: result.delta })).toEqual(after);
  applyDelta(adapter, { delta: result.delta });
  expect(adapter).toEqual(after);
}

describe("rows placed by their final index", () => {
  it("refills a limited page after its first rows leave", () => {
    expectView(items(0, 1, 2, 3, 4, 5), items(4, 5, 6, 7, 8, 9));
  });

  it("refills a limited page after every other row leaves", () => {
    expectView(items(0, 1, 2, 3, 4, 5), items(1, 3, 5, 6, 7, 8));
  });

  it("moves the first two rows to the end", () => {
    expectView(items(0, 1, 2, 3, 4), items(2, 3, 4, 0, 1), items(0, 1));
  });

  it("inserts between rows that also changed", () => {
    const after = items(0, 9, 1, 8, 2);
    after[2]!.title = "edited";
    after[4]!.title = "edited";
    expectView(items(0, 1, 2), after);
  });

  it("empties a page and fills an empty one", () => {
    expectView(items(0, 1, 2), []);
    expectView([], items(0, 1, 2));
  });

  // 40 changes: past the size from which one merge replaces the splices.
  it("refills a long page whose removals and additions share indexes", () => {
    const range = (from: number, to: number) =>
      items(...Array.from({ length: to - from }, (_, n) => from + n));
    expectView(range(0, 50), range(20, 70));
  });

  it("shows a row once even when a delta names it twice", () => {
    for (const others of [0, 40]) {
      const manager = new SubscriptionManager<Item>();
      const before = items(0, 1, 2);
      manager.handleDelta({ ...deltaBetween([], before, new Set()), reset: true }, transform);
      const after = [
        ...items(...Array.from({ length: others }, (_, n) => 10 + n)),
        ...items(1, 2, 0),
      ];
      const delta = deltaBetween(before, after, new Set([id(0)]));
      delta.added.push({ ...delta.updated[0]!, row: wasmRow(items(0)[0]!) });
      manager.handleDelta(delta, transform);
      expect(manager.all()).toEqual(after);
    }
  });

  it("keeps the object of every row a delta did not report", () => {
    for (const leaving of [3, 40]) {
      const before = items(...Array.from({ length: 60 }, (_, n) => n));
      const after = [...before.slice(leaving), ...items(100, 101, 102)];
      const manager = new SubscriptionManager<Item>();
      manager.handleDelta({ ...deltaBetween([], before, new Set()), reset: true }, transform);
      const held = new Map(manager.all().map((item) => [item.id, item]));
      manager.handleDelta(deltaBetween(before, after, new Set()), transform);
      const kept = manager.all().filter((item) => held.has(item.id));
      expect(kept).toHaveLength(60 - leaving);
      for (const item of kept) expect(item).toBe(held.get(item.id));
    }
  });

  it("matches the described view after every delta of a random run", () => {
    let state = 17;
    const random = (n: number) => {
      state = (Math.imul(state, 1103515245) + 12345) & 0x7fffffff;
      return (state >>> 8) % n;
    };
    for (const size of [6, 60]) {
      const manager = new SubscriptionManager<Item>();
      const reduced: Item[] = [];
      const adapter: Item[] = [];
      let view: Item[] = [];
      let nextId = 0;
      for (let step = 0; step < 600; step++) {
        const after = [...view];
        const moved = new Set<string>();
        const changes = 1 + random(random(8) === 0 ? size : 8);
        for (let change = 0; change < changes; change++) {
          const at = random(after.length + 1);
          const kind = after.length === 0 || after.length < size / 2 ? 0 : random(4);
          if (kind === 0 || at === after.length) {
            after.splice(at, 0, ...items(nextId++));
          } else if (kind === 1) {
            after.splice(at, 1);
          } else if (kind === 2) {
            const [row] = after.splice(at, 1);
            after.splice(random(after.length + 1), 0, row!);
            moved.add(row!.id);
          } else {
            after[at] = { ...after[at]!, title: `s${step}.${change}` };
          }
        }
        after.length = Math.min(after.length, size);
        const result = manager.handleDelta(deltaBetween(view, after, moved), transform);
        expect(manager.all(), `size ${size}, step ${step}`).toEqual(after);
        applySubscriptionDelta(reduced, { delta: result.delta });
        expect(reduced, `size ${size}, step ${step}`).toEqual(after);
        // An adapter's rows are its own objects, merged in place.
        applyDelta(adapter, { ...result, all: structuredClone(result.all!) } as typeof result);
        expect(adapter, `size ${size}, step ${step}`).toEqual(after);
        view = after;
      }
    }
  });
});

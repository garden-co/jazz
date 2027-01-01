import { describe, expect, it } from "vitest";
import { reactive, toRaw } from "vue";
import { createStore, produce } from "solid-js/store";
import { applyDelta, reconcileArray } from "./reconcile-array.js";
import { SubscriptionManager, type SubscriptionDelta } from "./runtime/subscription-manager.js";
import type { WasmRow } from "./drivers/types.js";

type Item = { id: string; name: string; kids: { id: string; v: number }[] };

type DecodedRowDelta = Array<
  | { kind: 0; id: string; index: number; row: WasmRow }
  | { kind: 1; id: string; index: number }
  | { kind: 2; id: string; index: number; row?: WasmRow | null }
>;

function wasmRow(id: string, name: string, count: number): WasmRow {
  return {
    id,
    values: [
      { type: "Text", value: name },
      { type: "Integer", value: count },
    ],
  } as WasmRow;
}

function transform(row: WasmRow): Item {
  const name = (row.values[0] as { value: string }).value;
  const count = (row.values[1] as { value: number }).value;
  return {
    id: row.id,
    name,
    kids: Array.from({ length: (count % 3) + 1 }, (_, i) => ({
      id: `${row.id}-k${i}`,
      v: count + i,
    })),
  };
}

function feed(manager: SubscriptionManager<Item>, delta: DecodedRowDelta): SubscriptionDelta<Item> {
  return (
    manager as unknown as {
      handleDecodedDelta(
        delta: DecodedRowDelta,
        transform: (row: WasmRow) => Item,
      ): SubscriptionDelta<Item>;
    }
  ).handleDecodedDelta(delta, transform);
}

function initialRows(count: number): DecodedRowDelta {
  return Array.from({ length: count }, (_, i) => ({
    kind: 0 as const,
    id: `r${i}`,
    index: i,
    row: wasmRow(`r${i}`, "x", i),
  }));
}

function plain<T>(value: T): T {
  return JSON.parse(JSON.stringify(value));
}

/**
 * Drive a manager with random frames and apply each delta to a plain, a Vue
 * and a Solid target. Every target must equal the manager's result and keep
 * the identity of rows that stayed.
 */
function runRandomFrames(seed: number, bulk: boolean, wrap: "plain" | "vue" | "solid"): void {
  let state = seed;
  const rnd = (n: number) => {
    state = (state * 1103515245 + 12345) & 0x7fffffff;
    return (state >>> 8) % n;
  };
  const manager = new SubscriptionManager<Item>();
  let ids: string[] = [];
  let nextId = 0;
  const plainTarget: Item[] = [];
  const vueTarget = reactive<Item[]>([]) as Item[];
  const [store, setStore] = createStore<{ data: Item[] }>({ data: [] });
  const reference: Item[] = [];

  for (let step = 0; step < 150; step++) {
    const frame: DecodedRowDelta = [];
    const used = new Set<string>();
    let length = ids.length;
    for (let n = bulk ? 32 + rnd(40) : rnd(6); n > 0; n--) {
      const kind = length === 0 ? 0 : rnd(3);
      if (kind === 0) {
        const id = `r${nextId++}`;
        used.add(id);
        frame.push({ kind: 0, id, index: rnd(length + 2), row: wasmRow(id, `a${step}`, rnd(9)) });
        length++;
        continue;
      }
      const id = ids[rnd(ids.length)]!;
      if (used.has(id)) continue;
      used.add(id);
      if (kind === 1) {
        frame.push({ kind: 1, id, index: rnd(length) });
        length--;
      } else {
        const row = rnd(3) ? wasmRow(id, `u${step}`, rnd(9)) : null;
        frame.push({ kind: 2, id, index: rnd(length), row });
      }
    }
    // Distinct increasing indexes send the manager down its bulk path.
    if (bulk) frame.forEach((change, i) => (change.index = i * 2));

    const delta = feed(manager, frame);
    ids = delta.all!.map((item) => item.id);
    const target = wrap === "plain" ? plainTarget : wrap === "vue" ? vueTarget : store.data;
    const raw = (item: Item) => (wrap === "vue" ? toRaw(item) : item);
    const before = new Map(target.map((item) => [item.id, raw(item)]));

    if (wrap === "solid")
      setStore(
        "data",
        produce((current) => applyDelta(current, delta)),
      );
    else applyDelta(target, delta);
    reconcileArray(reference, delta.all!);

    expect(plain(target)).toEqual(plain(delta.all));
    expect(plain(target)).toEqual(plain(reference));
    for (const item of target) {
      const previous = before.get(item.id);
      if (previous) expect(raw(item)).toBe(previous);
    }
  }
}

describe("applyDelta on framework targets", () => {
  for (const wrap of ["plain", "vue", "solid"] as const) {
    for (const bulk of [false, true]) {
      it(`matches the manager's result on ${wrap} targets${bulk ? " for bulk frames" : ""}`, () => {
        for (let seed = 1; seed < (bulk ? 4 : 40); seed++) runRandomFrames(seed, bulk, wrap);
      }, 60_000);
    }
  }

  // A row on several branches is nested once per branch, each time with its
  // id. The steps add, change, reorder and take away such copies, and change
  // only the parent.
  it.each(["plain", "vue", "solid"] as const)("keeps every nested copy on %s targets", (wrap) => {
    type Kids = [id: string, v: number][];
    const frames: [name: string, kids: Kids][] = [
      [
        "a",
        [
          ["t", 1],
          ["u", 5],
        ],
      ],
      [
        "a",
        [
          ["t", 1],
          ["t", 2],
          ["u", 5],
        ],
      ],
      [
        "renamed",
        [
          ["t", 1],
          ["t", 2],
          ["u", 5],
        ],
      ],
      [
        "renamed",
        [
          ["t", 1],
          ["t", 3],
          ["u", 5],
        ],
      ],
      [
        "again",
        [
          ["u", 5],
          ["t", 0],
          ["t", 1],
          ["t", 3],
        ],
      ],
      [
        "again",
        [
          ["t", 3],
          ["u", 6],
        ],
      ],
      [
        "last",
        [
          ["t", 3],
          ["u", 6],
          ["t", 4],
        ],
      ],
      ["last", []],
    ];
    const vueTarget = reactive<Item[]>([]) as Item[];
    const [store, setStore] = createStore<{ data: Item[] }>({ data: [] });
    const target = wrap === "plain" ? [] : wrap === "vue" ? vueTarget : store.data;
    const manager = new SubscriptionManager<Item>();
    frames.forEach(([name, kids], step) => {
      const delta = (
        manager as unknown as {
          handleDecodedDelta(
            delta: DecodedRowDelta,
            transform: () => Item,
          ): SubscriptionDelta<Item>;
        }
      ).handleDecodedDelta(
        [{ kind: step === 0 ? 0 : 2, id: "p", index: 0, row: wasmRow("p", name, 0) }],
        () => ({ id: "p", name, kids: kids.map(([id, v]) => ({ id, v })) }),
      );
      const first = target[0]?.kids[0];
      if (wrap === "solid")
        setStore(
          "data",
          produce((current) => applyDelta(current, delta)),
        );
      else applyDelta(target, delta);
      expect(plain(target)).toEqual([{ id: "p", name, kids: kids.map(([id, v]) => ({ id, v })) }]);
      // A nested row that stays in place keeps its object.
      if (step === 2) expect(target[0]!.kids[0]).toBe(first);
    });
  });

  it("does not rewrite a Vue array once per insert when a frame inserts many rows", () => {
    const manager = new SubscriptionManager<Item>();
    const initial = feed(
      manager,
      Array.from({ length: 1000 }, (_, i) => ({
        kind: 0 as const,
        id: `r${i}`,
        index: i,
        row: wasmRow(`r${i}`, "x", i),
      })),
    );
    // Count index writes under Vue's proxy: every one of them triggers
    // Vue's effects, so this is the cost a Vue list pays for the frame.
    let writes = 0;
    const counted = new Proxy([...initial.all!], {
      set(target, key, value, receiver) {
        if (typeof key === "string" && key !== "length") writes++;
        return Reflect.set(target, key, value, receiver);
      },
    });
    const target = reactive(counted) as Item[];

    const inserts = feed(
      manager,
      Array.from({ length: 50 }, (_, i) => ({
        kind: 0 as const,
        id: `n${i}`,
        index: i * 20,
        row: wasmRow(`n${i}`, "y", i),
      })),
    );
    applyDelta(target, inserts);

    expect(plain(target)).toEqual(plain(inserts.all));
    // One splice per insert would shift the rows after it every time
    // (about 25,000 writes here); one reconcile writes each index at most once.
    expect(writes).toBeLessThanOrEqual(inserts.all!.length);
  });

  it("stops splicing a Vue array once removals turn later updates into moves", () => {
    const manager = new SubscriptionManager<Item>();
    const initial = feed(manager, initialRows(1000));
    let writes = 0;
    const counted = new Proxy([...initial.all!], {
      set(target, key, value, receiver) {
        if (typeof key === "string" && key !== "length") writes++;
        return Reflect.set(target, key, value, receiver);
      },
    });
    const target = reactive(counted) as Item[];

    // Eight removals at the front pass the pre-check, but they shift every
    // later row, so each following update is really a move.
    const frame: DecodedRowDelta = Array.from({ length: 8 }, (_, i) => ({
      kind: 1 as const,
      id: `r${i}`,
      index: 0,
    }));
    for (let j = 8; j < 108; j++) frame.push({ kind: 2, id: `r${j}`, index: j, row: null });
    const delta = feed(manager, frame);
    applyDelta(target, delta);

    expect(plain(target)).toEqual(plain(delta.all));
    // Splicing every move would shift the whole list each time (about
    // 200,000 writes); stopping at the cap costs at most eight splices plus
    // one reconcile.
    expect(writes).toBeLessThanOrEqual(10 * 1000);
  });

  it("keeps many in-place updates row by row without a full reconcile", () => {
    const manager = new SubscriptionManager<Item>();
    const initial = feed(manager, initialRows(1000));
    const enumerated = new Set<string>();
    const target = initial.all!.map(
      (item) =>
        new Proxy(item, {
          ownKeys(row) {
            enumerated.add(row.id);
            return Reflect.ownKeys(row);
          },
        }),
    );

    const updated = Array.from({ length: 200 }, (_, i) => i * 5);
    const delta = feed(
      manager,
      updated.map((j) => ({
        kind: 2 as const,
        id: `r${j}`,
        index: j,
        row: wasmRow(`r${j}`, "z", j + 1),
      })),
    );
    applyDelta(target, delta);
    const touched = [...enumerated].sort();

    expect(plain(target)).toEqual(plain(delta.all));
    // A full reconcile would deep-merge, and so enumerate, all 1000 rows.
    expect(touched).toEqual(updated.map((j) => `r${j}`).sort());
  });
});

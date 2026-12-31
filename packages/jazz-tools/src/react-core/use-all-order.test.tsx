/** What React shows once one delta removes, adds and moves several rows. */
import { act, cleanup, render } from "@testing-library/react";
import { afterEach, expect, it } from "vitest";
import type { RuntimeSubscriptionDelta, Value, WasmRow } from "../drivers/types.js";
import type { DbDeltaSubscriptionCallbacks, QueryBuilder } from "../runtime/db.js";
import { SubscriptionManager } from "../runtime/subscription-manager.js";
import { attachSubscriptionStore } from "../subscription-store-internal.js";
import { SubscriptionsOrchestrator } from "../subscriptions-orchestrator.js";
import { JazzClientProvider } from "./provider.js";
import { useAll } from "./use-all.js";

type Note = { id: string; title: string };

const change = (n: number, index: number) => {
  const id = `00000000-0000-4000-8000-${n.toString(16).padStart(12, "0")}`;
  const values: Value[] = [{ type: "Text", value: `n${n}` }];
  const row: WasmRow = { id, values };
  const bytes = id
    .replaceAll("-", "")
    .match(/../g)!
    .map((hex) => Number.parseInt(hex, 16));
  const occurrenceKey = Uint8Array.from([2, ...bytes, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
  return { sourceId: id, occurrenceKey, index, row };
};
const transform = (row: WasmRow): Note => ({
  id: row.id,
  title: (row.values[0] as { type: "Text"; value: string }).value,
});

afterEach(cleanup);

it("useAll shows the rows in order and keeps the object of each unchanged one", () => {
  let callbacks: DbDeltaSubscriptionCallbacks<Note> | undefined;
  const db = {
    getAuthState: () => ({ authMode: "device-account" as const, session: null }),
    onAuthChanged: () => () => {},
    subscribeDelta: (_query: unknown, given: DbDeltaSubscriptionCallbacks<Note>) => {
      callbacks = given;
      return () => {};
    },
  };
  const orchestrator = new SubscriptionsOrchestrator({ appId: "react-order" }, db as never);
  const client = attachSubscriptionStore(
    { db, session: null, shutdown: async () => {} },
    orchestrator,
  );
  const query = {
    _table: "notes",
    _schema: {},
    _build: () => JSON.stringify({ table: "notes", conditions: [], includes: {}, orderBy: [] }),
  } as unknown as QueryBuilder<Note>;
  let data: Note[] = [];
  function List() {
    data = useAll(query).data ?? [];
    return <span>{data.map((note) => note.title).join(" ")}</span>;
  }
  const { container } = render(
    <JazzClientProvider client={client as never}>
      <List />
    </JazzClientProvider>,
  );

  const manager = new SubscriptionManager<Note>();
  const deliver = (delta: Partial<RuntimeSubscriptionDelta>) =>
    act(() =>
      callbacks!.onDelta(
        manager.handleDelta({ added: [], updated: [], removed: [], ...delta }, transform),
      ),
    );
  deliver({ reset: true, added: [0, 1, 2, 3, 4, 5].map((n) => change(n, n)) });
  expect(container.textContent).toBe("n0 n1 n2 n3 n4 n5");
  const [, , , , fourth, fifth] = data;

  // The first four rows are deleted; four others refill the page.
  deliver({
    removed: [0, 1, 2, 3].map((n) => change(n, n)),
    added: [6, 7, 8, 9].map((n) => change(n, n - 4)),
  });
  expect(container.textContent).toBe("n4 n5 n6 n7 n8 n9");
  expect(data[0]).toBe(fourth);
  expect(data[1]).toBe(fifth);

  // The first two rows move to the end.
  deliver({ updated: [change(4, 4), change(5, 5)] });
  expect(container.textContent).toBe("n6 n7 n8 n9 n4 n5");
});

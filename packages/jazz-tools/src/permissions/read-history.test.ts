/**
 * `readHistory` (SPEC 7.6) in the DSL: each form compiles to the
 * `jazz.permissions.json` text the Rust writer prints, the engine loads it,
 * and the forms deploy refuses are refused here or there with a clear error.
 */
import { describe, expect, it } from "vitest";
import * as s from "../schema-builders.js";
import { readableSchema } from "../schema-dsl/define-schema.js";
import { readablePermissions } from "./dsl.js";

const schema = s.defineSchema({
  docs: s.table({ title: s.string(), ownerId: s.uuid(), role: s.enum("admin", "member") }),
  notes: s.table({ body: s.string(), now: s.boolean() }),
});
const {
  definePermissions,
  session,
  anyOf,
  allOf,
  not,
  eq,
  exists,
  hasCurrentAccess,
  hasHistoricalAccess,
} = schema;

const mine = { ownerId: session.user };
const admin = { role: "admin" } as const;

/** The `readHistory` of `docs` that `rule` compiles to. */
function compiled(rule: unknown): unknown {
  const permissions = definePermissions({
    docs: { read: mine, readHistory: rule as never },
    notes: {},
  });
  return readablePermissions(permissions)!.tables.docs!.readHistory;
}

async function engine(permissions: unknown) {
  const napi = (await import("jazz-napi")) as unknown as {
    loadAppArtifact(
      app: string,
      permissions: string,
    ): { deployment: { permissions: unknown }; warnings?: string[] };
  };
  const app = JSON.stringify({ format: 1, ...readableSchema(schema)! });
  return napi.loadAppArtifact(app, JSON.stringify(readablePermissions(permissions)));
}

describe("readHistory", () => {
  it("compiles each form to the permissions file's text", () => {
    expect(compiled(true)).toBe("true");
    expect(compiled(false)).toBe("false");
    expect(compiled(hasCurrentAccess())).toBe("hasCurrentAccess()");
    expect(compiled(allOf(hasCurrentAccess(), hasHistoricalAccess()))).toEqual({
      allOf: ["hasCurrentAccess()", "hasHistoricalAccess()"],
    });
    expect(compiled(admin)).toBe("role = 'admin'");
    expect(compiled({ now: admin })).toBe("role = 'admin'");
    expect(compiled({ now: admin, past: admin })).toEqual({
      allOf: ["role = 'admin'", "past(role = 'admin')"],
    });
    expect(compiled(anyOf(hasCurrentAccess(), { now: admin, past: admin }))).toEqual({
      anyOf: ["hasCurrentAccess()", { allOf: ["role = 'admin'", "past(role = 'admin')"] }],
    });
    // A function of the row, like any rule, and in `now` / `past`.
    expect(compiled(() => ({ now: (doc: any) => eq(doc.ownerId, session.user) }))).toBe(
      "ownerId = session.user",
    );
  });

  it("leaves readHistory out of the file when the table leaves it out", () => {
    const permissions = definePermissions({ docs: { read: mine }, notes: {} });
    expect(readablePermissions(permissions)!.tables.docs).toEqual({
      read: "ownerId = session.user",
    });
  });

  it("puts readHistory after read, as the Rust writer does", () => {
    const permissions = definePermissions({
      docs: { delete: mine, readHistory: hasCurrentAccess(), read: mine },
      notes: {},
    });
    expect(Object.keys(readablePermissions(permissions)!.tables.docs!)).toEqual([
      "read",
      "readHistory",
      "delete",
    ]);
  });

  it("loads in the engine", async () => {
    for (const rule of [
      true,
      false,
      hasCurrentAccess(),
      allOf(hasCurrentAccess(), hasHistoricalAccess()),
      { now: admin, past: admin },
      anyOf(hasCurrentAccess(), { now: admin, past: admin }),
    ]) {
      const permissions = definePermissions({
        docs: { read: mine, readHistory: rule as never },
        notes: {},
      });
      await expect(engine(permissions)).resolves.toBeDefined();
    }
  });

  it("is refused by deploy when it can pass without a current check", async () => {
    for (const rule of [
      { past: admin },
      hasHistoricalAccess(),
      anyOf(hasCurrentAccess(), hasHistoricalAccess()),
      { now: true, past: admin },
    ]) {
      const permissions = definePermissions({
        docs: { read: mine, readHistory: rule as never },
        notes: {},
      });
      await expect(engine(permissions)).rejects.toThrow(/current access/);
    }
  });

  it("refuses the helpers outside readHistory, under not and inside past", () => {
    const refuse = (rules: Record<string, unknown>, message: RegExp) =>
      expect(() => definePermissions({ docs: rules, notes: {} } as never)).toThrow(message);
    refuse({ read: hasCurrentAccess() }, /only belongs in a table's `readHistory` rule/);
    refuse(
      { delete: anyOf(mine, hasHistoricalAccess()) },
      /only belongs in a table's `readHistory` rule/,
    );
    refuse(
      { read: mine, readHistory: exists.docs(hasCurrentAccess() as never) },
      /only belongs in a table's `readHistory` rule/,
    );
    refuse({ read: mine, readHistory: not(hasCurrentAccess() as never) }, /`not` around/);
    refuse(
      { read: mine, readHistory: { now: mine, past: hasCurrentAccess() } },
      /can't be inside `past`/,
    );
    refuse(
      { read: mine, readHistory: { now: mine, past: { now: mine } } },
      /can't be inside `past`/,
    );
    refuse({ read: mine, readHistory: {} }, /readHistory: \{\} is ambiguous/);
    refuse({ readHistory2: true }, /unknown rule key "readHistory2": use read, readHistory/);
  });

  it("keeps `now` and `past` as column names outside readHistory", () => {
    const permissions = definePermissions({
      docs: {},
      notes: {
        read: { now: true },
        readHistory: (note) => allOf(hasCurrentAccess(), eq(note.now, true)),
      },
    });
    expect(readablePermissions(permissions)!.tables.notes).toEqual({
      read: "now = true",
      readHistory: { allOf: ["hasCurrentAccess()", "now = true"] },
    });
  });

  it("refuses { now, past } as ambiguous on a table with a `now` or `past` column", () => {
    expect(() =>
      definePermissions({ docs: {}, notes: { read: true, readHistory: { now: true } } }),
    ).toThrow(/ambiguous on notes, which has a `now` column/);
  });

  it("reads a `now` / `past` column inside the form's `now` or `past`", () => {
    const permissions = definePermissions({
      docs: {},
      notes: { read: true, readHistory: { now: { now: true }, past: { now: false } } },
    });
    expect(readablePermissions(permissions)!.tables.notes!.readHistory).toEqual({
      allOf: ["now = true", "past(now = false)"],
    });
    // As the printer writes a lone condition on the column next to a helper.
    const printed = definePermissions({
      docs: {},
      notes: { read: true, readHistory: allOf(hasCurrentAccess(), { now: { now: true } }) },
    });
    expect(readablePermissions(printed)!.tables.notes!.readHistory).toEqual({
      allOf: ["hasCurrentAccess()", "now = true"],
    });
    // Keys that are not all columns are still a nested form, and refused.
    expect(() =>
      definePermissions({
        docs: {},
        notes: { read: true, readHistory: { now: { now: true, past: true } } as never },
      }),
    ).toThrow(/can't be inside `now`/);
    expect(() =>
      definePermissions({
        docs: {},
        notes: { read: true, readHistory: { now: {}, past: { past: true } } as never },
      }),
    ).toThrow(/can't be inside `past`/);
  });
});

import { describe, expect, it } from "vitest";
import * as s from "../schema-builders.js";
import { readablePermissions } from "./dsl.js";

const schema = s.defineSchema({
  statuses: s.table({ owner: s.string(), place: s.string() }),
  optOuts: s.table({ owner: s.string() }),
  notes: s.table({ title: s.string() }),
  grants: s.table({ noteId: s.uuid(), user: s.string() }),
  blocks: s.table({ noteId: s.uuid(), user: s.string() }),
});
const { definePermissions, exists, anyOf, allOf, not, session } = schema;

describe("not exists", () => {
  it("renders a row readable unless a matching row exists", () => {
    const permissions = readablePermissions(
      definePermissions({
        statuses: {
          read: (status) =>
            anyOf(
              { owner: session.identity.subject },
              not(exists.optOuts({ owner: status.owner })),
            ),
        },
        optOuts: { read: { owner: session.identity.subject } },
        notes: {
          read: (note) =>
            allOf(
              exists.grants({ noteId: note.id, user: session.identity.subject }),
              not(exists.blocks({ noteId: note.id, user: session.identity.subject })),
            ),
        },
        grants: { read: true },
        blocks: { read: false },
      }),
    ) as { tables: Record<string, { read: unknown }> };
    expect(permissions.tables.statuses!.read).toEqual({
      anyOf: ["owner = session.identity.subject", "not exists optOuts(owner = this.owner)"],
    });
    expect(permissions.tables.notes!.read).toEqual({
      allOf: [
        "exists grants(noteId = this.id, user = session.identity.subject)",
        "not exists blocks(noteId = this.id, user = session.identity.subject)",
      ],
    });
  });
});

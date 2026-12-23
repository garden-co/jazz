/**
 * The JSON → TS printer: `jazz.app.json` + `jazz.permissions.json` → the
 * alpha.66 sources (`schema.ts` with `s.defineSchema` and `definePermissions`,
 * and `migrations/` when the app has history). Used by `jazz-tools print-ts`
 * and the parity test.
 */
import type { AppJson, PermissionsJson } from "./app-json.js";
import { printPermissions, type Unsupported } from "./permissions.js";
import { isMergeFnVersion, printTables } from "./schema.js";

export type { AppJson, PermissionsJson } from "./app-json.js";
export type { Unsupported } from "./permissions.js";
export { printPermissions } from "./permissions.js";
export { formatTs, layout } from "./format.js";

export interface PrintOptions {
  /** Comment lines at the top of `schema.ts`. */
  header?: string;
  /** Print the permissions into a separate `permissions.ts`. */
  separatePermissions?: boolean;
}

export interface PrintedApp {
  /** Relative path → contents (unformatted: run `formatTs`). */
  files: Record<string, string>;
  /** What the DSL can't express, by JSON path: callers refuse when non-empty. */
  unsupported: Unsupported[];
}

export class PrintRefusal extends Error {
  constructor(readonly unsupported: Unsupported[]) {
    super(
      `the TS DSL can't express ${unsupported.length === 1 ? "this" : "these"} yet:\n` +
        unsupported.map((u) => `  ${u.path}: ${u.text}\n    ${u.reason}`).join("\n"),
    );
  }
}

export function printSchemaTs(
  app: AppJson,
  permissions: PermissionsJson,
  options: PrintOptions = {},
): PrintedApp {
  const unsupported: Unsupported[] = [];
  const tables = printTables(app.tables, {
    path: "tables",
    unsupported,
    transforms: app.transforms,
  });
  let schemaOptions = "";
  for (const [key, value] of Object.entries(app.encryption ?? {})) {
    if (key === "allowAccountReset" && typeof value === "boolean") {
      schemaOptions = `, { encryption: { allowAccountReset: ${value} } }`;
    } else if (key === "systemPolicies" && isVersion(value)) {
      // Recorded in the current version's snapshot sidecar (printMigrations), not in schema.ts.
    } else {
      unsupported.push({
        path: `encryption.${key}`,
        text: JSON.stringify(value),
        reason:
          key === "allowAccountReset"
            ? "allowAccountReset must be a boolean"
            : key === "systemPolicies"
              ? "systemPolicies must be a positive integer"
              : "Printing this app-wide encryption setting is not supported yet",
      });
    }
  }
  // Like a column's `mergeFn`, the default version 1 is never written back.
  if (app.defaultMergeFn !== undefined && app.defaultMergeFn !== 1) {
    unsupported.push({
      path: "defaultMergeFn",
      text: JSON.stringify(app.defaultMergeFn),
      reason: isMergeFnVersion(app.defaultMergeFn)
        ? "the TS DSL can't declare a default merge-function version other than 1 yet, so it would be lost"
        : "a merge-function version must be an integer from 1",
    });
  }
  // Transforms are spelt on the columns that use them: one no column uses would be lost.
  const used = new Set(
    JSON.stringify(app.tables)
      .match(/"transform":"[^"]*"/g)
      ?.map((m) => m.slice(13, -1)),
  );
  for (const name of Object.keys(app.transforms ?? {})) {
    if (!used.has(name))
      unsupported.push({
        path: `transforms.${name}`,
        text: name,
        reason: "a transform no column uses",
      });
  }
  const printed = printPermissions(app, permissions);
  unsupported.push(
    ...printed.unsupported.map((u) => ({
      ...u,
      path: `jazz.permissions.json: ${u.path}`,
    })),
  );
  const header = options.header ? `${options.header.trimEnd()}\n` : "";
  const schemaTs = `${header}import { schema as s } from "jazz-tools";\n\nexport const schema = s.defineSchema(${tables}${schemaOptions});\n`;
  const files: Record<string, string> = {};
  if (options.separatePermissions) {
    files["schema.ts"] = schemaTs;
    files["permissions.ts"] =
      `import type { schema as s } from "jazz-tools";\nimport { schema } from "./schema";\n\n${printed.code}`;
  } else {
    files["schema.ts"] = `${schemaTs}\n${printed.code}`;
  }
  return { files, unsupported };
}

/** A system tables or system policies version: a positive integer. */
export function isVersion(value: unknown): value is number {
  return typeof value === "number" && Number.isInteger(value) && value >= 1;
}

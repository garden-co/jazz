import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { loadModule } from "./schema-loader.js";

const DONE = "exports.done = () => jazz.schema.boolean();";
const HELPERS = {
  "an ES module": [
    "shared.mjs",
    'import { schema as s } from "jazz-tools"; export const done = () => s.boolean();',
  ],
  "a dynamic import": [
    "shared.mjs",
    'const { schema: s } = await import("jazz-tools"); export const done = () => s.boolean();',
  ],
  "a CommonJS module": ["shared.cjs", `const jazz = require("jazz-tools"); ${DONE}`],
  // What tsc compiles `import { schema } from "jazz-tools"` to.
  "a compiled CommonJS module": [
    "shared.js",
    '"use strict"; Object.defineProperty(exports, "__esModule", { value: true }); exports.done = void 0; ' +
      'const jazz_tools_1 = require("jazz-tools"); const done = () => jazz_tools_1.schema.boolean(); exports.done = done;',
  ],
  "a CommonJS TypeScript module": [
    "shared.cts",
    'import jazz = require("jazz-tools"); export const done = () => jazz.schema.boolean();',
  ],
} as const;

describe("loadModule", () => {
  let dir: string;
  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), "jazz-schema-loader-test-"));
  });
  afterEach(() => rm(dir, { force: true, recursive: true }));

  it.each(Object.entries(HELPERS))(
    "loads a schema that shares columns through %s",
    async (_, [file, text]) => {
      await writeFile(join(dir, file), text);
      await writeFile(
        join(dir, "schema.ts"),
        `import { schema as s } from "jazz-tools";
import { done } from "./${file}";
export const schema = s.defineSchema({ todos: s.table({ title: s.string(), done: done() }) });
export const permissions = schema.definePermissions({ todos: {} });
export const sameCopy = done() instanceof s.boolean().constructor;
`,
      );
      const { permissions, sameCopy } = await loadModule(join(dir, "schema.ts"));
      expect(permissions).toBeDefined();
      expect(sameCopy).toBe(true);
    },
  );
});

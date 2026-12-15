import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it } from "vitest";
import { generateForDir, loadAppFiles } from "./codegen-napi.js";

// An app on system policies newer than this Jazz derives is unsupported,
// not wrong: the loader and `generate` refuse it with their own
// `error.code`, which callers tell from a malformed file without reading the
// message.

const CODE = "JAZZ_UNSUPPORTED_SYSTEM_POLICIES";

function app(systemPolicies: unknown): string {
  return JSON.stringify({
    $schema: "https://jazz.tools/schemas/jazz.app.v1.json",
    tables: {
      rooms: {
        columns: { name: "bytes" },
        encryption: { space: "id", scope: "rooms", columns: { name: "string" } },
      },
    },
    encryption: { systemPolicies },
  });
}

const PERMISSIONS = JSON.stringify({
  $schema: "https://jazz.tools/schemas/jazz.permissions.v1.json",
  tables: {
    rooms: {
      read: "exists __e2ee_members(scopeId = table_id('rooms'), identifier = this.id, accountId = session.user)",
    },
  },
});

const dirs: string[] = [];
afterEach(async () => {
  await Promise.all(dirs.splice(0).map((dir) => rm(dir, { recursive: true, force: true })));
});

it("refuses system policies newer than this Jazz with their own code, and a non-version as invalid", async () => {
  const napi = (await import("jazz-napi")) as unknown as { latestSystemPolicies(): number };
  const newer = napi.latestSystemPolicies() + 1;
  await expect(loadAppFiles(app(newer), PERMISSIONS)).rejects.toMatchObject({ code: CODE });

  const invalid = await loadAppFiles(app(0), PERMISSIONS).then(
    () => undefined,
    (error: { code?: string }) => error,
  );
  expect(invalid).toBeDefined();
  expect(invalid?.code).not.toBe(CODE);

  // `jazz-tools generate` on a JSON app's directory.
  const dir = await mkdtemp(join(tmpdir(), "jazz-unsupported-policies-"));
  dirs.push(dir);
  await writeFile(join(dir, "jazz.app.json"), app(newer));
  await writeFile(join(dir, "jazz.permissions.json"), PERMISSIONS);
  await expect(generateForDir(dir, { lang: ["ts"] })).rejects.toMatchObject({ code: CODE });
});

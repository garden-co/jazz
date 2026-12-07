// The handover driver as it runs in a Sandbox: bundled with the pinned
// `@vercel/sandbox` (scripts/bundle-handover-driver.mjs), alone in an empty
// directory, under plain Node (the Sandbox image's Node 24; @vercel/sandbox
// 4.1 and later fail to load there, jazz#6368).
import { execFile } from "node:child_process";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { describe, expect, it } from "vitest";
import {
  DRIVER_SANDBOX_SDK_VERSION,
  bundleHandoverDriver,
} from "../../scripts/bundle-handover-driver.mjs";

const run = promisify(execFile);

describe("vercel() handover driver bundle", () => {
  it("loads in plain Node with nothing installed next to it, with the pinned @vercel/sandbox", async () => {
    const { source, id, sdkVersion } = await bundleHandoverDriver();
    expect(sdkVersion).toBe("3.9.1");
    expect(DRIVER_SANDBOX_SDK_VERSION).toBe("3.9.1");
    // The licences of what it bundles go along with it.
    const notices = source.slice(source.indexOf("/*! Bundled third-party code and its licences:"));
    expect(notices).toContain("@vercel/sandbox@3.9.1 (Apache-2.0)");
    expect(notices).toContain("Apache License");
    expect(notices).toMatch(/undici@\S+ \(MIT\)/);
    // Its name is its content's.
    expect(id).toMatch(/^driver-[0-9a-f]{16}\.js$/);
    const dir = mkdtempSync(join(tmpdir(), "jazz-driver-bundle-"));
    const file = join(dir, id);
    writeFileSync(file, source);
    const { stdout } = await run(process.execPath, [file, "check"], {
      cwd: dir,
    });
    expect(JSON.parse(stdout)).toEqual({
      driverFormat: 1,
      sandboxSdk: "3.9.1",
      sdkLoaded: true,
      node: process.version,
    });
    // Anything else is refused, saying how it's run.
    const refused = await run(process.execPath, [file, "nonsense"], {
      cwd: dir,
    }).catch((error: { code: number; stderr: string }) => error);
    expect(refused).toMatchObject({ code: 2 });
    expect((refused as { stderr: string }).stderr).toContain(
      "usage: <driver> drive <config.json> | check",
    );
  }, 60_000);
});

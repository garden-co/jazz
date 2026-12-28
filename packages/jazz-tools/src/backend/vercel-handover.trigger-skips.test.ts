// When the store leaves a core's handover driver alone: rotation off, a driver
// already running, or its session done.
import { describe, expect, it } from "vitest";
import {
  BASE,
  box,
  busyOldCore,
  closeServersAfterEach,
  open,
  sleep,
  triggers,
} from "./fixtures/vercel-handover-follow.js";

closeServersAfterEach();

describe("vercel() store triggering a handover", () => {
  it("triggers nothing with rotateAfterMs: 0", async () => {
    expect(triggers(await busyOldCore({ rotateAfterMs: 0 }))).toEqual([]);
  }, 60_000);

  it("never starts a second driver while one runs, nor one whose session is done", async () => {
    for (const [stdout, expected] of [
      ["files ok\ndriver running\n", ["run jazz-trigger-handover"]],
      [
        `files ok\ndriver idle\nstate ${JSON.stringify({ phase: "retired", detail: "" })}\n`,
        ["run jazz-trigger-handover"],
      ],
      [
        `files ok\ndriver idle\nstate ${JSON.stringify({ phase: "backoff", detail: "" })}\n`,
        ["run jazz-trigger-handover", "run jazz-start-driver"],
      ],
    ] as const) {
      const base = await box();
      base.trigger = stdout;
      base.startedAt = new Date(Date.now() - 21 * 60 * 60_000);
      const { core } = await open(new Map([[BASE, base]]), {});
      try {
        await sleep(11_000);
        await core.handle("GET", "/health", [], new Uint8Array());
        await sleep(1_000);
        expect(triggers(base)).toEqual(expected);
        // Files in place: nothing written.
        expect(base.touched.filter((t) => t === "write")).toEqual([]);
      } finally {
        await core.close();
      }
    }
  }, 60_000);
});

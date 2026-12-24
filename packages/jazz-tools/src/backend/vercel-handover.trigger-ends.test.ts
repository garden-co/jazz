// When the store stops triggering a session's handover driver, and how a cold
// instance's first request triggers one.
import { describe, expect, it } from "vitest";
import {
  BASE,
  box,
  closeServersAfterEach,
  open,
  sleep,
  triggers,
} from "./fixtures/vercel-handover-follow.js";
import { DEFAULT_ROTATE_AFTER_MS, formatDuration } from "./vercel-store.js";

closeServersAfterEach();

describe("vercel() store triggering a handover", () => {
  it("stops triggering a session once it saw that session's driver finish", async () => {
    const base = await box();
    base.trigger = `files ok\ndriver idle\nstate ${JSON.stringify({ phase: "gave-up", detail: "" })}\n`;
    base.startedAt = new Date(Date.now() - 21 * 60 * 60_000);
    const { core } = await open(new Map([[BASE, base]]), {});
    try {
      await sleep(11_000);
      await core.handle("GET", "/health", [], new Uint8Array());
      // Past the next keepalive tick and the 30 s between triggers.
      await sleep(31_000);
      await core.handle("GET", "/health", [], new Uint8Array());
      await sleep(1_000);
      expect(triggers(base)).toEqual(["run jazz-trigger-handover"]);
    } finally {
      await core.close();
    }
  }, 60_000);

  it("triggers a due handover from a cold instance's first request, keeping the function alive only for the trigger", async () => {
    // As Vercel's runtime provides it to @vercel/functions' waitUntil.
    const kept: Promise<unknown>[] = [];
    const context = Symbol.for("@vercel/request-context");
    const global = globalThis as Record<symbol, unknown>;
    global[context] = {
      get: () => ({ waitUntil: (p: Promise<unknown>) => kept.push(p) }),
    };
    const base = await box();
    base.startedAt = new Date(Date.now() - 21 * 60 * 60_000);
    const { core } = await open(new Map([[BASE, base]]), {});
    try {
      // The first request's wake (a cold instance finds the core running)
      // triggers it at once, not a later check or the keepalive's tick
      // (30 s): a function that is frozen right after one request still
      // started the handover.
      await sleep(1_000);
      expect(triggers(base)).toEqual(["run jazz-trigger-handover", "run jazz-start-driver"]);
      expect(kept).toHaveLength(1);
      // The trigger settles on its own: nothing waits for the handover.
      await kept[0];
      // The function's token goes to the driver with the trigger.
      expect(base.env.at(0)?.JAZZ_DRIVER_TOKEN).toContain('"token":');
    } finally {
      delete global[context];
      await core.close();
    }
  }, 30_000);

  it("says when a core hands over in the unit that reads best", () => {
    expect(formatDuration(DEFAULT_ROTATE_AFTER_MS)).toBe("20 h");
    expect(formatDuration(90_000)).toBe("1.5 min");
    expect(formatDuration(30_000)).toBe("30 s");
    expect(formatDuration(1)).toBe("1 ms");
  });
});

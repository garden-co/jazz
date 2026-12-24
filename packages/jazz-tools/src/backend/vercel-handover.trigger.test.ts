// When the store triggers a core's handover driver: from a busy core, and from
// the keepalive alone.
import { describe, expect, it } from "vitest";
import {
  BASE,
  box,
  busyOldCore,
  closeServersAfterEach,
  DRIVER,
  open,
  sleep,
  triggers,
} from "./fixtures/vercel-handover-follow.js";
import { DEFAULT_ROTATE_AFTER_MS } from "./vercel-store.js";

closeServersAfterEach();

describe("vercel() store triggering a handover", () => {
  it("triggers a busy core's handover driver by default once its session is 20 hours old", async () => {
    // Older deployments follow it through the base's forwarder.
    expect(DEFAULT_ROTATE_AFTER_MS).toBe(20 * 60 * 60_000);
    const base = await busyOldCore({});
    // At the wake, then at most once per 30 s per instance (here the
    // keepalive's tick): it writes the driver and its config, and starts it,
    // since the fake reports neither.
    expect(triggers(base)).toEqual([
      "run jazz-trigger-handover",
      "run jazz-start-driver",
      "run jazz-trigger-handover",
      "run jazz-start-driver",
    ]);
    const config = JSON.parse(
      base.files.get(`/tmp/jazz-driver/config-${base.startedAt.getTime()}.json`)!.toString("utf8"),
    );
    expect(config).toMatchObject({
      format: 1,
      base: BASE,
      sourceName: BASE,
      session: base.startedAt.getTime(),
      region: "iad1",
    });
    // The base forwards once retired, so its driver can install that core.
    expect(Object.keys(config.forwarder)).toEqual(["installInactive", "installActive", "start"]);
    expect(base.files.get("/tmp/jazz-driver/driver-test.js")!.toString("utf8")).toBe(DRIVER.source);
  }, 60_000);

  it("triggers a handover that comes due later from the keepalive, without any request", async () => {
    const base = await box();
    // Not due at the wake; due by the keepalive's first tick (30 s).
    base.startedAt = new Date(Date.now() - DEFAULT_ROTATE_AFTER_MS + 5_000);
    const { core } = await open(new Map([[BASE, base]]), {});
    try {
      await sleep(31_000);
      expect(triggers(base)).toEqual(["run jazz-trigger-handover", "run jazz-start-driver"]);
    } finally {
      await core.close();
    }
  }, 60_000);
});

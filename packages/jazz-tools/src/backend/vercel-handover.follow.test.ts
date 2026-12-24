// How the store's other function instances follow a handover another
// instance committed: within about a second, without ever touching the
// retired source (any command or file read resumes a stopped Sandbox, which
// would leave it running next to its successor), and without starting a
// core on a Drive a handover holds.
import { describe, expect, it } from "vitest";
import {
  BASE,
  box,
  closeServersAfterEach,
  deletedDrives,
  G1,
  open,
  sleep,
  TRUST,
} from "./fixtures/vercel-handover-follow.js";
import {
  FENCE_FILE,
  FENCE_STALE_MS,
  GENERATION_TAG,
  LIVE_TAG,
  MOVED_FILE,
} from "./vercel-handover.js";

closeServersAfterEach();

describe("vercel() store following a handover", () => {
  it("reaches the successor once the base names it, never touching the retired source", async () => {
    const base = await box();
    const g1 = await box();
    const boxes = new Map([[BASE, base]]);
    const { core, reached } = await open(boxes);
    try {
      // Another instance hands over: the source's core stops, the base names
      // the successor, and the source is retired and stopped.
      boxes.set(G1, g1);
      base.port.up = false;
      base.tags = { [LIVE_TAG]: G1, [GENERATION_TAG]: "1" };
      base.files.set(MOVED_FILE, Buffer.from(`${G1}\n`));
      base.status = "stopped";
      const touchedBefore = base.touched.length;
      const t0 = performance.now();
      await core.handle("GET", "/health", [], new Uint8Array());
      expect(performance.now() - t0).toBeLessThan(3_000);
      expect(reached.at(-1)).toBe(g1.port.url);
      expect(base.touched.slice(touchedBefore)).toEqual([]);
      expect(base.status).toBe("stopped");
    } finally {
      await core.close();
    }
  }, 30_000);

  it("follows a commit made while it waits on a source being cut over, starting no core there", async () => {
    const base = await box();
    const g1 = await box();
    const boxes = new Map([[BASE, base]]);
    const { core, reached } = await open(boxes);
    try {
      // The cutover: the source is fenced and its core stopped, still running.
      base.port.up = false;
      base.files.set(FENCE_FILE, Buffer.from(JSON.stringify({ attempt: "a", since: Date.now() })));
      // The commit comes 1.5 s later; then the source is retired and stops.
      setTimeout(() => {
        boxes.set(G1, g1);
        base.tags = { [LIVE_TAG]: G1, [GENERATION_TAG]: "1" };
      }, 1_500);
      setTimeout(() => {
        base.files.set(MOVED_FILE, Buffer.from(`${G1}\n`));
        base.status = "stopped";
      }, 2_500);
      const t0 = performance.now();
      await core.handle("GET", "/health", [], new Uint8Array());
      // Within about a second of the commit, not when the source stops.
      expect(performance.now() - t0).toBeLessThan(3_500);
      expect(reached.at(-1)).toBe(g1.port.url);
      // No start ran on the fenced source, and nothing resumed it.
      expect(base.touched.filter((t) => t.startsWith("write") || t.includes("jazz-start"))).toEqual(
        [],
      );
      expect(base.touched.filter((t) => t.includes("while stopped"))).toEqual([]);
    } finally {
      await core.close();
    }
  }, 30_000);

  it("never recycles a Sandbox a handover retired, however its connections failed", async () => {
    const base = await box();
    const g1 = await box();
    const boxes = new Map([[BASE, base]]);
    const { core, reached } = await open(boxes);
    try {
      // Two connections end without reaching the base's core, 20 s apart:
      // enough to recycle its session (UNREACHED_RECYCLE_MS/COUNT).
      core.openSocket([], () => {});
      await sleep(20_500);
      core.openSocket([], () => {});
      await sleep(500);
      // Meanwhile another instance handed the core over to g1; the base
      // retired and stopped.
      boxes.set(G1, g1);
      base.tags = { [LIVE_TAG]: G1, [GENERATION_TAG]: "1" };
      base.files.set(MOVED_FILE, Buffer.from(`${G1}\n`));
      base.port.up = false;
      base.status = "stopped";
      const touchedBefore = base.touched.length;
      await core.handle("GET", "/health", [], new Uint8Array());
      expect(reached.at(-1)).toBe(g1.port.url);
      // Recycling the base would have run a command there and resumed it.
      expect(base.touched.slice(touchedBefore)).toEqual([]);
      expect(base.status).toBe("stopped");
    } finally {
      await core.close();
    }
  }, 60_000);

  it("follows the first Sandbox's jazz-live tag within one check, even while it forwards", async () => {
    const base = await box();
    const g1 = await box();
    const boxes = new Map([[BASE, base]]);
    const { core, reached } = await open(boxes);
    try {
      await core.handle("GET", "/health", [], new Uint8Array());
      expect(reached.at(-1)).toBe(base.port.url);
      // Another instance handed over; the base runs its forwarder, which
      // answers, so nothing ever fails for this instance.
      boxes.set(G1, g1);
      base.tags = { [LIVE_TAG]: G1, [GENERATION_TAG]: "1" };
      base.files.set(MOVED_FILE, Buffer.from(`${G1}\n`));
      base.port.forwarding = true;
      // The next check (after ENSURE_FRESH_MS, 10 s) sees the tag.
      await sleep(10_500);
      await core.handle("GET", "/health", [], new Uint8Array());
      expect(reached.at(-1)).toBe(g1.port.url);
    } finally {
      await core.close();
    }
  }, 30_000);

  it("never takes a forwarder's health for its own core's", async () => {
    // The base forwards (and its tags name the live Sandbox): a wake looks
    // the core up rather than settle for the forwarder.
    const base = await box();
    const g1 = await box();
    base.port.forwarding = true;
    base.tags = { [LIVE_TAG]: G1, [GENERATION_TAG]: "1" };
    base.files.set(MOVED_FILE, Buffer.from(`${G1}\n`));
    const boxes = new Map([
      [BASE, base],
      [G1, g1],
    ]);
    const { core, reached } = await open(boxes);
    try {
      await core.handle("GET", "/health", [], new Uint8Array());
      expect(reached.at(-1)).toBe(g1.port.url);
    } finally {
      await core.close();
    }
  }, 30_000);

  it("brings a source back once a frozen handover's fence goes stale, removing its successor first", async () => {
    // A handover fenced the base and stopped its core, created g1, and its
    // function was frozen: no commit, no abort. The fence is almost stale.
    const base = await box({
      "/data/trust.before-handover": `${TRUST}\n`,
      "/data/trust": "handed-over:1 frozen",
    });
    const g1 = await box();
    base.files.set(
      FENCE_FILE,
      Buffer.from(
        JSON.stringify({
          format: 1,
          attempt: "a",
          successor: G1,
          since: Date.now() - FENCE_STALE_MS + 3_000,
        }),
      ),
    );
    const boxes = new Map([
      [BASE, base],
      [G1, g1],
    ]);
    base.port.up = false;
    const t0 = performance.now();
    // Opening the store waits it out: the core isn't up until the fence is
    // settled.
    const { core, reached } = await open(boxes);
    try {
      // Back within the fence's staleness and one check (10 s), not minutes.
      expect(performance.now() - t0).toBeLessThan(25_000);
      await core.handle("GET", "/health", [], new Uint8Array());
      expect(reached.at(-1)).toBe(base.port.url);
      expect(base.files.has(FENCE_FILE)).toBe(false);
      expect(base.files.get("/data/trust")?.toString()).toBe(`${TRUST}\n`);
      // Its uncommitted successor's Sandbox is gone, so a late commit can't
      // revive it; its Drive is left for a later handover's sweep.
      expect(g1.status).toBe("stopped");
      expect(boxes.has(G1)).toBe(false);
      expect(deletedDrives).toEqual([]);
    } finally {
      await core.close();
    }
  }, 60_000);

  it("follows a frozen handover that commits while its stale fence is settled, deleting nothing", async () => {
    // The handover thaws and commits just as another instance stops its
    // successor: the successor is the live core, merely stopped.
    const base = await box({
      "/data/trust.before-handover": `${TRUST}\n`,
      "/data/trust": "handed-over:1 frozen",
    });
    const g1 = await box();
    base.files.set(
      FENCE_FILE,
      Buffer.from(
        JSON.stringify({
          format: 1,
          attempt: "a",
          successor: G1,
          since: Date.now() - FENCE_STALE_MS + 3_000,
        }),
      ),
    );
    g1.onStop = () => {
      base.tags = { [LIVE_TAG]: G1, [GENERATION_TAG]: "1" };
    };
    const boxes = new Map([
      [BASE, base],
      [G1, g1],
    ]);
    base.port.up = false;
    const { core, reached } = await open(boxes);
    try {
      await core.handle("GET", "/health", [], new Uint8Array());
      // It woke the successor again and serves from it; the source is moved.
      expect(reached.at(-1)).toBe(g1.port.url);
      expect(boxes.has(G1)).toBe(true);
      expect(deletedDrives).toEqual([]);
      expect(base.files.has(MOVED_FILE)).toBe(true);
      expect(base.files.has(FENCE_FILE)).toBe(false);
    } finally {
      await core.close();
    }
  }, 60_000);
});

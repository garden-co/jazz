import { afterEach, describe, expect, it, vi } from "vitest";
import { Db } from "./db.js";
import type { LinkStatus } from "./sync-status.js";

const connected: LinkStatus = { state: "connected" };

/** A Db whose store answers `counts` in turn, then its last one for good. */
function storing(
  counts: Array<number | undefined | "never">,
  { link = connected, own = 0, open = () => true }: Partial<Options> = {},
) {
  const storePendingUploads = vi.fn(() => {
    const count = counts.length > 1 ? counts.shift() : counts[0];
    return count === "never" ? new Promise<never>(() => {}) : Promise.resolve(count);
  });
  const db = Object.assign(Object.create(Db.prototype), {
    connection: { openStoreToUpload: open, storePendingUploads },
    getSyncStatus: () => ({ link, pendingUploads: own }),
  }) as Db;
  return { db, storePendingUploads };
}
interface Options {
  link: LinkStatus;
  own: number;
  open: () => boolean;
}

describe("uploadStoredWrites", () => {
  afterEach(() => void vi.useRealTimers());

  it("waits until the store holds none", async () => {
    const { db, storePendingUploads } = storing([undefined, 2, 1, 0]);
    expect(await db.uploadStoredWrites(5_000)).toBe(0);
    expect(storePendingUploads).toHaveBeenCalledTimes(4);
  });

  it("says after the given time how many are left", async () => {
    vi.useFakeTimers();
    const left = storing([3]).db.uploadStoredWrites(5_000);
    await vi.advanceTimersByTimeAsync(5_000);
    expect(await left).toBe(3);
  });

  it("doesn't wait where nothing uploads any more", async () => {
    const refused: LinkStatus = { state: "offline", reason: "auth", retrying: false };
    expect(await storing([1], { link: refused }).db.uploadStoredWrites(60_000)).toBe(1);
    const alone: LinkStatus = { state: "local-only" };
    expect(await storing([1], { link: alone }).db.uploadStoredWrites(60_000)).toBe(1);
  });

  it("counts a write of this tab the store doesn't have yet", async () => {
    vi.useFakeTimers();
    const left = storing([0], { own: 1 }).db.uploadStoredWrites(5_000);
    await vi.advanceTimersByTimeAsync(5_000);
    expect(await left).toBe(1);
  });

  it("is unknown for a store that doesn't answer or open", async () => {
    vi.useFakeTimers();
    const silent = storing(["never"]).db.uploadStoredWrites(5_000);
    await vi.advanceTimersByTimeAsync(5_000);
    expect(await silent).toBeUndefined();
    const broken = storing([0], {
      open: () => {
        throw new Error("no store");
      },
    });
    expect(await broken.db.uploadStoredWrites(5_000)).toBeUndefined();
  });

  it("goes by this client's own count where no worker holds the store", async () => {
    const { db, storePendingUploads } = storing([undefined], { open: () => false });
    expect(await db.uploadStoredWrites(5_000)).toBe(0);
    expect(storePendingUploads).not.toHaveBeenCalled();
  });
});

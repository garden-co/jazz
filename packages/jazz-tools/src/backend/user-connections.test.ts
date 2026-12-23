import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  resolveUserConnectionOptions,
  UserConnectionLimitError,
  UserConnections,
  type UserConnection,
  type UserConnectionOptions,
} from "./user-connections.js";

beforeEach(() => void vi.useFakeTimers());
afterEach(() => void vi.useRealTimers());

const pool = (options: UserConnectionOptions) =>
  new UserConnections(resolveUserConnectionOptions(options));

/** A connection that records what the pool does with it. */
function connection(user: string, log: string[] = [], name = user) {
  const state = {
    used: false,
    carries: undefined as ReturnType<UserConnection["carries"]> | undefined,
  };
  const one: UserConnection = {
    user,
    inUse: () => state.used,
    carries: () => state.carries ?? (state.used ? "live reads" : "nothing"),
    disconnect: async () => void log.push(`suspend ${name}`),
    connect: () => void log.push(`open ${name}`),
    close: async () => void log.push(`close ${name}`),
  };
  return Object.assign(one, { state });
}
const outcome = (wait: Promise<void> | undefined) =>
  wait === undefined
    ? Promise.resolve("open")
    : wait.then(
        () => "open",
        (error: unknown) => error,
      );

describe("users' connections", () => {
  it("closes one `idleMs` after its last use, never while it is in use", async () => {
    const log: string[] = [];
    const users = pool({ idleMs: 30_000 });
    const alice = connection("alice", log);
    expect(users.admission(alice)).toBeUndefined();
    alice.state.used = true;
    await vi.advanceTimersByTimeAsync(300_000);
    expect(log).toEqual(["open alice"]);
    alice.state.used = false;
    await vi.advanceTimersByTimeAsync(28_000);
    expect(log).toEqual(["open alice"]);
    await vi.advanceTimersByTimeAsync(3_000);
    expect(log).toEqual(["open alice", "close alice"]);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("closes one no handle uses once its last work ends, unless it is used again", async () => {
    const log: string[] = [];
    const users = pool({ idleMs: 30_000 });
    const [alice, bob] = [connection("alice", log), connection("bob", log)];
    for (const one of [alice, bob]) {
      users.touch(one);
      users.request(one, false);
      users.release(one);
    }
    alice.state.used = true;
    users.touch(bob);
    await vi.advanceTimersByTimeAsync(1_000);
    expect(log).toEqual(["open alice", "open bob"]);
    alice.state.used = false;
    await vi.advanceTimersByTimeAsync(100);
    expect(log).toEqual(["open alice", "open bob", "close alice"]);
  });

  it("closes the least recently used idle one for the next user, and only then opens it", async () => {
    const log: string[] = [];
    const users = pool({ max: 3 });
    const [a, b, c, d] = ["a", "b", "c", "d"].map((user) => connection(user, log));
    for (const each of [a!, b!, c!]) {
      users.request(each, false);
      await vi.advanceTimersByTimeAsync(10);
    }
    a!.state.used = true;
    users.touch(b!);
    log.length = 0;
    expect(await outcome(users.admission(d!))).toBe("open");
    expect(log).toEqual(["close c", "open d"]);
    expect(users.size).toBe(3);
  });

  it("a user at their own limit closes only their own, and holds up nobody else", async () => {
    const log: string[] = [];
    const users = pool({ max: 4, maxPerUser: 2, waitMs: 1_000 });
    const [a1, a2, a3] = ["a1", "a2", "a3"].map((name) => connection("a", log, name));
    const b = connection("b", log);
    users.request(a1!, false);
    users.request(a2!, false);
    a1!.state.used = a2!.state.used = true;
    const third = outcome(users.admission(a3!));
    expect(users.admission(b)).toBeUndefined();
    await vi.advanceTimersByTimeAsync(999);
    b.state.used = false;
    await vi.advanceTimersByTimeAsync(1);
    const error = (await third) as UserConnectionLimitError;
    expect(error).toBeInstanceOf(UserConnectionLimitError);
    expect(error).toMatchObject({
      code: "user_connection_limit",
      limit: "per-user",
      max: 2,
      setting: "userConnections.maxPerUser",
    });
    expect(error.message).toContain("raise userConnections.maxPerUser");
    expect(log).toEqual(["open a1", "open a2", "open b"]);
    // It left the queue: a place that comes free later isn't taken for it.
    a1!.state.used = false;
    await vi.advanceTimersByTimeAsync(100);
    expect(log).toHaveLength(3);
  });

  it("a user at their own limit in the queue leaves a free place to the next", async () => {
    const log: string[] = [];
    const users = pool({ max: 2, maxPerUser: 1 });
    const [a1, a2] = ["a1", "a2"].map((name) => connection("a", log, name));
    users.request(a1!, false);
    a1!.state.used = true;
    users.request(a2!, true);
    expect(users.admission(connection("b", log))).toBeUndefined();
    expect(log).toEqual(["open a1", "open b"]);
  });

  it("waits longer than a timer can, and closes only once its stores closed", async () => {
    const users = pool({ max: 1, waitMs: Number.MAX_SAFE_INTEGER });
    const a = connection("a");
    let close!: () => void;
    a.close = () => new Promise((resolve) => (close = resolve));
    users.request(a, false);
    a.state.used = true;
    const cancel = new AbortController();
    const wait = outcome(users.admission(connection("b"), { signal: cancel.signal }));
    await vi.advanceTimersByTimeAsync(60_000);
    a.state.used = false;
    await vi.advanceTimersByTimeAsync(100);
    let ended = false;
    void users.ended().then(() => (ended = true));
    await vi.advanceTimersByTimeAsync(100);
    expect(ended).toBe(false);
    close();
    expect(await wait).toBe("open");
    await vi.advanceTimersByTimeAsync(0);
    expect(ended).toBe(true);
  });

  it("serves those who wait in order, as places come free", async () => {
    const log: string[] = [];
    const users = pool({ max: 2 });
    const [a, b, c, d, e] = ["a", "b", "c", "d", "e"].map((user) => connection(user, log));
    for (const each of [a!, b!]) {
      users.request(each, false);
      each.state.used = true;
    }
    const waits = [c!, d!, e!].map((each) => {
      each.state.used = true;
      return outcome(users.admission(each));
    });
    await vi.advanceTimersByTimeAsync(1_000);
    expect(log).toEqual(["open a", "open b"]);
    b!.state.used = false;
    await vi.advanceTimersByTimeAsync(40);
    expect(log.slice(2)).toEqual(["close b", "open c"]);
    a!.state.used = c!.state.used = false;
    await vi.advanceTimersByTimeAsync(40);
    expect(log.slice(4).filter((line) => line.startsWith("open"))).toEqual(["open d", "open e"]);
    expect(await Promise.all(waits)).toEqual(["open", "open", "open"]);
  });

  it("fails after `waitMs`, naming the total limit", async () => {
    const users = pool({ max: 1, waitMs: 2_000 });
    const a = connection("a");
    users.request(a, false);
    a.state.used = true;
    const wait = outcome(users.admission(connection("b")));
    await vi.advanceTimersByTimeAsync(2_000);
    expect(await wait).toMatchObject({
      limit: "total",
      max: 1,
      setting: "userConnections.max",
      message: expect.stringContaining("raise userConnections.max."),
    });
  });

  it("a cancelled wait leaves the queue to the next", async () => {
    const log: string[] = [];
    const users = pool({ max: 1 });
    const [a, b, c] = ["a", "b", "c"].map((user) => connection(user, log));
    users.request(a!, false);
    a!.state.used = true;
    const cancel = new AbortController();
    const second = outcome(users.admission(b!, { signal: cancel.signal }));
    const third = outcome(users.admission(c!));
    const reason = new Error("cancelled");
    cancel.abort(reason);
    expect(await second).toBe(reason);
    a!.state.used = false;
    await vi.advanceTimersByTimeAsync(40);
    expect(await third).toBe("open");
    expect(log).toEqual(["open a", "close a", "open c"]);
  });

  it("a write keeps its turn with no time limit", async () => {
    const log: string[] = [];
    const users = pool({ max: 1, waitMs: 1_000 });
    const [a, b] = ["a", "b"].map((user) => connection(user, log));
    users.request(a!, false);
    a!.state.used = true;
    users.request(b!, true);
    const read = outcome(users.admission(b!));
    await vi.advanceTimersByTimeAsync(60_000);
    expect(await read).toBeInstanceOf(UserConnectionLimitError);
    a!.state.used = false;
    await vi.advanceTimersByTimeAsync(40);
    expect(log).toEqual(["open a", "close a", "open b"]);
  });

  it("reads that never pause hand their place over once a write has waited half of `waitMs`", async () => {
    const log: string[] = [];
    const users = pool({ max: 2, waitMs: 1_000 });
    const [reader, live, writer] = ["reader", "live", "writer"].map((user) =>
      connection(user, log),
    );
    for (const each of [reader!, live!]) users.request(each, false);
    reader!.state.used = live!.state.used = true;
    reader!.state.carries = "reads";
    writer!.state.used = true;
    users.request(writer!, true);
    // Until then, and for its reads under way, the reader keeps its place.
    await vi.advanceTimersByTimeAsync(480);
    expect(users.admission(reader!)).toBeUndefined();
    await vi.advanceTimersByTimeAsync(40);
    const next = outcome(users.admission(reader!));
    await vi.advanceTimersByTimeAsync(100);
    expect(log).toEqual(["open reader", "open live"]);
    reader!.state.carries = "nothing";
    await vi.advanceTimersByTimeAsync(40);
    expect(log.slice(2)).toEqual(["suspend reader", "open writer"]);
    // The write uploaded: the reader's next read goes on.
    writer!.state.used = false;
    await vi.advanceTimersByTimeAsync(40);
    expect(log.slice(4)).toEqual(["close writer", "open reader"]);
    expect(await next).toBe("open");
  });

  it("a connection asked to hand over keeps its place when nobody waits any more", async () => {
    const log: string[] = [];
    const users = pool({ max: 1, waitMs: 1_000 });
    const [a, b] = ["a", "b"].map((user) => connection(user, log));
    users.request(a!, false);
    a!.state.used = true;
    a!.state.carries = "reads";
    const cancel = new AbortController();
    const live = outcome(users.admission(b!, { patient: true, signal: cancel.signal }));
    await vi.advanceTimersByTimeAsync(1_050);
    const next = outcome(users.admission(a!));
    cancel.abort(new Error("stopped"));
    await live;
    await vi.advanceTimersByTimeAsync(40);
    expect(await next).toBe("open");
    expect(users.admission(a!)).toBeUndefined();
    expect(log).toEqual(["open a"]);
  });

  it("while the client shuts down after its writes, live reads make room for queued writes", async () => {
    const log: string[] = [];
    const users = pool({ max: 1 });
    const [a, b] = ["a", "b"].map((user) => connection(user, log));
    users.request(a!, false);
    a!.state.used = true;
    b!.state.used = true;
    users.request(b!, true);
    await vi.advanceTimersByTimeAsync(20_000);
    expect(log).toEqual(["open a"]);
    users.drain();
    await vi.advanceTimersByTimeAsync(40);
    expect(log).toEqual(["open a", "suspend a", "open b"]);
  });

  it("a read that doesn't wait takes a place only if one can be had", async () => {
    const log: string[] = [];
    const users = pool({ max: 1 });
    const [a, b] = ["a", "b"].map((user) => connection(user, log));
    users.request(a!, false);
    a!.state.used = true;
    users.request(b!, false);
    a!.state.used = false;
    await vi.advanceTimersByTimeAsync(100);
    expect(log).toEqual(["open a"]);
  });

  it("a store opened without a place closes `idleMs` after its last use too", async () => {
    const log: string[] = [];
    const users = pool({ max: 1, idleMs: 10_000 });
    const [a, b] = ["a", "b"].map((user) => connection(user, log));
    users.request(a!, false);
    a!.state.used = true;
    users.touch(b!);
    await vi.advanceTimersByTimeAsync(9_000);
    expect(log).toEqual(["open a"]);
    await vi.advanceTimersByTimeAsync(2_000);
    expect(log).toEqual(["open a", "close b"]);
  });

  it("a live read that shows local data at once waits its turn without a limit", async () => {
    const users = pool({ max: 1, waitMs: 1_000 });
    const [a, b] = ["a", "b"].map((user) => connection(user));
    users.request(a!, false);
    a!.state.used = true;
    const live = outcome(users.admission(b!, { patient: true }));
    await vi.advanceTimersByTimeAsync(60_000);
    a!.state.used = false;
    await vi.advanceTimersByTimeAsync(40);
    expect(await live).toBe("open");
  });

  it("stopping fails whatever waits, and leaves no timer", async () => {
    const users = pool({ max: 1 });
    const a = connection("a");
    users.request(a, false);
    a.state.used = true;
    const wait = outcome(users.admission(connection("b")));
    const closed = new Error("closed");
    users.stop(closed);
    expect(await wait).toBe(closed);
    expect(vi.getTimerCount()).toBe(0);
  });

  it("refuses settings that make no sense", () => {
    expect(() => pool({ max: 0 })).toThrow(
      "userConnections.max must be a whole number, at least 1",
    );
    expect(() => pool({ waitMs: -1 })).toThrow(/userConnections.waitMs/);
    expect(() => pool({ idleMs: 1.5 })).toThrow(/userConnections.idleMs/);
  });
});

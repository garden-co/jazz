import assert from "node:assert/strict";
import { registerHooks } from "node:module";
import { test } from "node:test";

// Run the host directly so the clock and delivery of an already queued alarm
// can be controlled independently.
const hooks = registerHooks({
  resolve(specifier, context, nextResolve) {
    if (specifier === "cloudflare:workers") {
      return {
        url: "data:text/javascript,export class DurableObject { constructor(ctx) { this.ctx = ctx; } }",
        shortCircuit: true,
      };
    }
    return nextResolve(specifier, context);
  },
});
const { jazzCoreClass } = await import("../../durable-object/host.js");
hooks.deregister();

function retryingHost(t, { storedAlarm } = {}) {
  let now = 10_000;
  t.mock.method(Date, "now", () => now);
  // The alarm a previous load of the object left in storage.
  let alarmAt = storedAlarm;
  let loaded;
  let deadline = now;
  let failuresLeft = 2;
  let indexed = false;
  const attempts = [];
  const alarmWrites = [];
  const core = {
    authorize() {},
    http: () => ({ status: 204, contentType: "" }),
    wantsTick: () => deadline !== undefined && deadline <= now,
    nextTickMs: () => (deadline === undefined ? undefined : Math.max(0, deadline - now)),
    nextChunkPullTickMs() {},
    output: () => ({ batches: [], ended: false }),
    tick() {
      if (!core.wantsTick()) return;
      attempts.push(now);
      if (failuresLeft > 0) {
        deadline = now + (failuresLeft === 2 ? 1_000 : 2_000);
        failuresLeft -= 1;
      } else {
        deadline = undefined;
        indexed = true;
      }
    },
  };
  const Host = jazzCoreClass(
    {
      DurableObjectCore: { open: () => core, idleTickMs: () => 1_000 },
    },
    "sqlite",
  );
  const host = new Host(
    {
      getWebSockets: () => [],
      blockConcurrencyWhile(callback) {
        loaded = callback();
        return loaded;
      },
      storage: {
        getAlarm: async () => alarmAt ?? null,
        setAlarm(at) {
          alarmAt = at;
          alarmWrites.push(at);
        },
      },
    },
    { JAZZ_CORE_SECRET: "test" },
  );
  return {
    host,
    core,
    attempts,
    alarmWrites,
    setDeadline(at) {
      deadline = at;
    },
    indexed: () => indexed,
    alarmAt: () => alarmAt,
    async request(at) {
      await loaded;
      now = at;
      const response = await host.fetch(
        new Request("http://core/apps/test/admin/migrations/graph"),
      );
      assert.equal(response.status, 204);
    },
    async fireAlarm(at) {
      await loaded;
      now = at;
      alarmAt = undefined;
      await host.alarm();
    },
  };
}

test("alarms build the creator index through both retries without a socket", async (t) => {
  const fixture = retryingHost(t);
  await fixture.request(10_000);
  assert.equal(fixture.alarmAt(), 11_000);
  await fixture.fireAlarm(fixture.alarmAt());
  assert.equal(fixture.alarmAt(), 13_000);
  await fixture.fireAlarm(fixture.alarmAt());

  assert.deepEqual(fixture.attempts, [10_000, 11_000, 13_000]);
  assert.equal(fixture.indexed(), true);
  assert.equal(fixture.host.sockets.size, 0);
  assert.equal(fixture.alarmAt(), undefined);
});

test("an old alarm preserves the creator retry deferred by a request", async (t) => {
  const fixture = retryingHost(t);
  await fixture.request(10_000);
  const queuedAlarm = fixture.alarmAt();
  assert.equal(queuedAlarm, 11_000);

  await fixture.request(queuedAlarm);
  const alarmAfterRequest = fixture.alarmAt();
  await fixture.fireAlarm(queuedAlarm);
  assert.deepEqual(fixture.attempts, [10_000, 11_000]);
  const nextAlarm = fixture.alarmAt();
  if (nextAlarm !== undefined) await fixture.fireAlarm(nextAlarm);

  assert.equal(fixture.indexed(), true, "the deferred alarm must build the index");
  assert.equal(alarmAfterRequest, queuedAlarm);
  assert.equal(nextAlarm, 13_000);
  assert.deepEqual(fixture.attempts, [10_000, 11_000, 13_000]);
  assert.equal(fixture.host.sockets.size, 0);
  assert.equal(fixture.alarmAt(), undefined);
});

test("flushes with a plain socket keep an earlier or equal alarm", async (t) => {
  const fixture = retryingHost(t);
  await fixture.request(10_000);
  await fixture.fireAlarm(11_000);
  await fixture.fireAlarm(13_000);
  fixture.host.sockets.set(1, {});
  fixture.alarmWrites.length = 0;

  for (let i = 0; i < 100; i += 1) {
    await fixture.request(13_500 + Math.floor(i / 2));
  }
  assert.deepEqual(fixture.alarmWrites, [14_500]);

  fixture.setDeadline(14_000);
  await fixture.request(13_550);
  assert.deepEqual(fixture.alarmWrites, [14_500, 14_000]);
});

test("a throwing tick waits for the core back-off or the idle interval", async (t) => {
  const fixture = retryingHost(t);
  const tick = fixture.core.tick;
  fixture.core.tick = () => {
    fixture.setDeadline(12_000);
    throw new Error("tick failed after setting the retry deadline");
  };
  await fixture.request(10_000);
  assert.deepEqual(fixture.alarmWrites, [12_000]);

  fixture.core.tick = () => {
    throw new Error("tick failed before setting the retry deadline");
  };
  await fixture.fireAlarm(12_000);
  assert.deepEqual(fixture.alarmWrites, [12_000, 13_000]);

  fixture.core.tick = tick;
  await fixture.fireAlarm(13_000);
  assert.deepEqual(fixture.attempts, [13_000]);
  assert.equal(fixture.alarmAt(), 14_000);
});

test("a tick and a back-off that both throw are logged and still leave an alarm", async (t) => {
  const errors = [];
  t.mock.method(console, "error", (...args) => errors.push(args.join(" ")));
  const fixture = retryingHost(t);
  fixture.core.tick = () => {
    throw new Error("tick failed");
  };
  fixture.core.nextTickMs = () => {
    throw new Error("back-off unreadable");
  };
  await fixture.request(10_000);

  // The idle interval, not no alarm at all: nothing else would wake it.
  assert.equal(fixture.alarmAt(), 11_000);
  assert.equal(errors.length, 2);
  assert.match(errors[0], /tick failed/);
  assert.match(errors[1], /back-off unreadable/);
});

test("a flush whose back-off throws after a good tick still leaves an alarm", async (t) => {
  const errors = [];
  t.mock.method(console, "error", (...args) => errors.push(args.join(" ")));
  const fixture = retryingHost(t);
  fixture.core.nextTickMs = () => {
    throw new Error("back-off unreadable");
  };
  await fixture.request(10_000);

  assert.equal(fixture.alarmAt(), 11_000);
  assert.match(errors.join("\n"), /back-off unreadable/);
});

test("a reloaded object keeps the earlier alarm its previous load stored", async (t) => {
  const fixture = retryingHost(t, { storedAlarm: 10_500 });
  await fixture.request(10_000);
  // The creator retry is due at 11_000: the stored 10_500 alarm stays.
  assert.deepEqual(fixture.attempts, [10_000]);
  assert.deepEqual(fixture.alarmWrites, []);
  assert.equal(fixture.alarmAt(), 10_500);

  await fixture.fireAlarm(10_500);
  assert.equal(fixture.alarmAt(), 11_000);
  await fixture.fireAlarm(11_000);
  await fixture.fireAlarm(fixture.alarmAt());
  assert.deepEqual(fixture.attempts, [10_000, 11_000, 13_000]);
  assert.equal(fixture.indexed(), true);
  assert.equal(fixture.alarmAt(), undefined);
});

test("an alarm whose back-off throws still leaves an alarm", async (t) => {
  const errors = [];
  t.mock.method(console, "error", (...args) => errors.push(args.join(" ")));
  const fixture = retryingHost(t);
  await fixture.request(10_000);
  assert.equal(fixture.alarmAt(), 11_000);
  fixture.core.nextTickMs = () => {
    throw new Error("back-off unreadable");
  };

  await fixture.fireAlarm(10_500);
  assert.equal(fixture.alarmAt(), 11_500, "the idle interval");
  assert.match(errors.join("\n"), /back-off unreadable/);
});

test("a core dropped by a trap in its back-off is not called again", async (t) => {
  t.mock.method(console, "error", () => {});
  const callsAfterDrop = [];
  const cores = [];
  const openCore = () => {
    let dropped = false;
    const core = {
      authorize() {},
      http: () => ({ status: 204, contentType: "" }),
      tick() {},
      output: () => ({ batches: [], ended: false }),
      wantsTick: () => false,
      nextTickMs() {
        if (cores.length === 1) throw new WebAssembly.RuntimeError("unreachable");
        return undefined;
      },
      nextChunkPullTickMs() {},
      __destroy_into_raw() {
        dropped = true;
      },
    };
    const guarded = new Proxy(core, {
      get(target, name) {
        if (dropped && typeof target[name] === "function") {
          return () => {
            callsAfterDrop.push(name);
            throw new WebAssembly.RuntimeError("the instance trapped");
          };
        }
        return target[name];
      },
    });
    cores.push(guarded);
    return guarded;
  };
  const Host = jazzCoreClass(
    {
      DurableObjectCore: { open: openCore, idleTickMs: () => 1_000 },
      reinstantiate() {},
    },
    "sqlite",
  );
  let loaded;
  const host = new Host(
    {
      getWebSockets: () => [],
      blockConcurrencyWhile(callback) {
        loaded = callback();
        return loaded;
      },
      storage: { getAlarm: async () => null, setAlarm() {} },
    },
    { JAZZ_CORE_SECRET: "test" },
  );
  await loaded;
  const request = () => host.fetch(new Request("http://core/apps/test/admin/migrations/graph"));

  assert.equal((await request()).status, 204);
  assert.equal(host.core, null, "the trap dropped the core");
  assert.deepEqual(callsAfterDrop, []);

  assert.equal((await request()).status, 204);
  assert.equal(cores.length, 2, "the next request opened a new core");
  assert.equal(host.core, cores[1]);
  assert.deepEqual(callsAfterDrop, []);
});

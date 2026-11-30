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

function retryingHost(t) {
  let now = 10_000;
  t.mock.method(Date, "now", () => now);
  let alarmAt;
  let deadline = now;
  let failuresLeft = 2;
  let indexed = false;
  const attempts = [];
  const core = {
    authorize() {},
    http: () => ({ status: 204, contentType: "" }),
    wantsTick: () => deadline !== undefined && deadline <= now,
    nextTickMs: () => (deadline === undefined ? undefined : Math.max(0, deadline - now)),
    nextChunkPullTickMs() {},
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
  const Host = jazzCoreClass({ DurableObjectCore: { open: () => core } });
  const host = new Host(
    {
      getWebSockets: () => [],
      storage: {
        setAlarm(at) {
          alarmAt = at;
        },
        deleteAlarm() {
          alarmAt = undefined;
        },
      },
    },
    { JAZZ_CORE_SECRET: "test" },
  );
  return {
    host,
    attempts,
    indexed: () => indexed,
    alarmAt: () => alarmAt,
    async request(at) {
      now = at;
      const response = await host.fetch(
        new Request("http://core/apps/test/admin/migrations/graph"),
      );
      assert.equal(response.status, 204);
    },
    async fireAlarm(at) {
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
  assert.equal(alarmAfterRequest, 13_000);
  assert.equal(nextAlarm, 13_000);
  assert.deepEqual(fixture.attempts, [10_000, 11_000, 13_000]);
  assert.equal(fixture.host.sockets.size, 0);
  assert.equal(fixture.alarmAt(), undefined);
});

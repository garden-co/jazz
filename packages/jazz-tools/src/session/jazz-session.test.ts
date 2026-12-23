import { describe, expect, it, vi } from "vitest";
import { AccountManager, type AccountHandle } from "../accounts/state.js";
import { createJazzSessionOwner, replaceJazzSessionClient } from "./state.js";
import {
  attachJazzSessionConsumer,
  coreInitial,
  createStartedJazzSession,
  ownJazzSession,
  startJazzSession,
  type JazzSession,
} from "./jazz-session.js";
import { watchBackendUser } from "./backend-watch.js";
import { GracefulShutdownSyncError } from "../runtime/graceful-shutdown-error.js";
const tick = async () => {
  for (let i = 0; i < 60; i++) await Promise.resolve();
};
// Lets the backend watch's start check (a timer) run, then settles.
const settle = async () => {
  await new Promise((resolve) => setTimeout(resolve, 0));
  await tick();
};
function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((yes) => {
    resolve = yes;
  });
  return { promise, resolve };
}
async function setup() {
  const events: string[] = [];
  let shutdownFailure = false;
  let unknownShutdownFailure = false;
  let admissionFailure = false;
  let linkFailure = false;
  let openFailure = false;
  let probeFailure = false;
  let probeGate: Promise<void> | undefined;
  let linkGate: Promise<void> | undefined;
  let probes = 0;
  let focus: (() => void) | undefined;
  const handles = new Map<string, AccountHandle>();
  const account = (id: string) => {
    let result = handles.get(id);
    if (!result) {
      result = (
        id === "local"
          ? { id, identity: { issuer: "urn:jazz:local-first", subject: id } }
          : { id, identity: { issuer: "provider", subject: id }, claims: { role: `role-${id}` } }
      ) as AccountHandle;
      handles.set(id, result);
    }
    return result;
  };
  // A connection that stalls: an upload waits until it is cancelled.
  let stalled = false;
  let cancelUpload: (() => void) | undefined;
  // Who the app's backend says is signed in (null: no one).
  const backend: { user: string | null } = { user: null };
  const signIn = async () => {
    const id = backend.user;
    if (id === null) throw new Error("signed_out");
    events.push(`admit:${id}`);
    if (admissionFailure) throw new Error("registry offline");
    return account(id);
  };
  const accounts = new AccountManager({
    createLocalFirst: () => account("local"),
    restoreLocalFirst: () => account("local"),
    logout() {
      events.push("logout");
    },
    loginWithBackend: signIn,
    async linkWithBackend() {
      events.push("link");
      await linkGate;
      if (linkFailure) throw new Error("link unavailable");
      return account("local");
    },
  });
  const session = await createJazzSessionOwner({
    accounts,
    async openClient(selected) {
      events.push(`open:${selected.id}`);
      if (openFailure) throw new Error("open unavailable");
      return {
        ...(stalled ? { db: { abortGracefulShutdown: () => cancelUpload?.() } } : {}),
        async shutdown(options?: { waitForSync?: boolean }) {
          events.push(`flush:${selected.id}`);
          if (stalled && options?.waitForSync)
            await new Promise((_, reject) => {
              cancelUpload = () => reject(new GracefulShutdownSyncError(new Error("cancelled")));
            });
          if (unknownShutdownFailure) throw new Error("unknown shutdown failure");
          // Offline: only the wait for sync fails, as a Db's does.
          if (shutdownFailure && options?.waitForSync)
            throw new GracefulShutdownSyncError(new Error("offline"));
        },
      };
    },
    // Follow the backend as browsers do, without focus or cross-tab events.
    decorate: (owned) => {
      const watch = watchBackendUser(
        owned,
        async () => {
          probes++;
          await probeGate;
          if (probeFailure) throw new Error("backend unavailable");
          return backend.user === null ? null : { issuer: "provider", subject: backend.user };
        },
        {
          onFocus(check) {
            focus = check;
            return () => (focus = undefined);
          },
        },
        { confirmMs: 0 },
      );
      const close = owned.close;
      return {
        reauthenticate: () => watch.reauthenticate(),
        close() {
          watch.stop();
          return close();
        },
      };
    },
  });
  return {
    session,
    events,
    backend,
    failUnknownShutdown(value: boolean) {
      unknownShutdownFailure = value;
    },
    stallUploads() {
      stalled = true;
    },
    failShutdown(value: boolean) {
      shutdownFailure = value;
    },
    failLink(value: boolean) {
      linkFailure = value;
    },
    failOpen(value: boolean) {
      openFailure = value;
    },
    failProbe(value: boolean) {
      probeFailure = value;
    },
    focus: () => focus?.(),
    /** Hold the backend's answers until the returned release is called. */
    holdProbe() {
      const gate = deferred<void>();
      probeGate = gate.promise;
      return () => {
        probeGate = undefined;
        gate.resolve();
      };
    },
    holdLink() {
      const gate = deferred<void>();
      linkGate = gate.promise;
      return () => {
        linkGate = undefined;
        gate.resolve();
      };
    },
    probes: () => probes,
    failAdmission(value: boolean) {
      admissionFailure = value;
    },
  };
}

describe("JazzSession localFirst", () => {
  it("publishes localFirst when the session upgrades its thin client in place (#5225)", async () => {
    let localFirst = false;
    const client = {
      db: { isLocalFirst: () => localFirst },
      async shutdown() {},
    };
    const local = { id: "local", identity: { issuer: "urn:jazz:local-first", subject: "local" } };
    const accounts = new AccountManager(
      {
        createLocalFirst: () => local as AccountHandle,
        restoreLocalFirst: () => local as AccountHandle,
        logout() {},
        async loginWithBackend(): Promise<AccountHandle> {
          throw new Error("signed_out");
        },
        async linkWithBackend(): Promise<AccountHandle> {
          throw new Error("unused");
        },
      },
      local as AccountHandle,
    );
    const core = await createJazzSessionOwner({ accounts, openClient: async () => client });
    const app = ownJazzSession({}, async () => core);
    await tick();
    expect(app.getSnapshot()).toMatchObject({ status: "ready", client, localFirst: false });
    const seen: boolean[] = [];
    const unsubscribe = app.subscribe(() => seen.push(app.getSnapshot().localFirst));
    // The browser session's upgrade: the same client turns local-first in place.
    await replaceJazzSessionClient(
      core,
      async () => client,
      () => {
        localFirst = true;
      },
    );
    expect(seen).toEqual([true]);
    expect(app.getSnapshot()).toMatchObject({ status: "ready", client, localFirst: true });
    unsubscribe();
    await app.close();
    expect(app.getSnapshot()).toMatchObject({ status: "closed", localFirst: false });
  });
});

describe("JazzSession lifecycle", () => {
  it("is inert for SSR and retries asynchronous host failures", async () => {
    const f = await setup();
    let calls = 0;
    const app = ownJazzSession(
      {},
      async () => {
        if (++calls === 1) throw new Error("host unavailable");
        return f.session;
      },
      { start: false },
    );
    await tick();
    expect(calls).toBe(0);
    expect(app.getSnapshot().status).toBe("starting");
    await expect(startJazzSession(app as JazzSession<unknown>)).rejects.toThrow("host unavailable");
    expect(app.getSnapshot().status).toBe("error");
    await app.retry();
    expect(app.getSnapshot().status).toBe("signed-out");
    expect(calls).toBe(2);
    await app.close();
  });
  it("signs in the backend's user on start and exposes what its answer carried", async () => {
    const f = await setup();
    f.backend.user = "one";
    const app = ownJazzSession({}, async () => f.session);
    await settle();
    expect(app.getSnapshot()).toMatchObject({
      status: "ready",
      user: {
        accountId: "one",
        kind: "backend",
        identity: { issuer: "provider", subject: "one" },
        claims: { role: "role-one" },
      },
    });
    expect(f.events).toEqual(["admit:one", "open:one"]);
    await app.close();
  });
  it("follows the backend's answer when the app refreshes", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await settle();
    expect(app.getSnapshot()).toMatchObject({ status: "signed-out", user: null });
    f.backend.user = "one";
    await app.refresh();
    expect(app.getSnapshot()).toMatchObject({
      status: "ready",
      user: { identity: { subject: "one" } },
    });
    // Asking again with the same answer keeps the client.
    const client = app.getSnapshot().client;
    await Promise.all([app.refresh(), app.refresh()]);
    expect(app.getSnapshot().client).toBe(client);
    expect(f.events.filter((event) => event.startsWith("admit"))).toEqual(["admit:one"]);
    // The app signed out: no one is signed in, at once.
    f.backend.user = null;
    await app.refresh();
    expect(app.getSnapshot()).toMatchObject({ status: "signed-out", user: null });
    expect(f.events.slice(-2)).toEqual(["flush:one", "logout"]);
    await app.close();
  });
  it("keeps a device account when the backend names no one", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await settle();
    await app.createDeviceAccount();
    await app.refresh();
    expect(app.getSnapshot()).toMatchObject({
      status: "ready",
      user: {
        accountId: "local",
        kind: "device",
        identity: { issuer: "urn:jazz:local-first", subject: "local" },
        claims: {},
      },
    });
    await app.close();
  });
  it("refreshes a session that doesn't follow a backend by signing in its user", async () => {
    const f = await setup();
    const { reauthenticate: _, ...plain } = f.session;
    const app = ownJazzSession({}, async () => plain);
    await settle();
    f.backend.user = "one";
    await app.refresh();
    expect(app.getSnapshot()).toMatchObject({ status: "ready", user: { accountId: "one" } });
    await app.close();
  });
  it("waits for committed detachment before flushing on account switch", async () => {
    const f = await setup();
    f.backend.user = "one";
    const app = ownJazzSession({}, async () => f.session);
    await settle();
    const consumer = attachJazzSessionConsumer(app);
    const ready = app.getSnapshot();
    expect(ready.status).toBe("ready");
    f.backend.user = "two";
    const switching = app.refresh();
    await tick();
    expect(app.getSnapshot().client).toBeUndefined();
    expect(f.events).not.toContain("flush:one");
    consumer.acknowledge(ready);
    await tick();
    expect(f.events).not.toContain("flush:one");
    // Switching users signs "one" out first, then signs "two" in: the
    // consumer acknowledges each step it has detached from.
    for (let step = 0; step < 4 && app.getSnapshot().status !== "ready"; step++) {
      consumer.acknowledge(app.getSnapshot());
      await tick();
    }
    expect(f.events.indexOf("flush:one")).toBeLessThan(f.events.indexOf("open:two"));
    await switching;
    expect(app.getSnapshot()).toMatchObject({
      status: "ready",
      user: { identity: { subject: "two" } },
    });
    expect(f.events).toContain("open:two");
    consumer.release();
    await app.close();
  });
  it("waits for a mounted consumer to detach during explicit disposal", async () => {
    const f = await setup();
    await f.session.createLocalFirst();
    const app = ownJazzSession({}, async () => f.session);
    await tick();
    const consumer = attachJazzSessionConsumer(app);
    const ready = app.getSnapshot();
    const closing = app.close();
    await tick();
    expect(app.getSnapshot().client).toBeUndefined();
    expect(f.events).not.toContain("flush:local");
    consumer.acknowledge(ready);
    await tick();
    expect(f.events).not.toContain("flush:local");
    consumer.acknowledge(app.getSnapshot());
    await closing;
    expect(f.events).toContain("flush:local");
    consumer.release();
  });
  it("keeps the account after a flush failure and retries logout", async () => {
    const f = await setup();
    f.backend.user = "one";
    const app = ownJazzSession({}, async () => f.session);
    await settle();
    f.failShutdown(true);
    await app.signOut();
    // Signed out here; the server's part waits (offline): signing-out.
    expect(app.getSnapshot()).toMatchObject({ status: "signing-out", recovery: "action" });
    expect(app.getSnapshot().client).toBeUndefined();
    expect(app.getSnapshot().error).toBeDefined();
    f.failShutdown(false);
    await app.retry();
    expect(f.events.slice(-3)).toEqual(["flush:one", "logout", "flush:one"]);
    expect(app.getSnapshot().status).toBe("signed-out");
    await app.close();
  });
  it("signs in again once a failed admission succeeds on refresh", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await settle();
    f.failAdmission(true);
    f.backend.user = "three";
    await expect(app.refresh()).rejects.toThrow("registry offline");
    expect(app.getSnapshot()).toMatchObject({
      status: "signed-out",
      error: { message: "registry offline" },
    });
    expect(app.getSnapshot().client).toBeUndefined();
    f.failAdmission(false);
    await app.refresh();
    expect(app.getSnapshot()).toMatchObject({
      status: "ready",
      user: { identity: { subject: "three" } },
    });
    await app.close();
  });
  it("keeps a ready client when the backend can't be asked on refresh", async () => {
    const f = await setup();
    f.backend.user = "one";
    const app = ownJazzSession({}, async () => f.session);
    await settle();
    expect(app.getSnapshot()).toMatchObject({
      status: "ready",
      user: { identity: { subject: "one" } },
    });
    const client = app.getSnapshot().client;
    f.failProbe(true);
    await expect(app.refresh()).rejects.toThrow("Jazz could not ask your backend who is signed in");
    expect(app.getSnapshot()).toMatchObject({
      status: "ready",
      client,
      user: { identity: { subject: "one" } },
    });
    // The failure shows, and retrying asks the backend again.
    expect(app.getSnapshot()).toMatchObject({ recovery: "action" });
    expect(app.getSnapshot().error?.message).toContain("could not ask your backend");
    await app.close();
  });
  it("retries a failed refresh by asking the backend, and clears it once a check follows", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await settle();
    expect(app.getSnapshot().status).toBe("signed-out");
    // The app signed in, but the backend can't be asked: show the failure.
    f.backend.user = "one";
    f.failProbe(true);
    await expect(app.refresh()).rejects.toThrow();
    expect(app.getSnapshot()).toMatchObject({ status: "signed-out", recovery: "action" });
    expect(app.getSnapshot().error).toBeDefined();
    // Retrying asks the backend again, which now answers.
    f.failProbe(false);
    await app.retry();
    expect(app.getSnapshot()).toMatchObject({
      status: "ready",
      user: { identity: { subject: "one" } },
    });

    // A later check that follows the backend clears a refresh's failure.
    f.backend.user = "two";
    f.failProbe(true);
    await expect(app.refresh()).rejects.toThrow();
    expect(app.getSnapshot().status).toBe("ready");
    f.backend.user = null;
    await f.session.logout();
    f.backend.user = "two";
    await expect(app.refresh()).rejects.toThrow();
    expect(app.getSnapshot()).toMatchObject({ status: "signed-out", recovery: "action" });
    f.failProbe(false);
    f.focus();
    await settle();
    expect(app.getSnapshot()).toMatchObject({
      status: "ready",
      user: { identity: { subject: "two" } },
    });
    await app.close();
  });
  it("retries a refresh whose sign-in failed by asking the backend, not reopening", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await settle();
    f.backend.user = "one";
    f.failOpen(true);
    await expect(app.refresh()).rejects.toThrow("open unavailable");
    expect(app.getSnapshot().status).toBe("error");
    // Signed out meanwhile: retrying follows the backend instead of reopening "one".
    f.failOpen(false);
    f.backend.user = null;
    f.events.length = 0;
    await app.retry();
    expect(app.getSnapshot().status).toBe("signed-out");
    expect(f.events).not.toContain("open:one");
    await app.close();
  });
  it("closes late host results and exposes shutdown failures without publishing a client", async () => {
    const f = await setup();
    await f.session.createLocalFirst();
    const host = deferred<typeof f.session>();
    const app = ownJazzSession({}, () => host.promise);
    await tick();
    const closed = app.close();
    host.resolve(f.session);
    await closed;
    expect(f.events).toContain("flush:local");
    expect(app.getSnapshot().client).toBeUndefined();
    const broken = ownJazzSession({}, async () => ({
      ...f.session,
      close: async () => {
        throw new Error("close failed");
      },
    }));
    await tick();
    await expect(broken.close()).rejects.toThrow("close failed");
    expect(broken.getSnapshot()).toMatchObject({
      status: "closed",
      error: { message: "close failed" },
    });
  });
  it("allows explicit local-first linking flows without a competing provider owner", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    const consumer = attachJazzSessionConsumer(app);
    await tick();
    const creating = app.createDeviceAccount();
    await tick();
    expect(app.getSnapshot().status).toBe("transitioning");
    consumer.acknowledge(app.getSnapshot());
    await creating;
    expect(app.getSnapshot().status).toBe("ready");
    const linking = app.linkDeviceAccount();
    await tick();
    consumer.acknowledge(app.getSnapshot());
    await linking;
    expect(f.events).toContain("link");
    expect(app.getSnapshot().status).toBe("ready");
    consumer.release();
    await app.close();
  });
  it("refuses session.db while a device link is pending", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await tick();
    await app.createDeviceAccount();
    const consumer = attachJazzSessionConsumer(app);
    const linking = app.linkDeviceAccount();
    try {
      await tick();
      expect(app.getSnapshot()).toMatchObject({
        status: "transitioning",
        pending: "linkDeviceAccount",
      });
      expect(() => app.db).toThrow(
        'session.db: there is no Db while the session is transitioning: wait for status "ready"',
      );
      expect(f.events).not.toContain("link");
    } finally {
      consumer.release();
      await linking;
      await app.close();
    }
  });

  it("repeats failed manual linking but only reopens after successful linking", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await tick();
    await app.createDeviceAccount();
    f.failLink(true);
    await expect(app.linkDeviceAccount()).rejects.toThrow("link unavailable");
    // The device account's client is still usable: ready, with the error.
    expect(app.getSnapshot()).toMatchObject({ status: "ready", recovery: "action" });
    expect(app.getSnapshot().client).toBeDefined();
    f.failLink(false);
    await Promise.all([app.retry(), app.retry()]);
    expect(f.events.filter((event) => event === "link")).toHaveLength(2);
    f.failOpen(true);
    await expect(app.linkDeviceAccount()).rejects.toThrow("open unavailable");
    expect(app.getSnapshot()).toMatchObject({ status: "error", recovery: "session" });
    f.failOpen(false);
    await app.retry();
    expect(f.events.filter((event) => event === "link")).toHaveLength(3);
    expect(app.getSnapshot().status).toBe("ready");
    await app.close();
  });
  it("signs out offline as signing-out, and finishes once the server is back", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await tick();
    await app.createDeviceAccount();
    f.failShutdown(true);
    // The local part is done: signing out resolves, and the session says
    // the server's part (uploading the user's last writes) waits.
    await app.signOut();
    expect(app.getSnapshot()).toMatchObject({
      status: "signing-out",
      user: null,
      recovery: "action",
      error: { name: "GracefulShutdownSyncError" },
    });
    expect(app.getSnapshot().client).toBeUndefined();
    expect(() => app.db).toThrow("signing-out");
    expect(f.events).toContain("logout");
    // Still offline: retrying keeps waiting.
    await expect(app.retry()).rejects.toThrow();
    expect(app.getSnapshot().status).toBe("signing-out");
    // The server is back: the upload goes through, and the sign-out ends.
    f.failShutdown(false);
    await app.retry();
    expect(app.getSnapshot()).toMatchObject({ status: "signed-out", user: null });
    expect(app.getSnapshot().error).toBeUndefined();
    expect(f.events.filter((event) => event === "open:local")).toHaveLength(1);
    await app.close();
  });
  it("still signs out after an unknown shutdown failure, without reopening the account", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await tick();
    await app.createDeviceAccount();
    f.failUnknownShutdown(true);
    const error = vi.spyOn(console, "error").mockImplementation(() => {});
    await app.signOut();
    error.mockRestore();
    // The user asked to leave: signed out, with the failure logged.
    expect(f.session.getSnapshot().status).toBe("signed-out");
    expect(app.getSnapshot().status).toBe("signed-out");
    expect(app.getSnapshot().error).toBeUndefined();
    expect(f.events.filter((event) => event === "open:local")).toHaveLength(1);
    await app.close();
  });
});
it("rejected overlapping action does not erase failed action retry", async () => {
  const f = await setup();
  const app = ownJazzSession({}, async () => f.session);
  await tick();
  await app.createDeviceAccount();
  f.failLink(true);
  const first = app.linkDeviceAccount();
  const second = app.linkDeviceAccount();
  await expect(second).rejects.toThrow("already pending");
  await expect(first).rejects.toThrow("link unavailable");
  expect(app.getSnapshot().recovery).toBe("action");
  f.failLink(false);
  await app.retry();
  expect(f.events.filter((e) => e === "link")).toHaveLength(2);
  await app.close();
});
it("rejected manual action during logout preserves logout retry", async () => {
  const f = await setup();
  const app = ownJazzSession({}, async () => f.session);
  await tick();
  await app.createDeviceAccount();
  f.failShutdown(true);
  const logout = app.signOut();
  await expect(app.linkDeviceAccount()).rejects.toMatchObject({ reason: "signing-out" });
  await logout;
  await expect(app.linkDeviceAccount()).rejects.toMatchObject({ reason: "signing-out" });
  expect(app.getSnapshot().status).toBe("signing-out");
  f.failShutdown(false);
  await app.retry();
  expect(app.getSnapshot().status).toBe("signed-out");
  expect(f.events).not.toContain("link");
  await app.close();
});

describe("JazzSession surface", () => {
  it("names the running operation in the device-account terms", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    const consumer = attachJazzSessionConsumer(app);
    await tick();
    const creating = app.createDeviceAccount();
    await tick();
    expect(app.getSnapshot()).toMatchObject({
      status: "transitioning",
      pending: "createDeviceAccount",
    });
    consumer.acknowledge(app.getSnapshot());
    await creating;
    expect(app.getSnapshot().pending).toBeUndefined();
    consumer.release();
    await app.close();
  });
  it("exports a key only for a device account", async () => {
    const f = await setup();
    f.backend.user = "one";
    const app = ownJazzSession({}, async () => f.session);
    await settle();
    expect(() => app.exportDeviceKey()).toThrow("isn't signed in as a device account");
    await app.close();
    const g = await setup();
    const device = ownJazzSession({}, async () => g.session);
    await settle();
    await device.createDeviceAccount();
    // This fake device account has no key material: the export reached the
    // account's own credentials (real keys: create-jazz-session.device-only).
    expect(() => device.exportDeviceKey()).toThrow("device_account_recovery_unavailable");
    await device.close();
  });
  it("refuses operations once closed", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await settle();
    await app.close();
    expect(app.getSnapshot().status).toBe("closed");
    await expect(app.createDeviceAccount()).rejects.toThrow("closed");
    await expect(app.retry()).rejects.toThrow("closed");
  });
});

describe("createStartedJazzSession", () => {
  it("resolves once started", async () => {
    const f = await setup();
    f.backend.user = "one";
    const session = await createStartedJazzSession({}, async () => f.session);
    expect(session.getSnapshot().status).not.toBe("starting");
    await session.close();
  });
  it("rejects, and closes the session, when startup fails", async () => {
    await expect(
      createStartedJazzSession({}, async () => {
        throw new Error("host unavailable");
      }),
    ).rejects.toThrow("host unavailable");
  });
});

describe("coreInitial", () => {
  it("maps the device-account names and refuses removed or unknown ones", () => {
    expect(coreInitial(undefined)).toBeUndefined();
    expect(coreInitial("signed-out")).toBe("signed-out");
    expect(coreInitial("device")).toBe("local-first");
    expect(() => coreInitial("local-first")).toThrow('initial: "device"');
    expect(() => coreInitial("guest")).toThrow('expected "device" or "signed-out"');
  });
});

describe("session.db", () => {
  it("is the ready client's Db, and names the status when there is none", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session, { start: false });
    expect(() => app.db).toThrow("there is no Db while the session is starting");
    await startJazzSession(app as JazzSession<unknown>);
    expect(() => app.db).toThrow(/while the session is signed-out: sign in first/);
    await app.createDeviceAccount();
    const client = app.getSnapshot().client as { db?: unknown } | undefined;
    // The fake clients here have no db: a real one returns it.
    expect(() => app.db).toThrow("while the session is ready");
    expect(client).toBeDefined();
    await app.close();
    expect(() => app.db).toThrow("while the session is closed");
  });
});

describe("JazzSession operation slot", () => {
  it("drops a refresh a sign-out took over from: its late answer signs no one in", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await settle();
    await app.createDeviceAccount();
    // The app signed someone in at its backend; the refresh asks who.
    f.backend.user = "one";
    const release = f.holdProbe();
    const refreshing = app.refresh();
    const refreshed = expect(refreshing).rejects.toMatchObject({
      name: "JazzSessionOperationError",
      reason: "superseded",
    });
    await tick();
    await app.signOut();
    await refreshed;
    expect(app.getSnapshot().status).toBe("signed-out");
    // The answer arrives after the sign-out: it must not resurrect the session.
    release();
    await settle();
    expect(app.getSnapshot()).toMatchObject({ status: "signed-out", user: null });
    expect(app.getSnapshot().error).toBeUndefined();
    expect(f.events).not.toContain("admit:one");
    await app.close();
  });
  it("drops an action a sign-out took over from, leaving nothing to retry", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await tick();
    await app.createDeviceAccount();
    const release = f.holdLink();
    const linking = app.linkDeviceAccount();
    const linked = expect(linking).rejects.toMatchObject({ reason: "superseded" });
    await tick();
    expect(f.events).toContain("link");
    const signingOut = app.signOut();
    // The caller learns at once that the sign-out took over.
    await linked;
    release();
    await signingOut;
    expect(app.getSnapshot()).toMatchObject({ status: "signed-out", user: null });
    expect(app.getSnapshot().error).toBeUndefined();
    expect(app.getSnapshot().recovery).toBeUndefined();
    // The link's late completion opened no client after the sign-out.
    expect(f.events.slice(f.events.indexOf("link"))).not.toContain("open:local");
    await app.close();
  });
  it("refuses sign-ins and refreshes while signing out, and retry() finishes the sign-out", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await tick();
    await app.createDeviceAccount();
    f.failShutdown(true);
    const signingOut = app.signOut();
    // While the sign-out runs.
    await expect(app.createDeviceAccount()).rejects.toMatchObject({
      name: "JazzSessionOperationError",
      reason: "signing-out",
    });
    await expect(app.refresh()).rejects.toMatchObject({ reason: "signing-out" });
    await signingOut;
    // While its upload waits for the server.
    expect(app.getSnapshot().status).toBe("signing-out");
    await expect(app.reopenDeviceAccount()).rejects.toMatchObject({ reason: "signing-out" });
    await expect(app.refresh()).rejects.toMatchObject({ reason: "signing-out" });
    // The refused refresh left the sign-out's failure and retry alone.
    expect(app.getSnapshot()).toMatchObject({ status: "signing-out", recovery: "action" });
    f.failShutdown(false);
    await app.retry();
    expect(app.getSnapshot().status).toBe("signed-out");
    await app.createDeviceAccount();
    expect(app.getSnapshot().status).toBe("ready");
    await app.close();
  });
  it("refuses an action while another runs, and a refresh waits for it", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await settle();
    await app.createDeviceAccount();
    const release = f.holdLink();
    const linking = app.linkDeviceAccount();
    await tick();
    await expect(app.createDeviceAccount()).rejects.toMatchObject({ reason: "pending" });
    const probesBefore = f.probes();
    const refreshing = app.refresh();
    await tick();
    expect(f.probes()).toBe(probesBefore);
    release();
    await linking;
    await refreshing;
    expect(f.probes()).toBe(probesBefore + 1);
    await app.close();
  });
  it("drops a refresh queued behind a backend check when a sign-out comes first", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await settle();
    await app.createDeviceAccount();
    f.backend.user = "one";
    const release = f.holdProbe();
    // A focus check is in flight; the refresh queues behind it.
    f.focus();
    await tick();
    const refreshed = expect(app.refresh()).rejects.toMatchObject({ reason: "superseded" });
    await tick();
    await app.signOut();
    release();
    await refreshed;
    await settle();
    expect(app.getSnapshot()).toMatchObject({ status: "signed-out", user: null });
    expect(f.events).not.toContain("admit:one");
    await app.close();
  });
  it("discards a signing-out user's writes on request, then lets another sign in", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await tick();
    await app.createDeviceAccount();
    f.failShutdown(true);
    // The default stays safe: it waits for the server.
    await app.signOut();
    expect(app.getSnapshot().status).toBe("signing-out");
    await expect(app.createDeviceAccount()).rejects.toMatchObject({ reason: "signing-out" });
    // Still offline: give the writes up and sign out now.
    await app.signOut({ discardUnsynced: true });
    expect(app.getSnapshot()).toMatchObject({ status: "signed-out", user: null });
    expect(app.getSnapshot().error).toBeUndefined();
    await app.createDeviceAccount();
    expect(app.getSnapshot()).toMatchObject({ status: "ready", user: { kind: "device" } });
    await app.close();
  });
  it("discards while signOut() waits on a stalled connection, and both settle", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await tick();
    f.stallUploads();
    await app.createDeviceAccount();
    const waiting = app.signOut();
    await settle();
    expect(app.getSnapshot().status).toBe("transitioning");
    await Promise.all([waiting, app.signOut({ discardUnsynced: true })]);
    expect(app.getSnapshot()).toMatchObject({ status: "signed-out", user: null });
    expect(app.getSnapshot().error).toBeUndefined();
    expect(app.getSnapshot().recovery).toBeUndefined();
    await app.close();
  });
  it("coalesces refreshes asked while one runs into one more", async () => {
    const f = await setup();
    const app = ownJazzSession({}, async () => f.session);
    await settle();
    await app.createDeviceAccount();
    const probesBefore = f.probes();
    const release = f.holdProbe();
    const first = app.refresh();
    await tick();
    const second = app.refresh();
    const third = app.refresh();
    expect(third).toBe(second);
    release();
    await Promise.all([first, second, third]);
    expect(f.probes()).toBe(probesBefore + 2);
    await app.close();
  });
});

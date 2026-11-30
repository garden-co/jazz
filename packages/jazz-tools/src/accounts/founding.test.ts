// A browser founds new device accounts under the app id its backend names
// (`learnFounding`), keeps that namespace per key, and keeps every key
// founded before under its endpoint, so returning guests keep their ids.
import { expect, it, vi } from "vitest";
import { ensureAutomaticLocalFirst, foundingKey, prepareAccountManager } from "./persistence.js";
import type { FoundingAnswer } from "./persistence.js";
import { localFirstFoundingOf } from "./enrollment.js";
import { localFirstAccountId } from "./local-first.js";
import { generateAuthSecret } from "../runtime/auth-secret-store.js";

const ENDPOINT = "https://app.example.com/jazz";
const APP_ID = "0e3b8a6e-5c0d-4c51-9a4f-0d8a7f1f9b21";
const registry = "https://app.example.com/jazz/apps/endpoint/accounts";
// Controlled crypto boundary: the subject is the root's own text.
const mintToken = (secret: string, audience: string) =>
  `e30.${btoa(
    JSON.stringify({
      iss: "urn:jazz:local-first",
      sub: secret.slice("jazz-auth-v1:".length),
      aud: audience,
    }),
  )}.sig`;
const subjectOf = (secret: string) => secret.slice("jazz-auth-v1:".length);

function memoryStore(initial: string | null = null) {
  let value = initial;
  return {
    get value() {
      return value;
    },
    set value(next: string | null) {
      value = next;
    },
    async read() {
      return value;
    },
    async update(transform: (current: string | null) => string) {
      value = transform(value);
    },
  };
}

const answers = (answer: FoundingAnswer) => ({ learn: vi.fn(async () => answer) });

it("founds a new device account under the app id its backend names, and keeps it", async () => {
  const store = memoryStore();
  const founding = answers({ answered: true, appId: APP_ID });
  const accounts = await prepareAccountManager({
    appId: ENDPOINT,
    registry,
    store,
    mintToken,
    founding,
  });
  const handle = await ensureAutomaticLocalFirst(accounts);
  const root = JSON.parse(store.value!).roots[0] as string;
  expect(handle?.id).toBe(localFirstAccountId(APP_ID, subjectOf(root)));
  expect(handle && localFirstFoundingOf(handle)).toBe(APP_ID);
  expect(JSON.parse(store.value!)).toMatchObject({
    foundingApp: APP_ID,
    foundings: { [foundingKey(root)]: APP_ID },
  });
  // The record names no key twice: entries are keyed by a digest.
  expect(Object.keys(JSON.parse(store.value!).foundings)).not.toContain(root);

  // A reload reopens the same account, without asking the backend again.
  const learnAgain = answers({ answered: true, appId: APP_ID });
  const reloaded = await prepareAccountManager({
    appId: ENDPOINT,
    registry,
    store,
    mintToken,
    founding: learnAgain,
  });
  expect(reloaded.getLoggedIn()?.id).toBe(handle?.id);
  expect(localFirstFoundingOf(reloaded.getLoggedIn()!)).toBe(APP_ID);
  expect(learnAgain.learn).not.toHaveBeenCalled();
});

it("keeps a device account founded under the endpoint (a beta.5 browser's) on its endpoint id", async () => {
  // What an earlier client left: one root, no founding record.
  const root = generateAuthSecret();
  const store = memoryStore(
    JSON.stringify({ format: "jazz-account-selection-v1", roots: [root], selected: 0 }),
  );
  const founding = answers({ answered: true, appId: APP_ID });
  const accounts = await prepareAccountManager({
    appId: ENDPOINT,
    registry,
    store,
    mintToken,
    founding,
  });
  const handle = accounts.getLoggedIn()!;
  expect(handle.id).toBe(localFirstAccountId(ENDPOINT, subjectOf(root)));
  expect(localFirstFoundingOf(handle)).toBeUndefined();
  // It learns the app id for the next new key, without waiting for it.
  await vi.waitFor(() => expect(JSON.parse(store.value!).foundingApp).toBe(APP_ID));
  expect(JSON.parse(store.value!).foundings).toBeUndefined();
  const next = accounts.createLocalFirst();
  expect(localFirstFoundingOf(next)).toBe(APP_ID);
  // The old key still opens its endpoint account.
  const again = accounts.restoreLocalFirst(root);
  expect(again.id).toBe(localFirstAccountId(ENDPOINT, subjectOf(root)));
});

it("founds under the endpoint when the backend names no app id (an older backend or core)", async () => {
  const store = memoryStore();
  const accounts = await prepareAccountManager({
    appId: ENDPOINT,
    registry,
    store,
    mintToken,
    founding: answers({ answered: true }),
  });
  const handle = await ensureAutomaticLocalFirst(accounts);
  const root = JSON.parse(store.value!).roots[0] as string;
  expect(handle?.id).toBe(localFirstAccountId(ENDPOINT, subjectOf(root)));
  expect(handle && localFirstFoundingOf(handle)).toBeUndefined();
});

it("on a plain app's first run offline, founds under the endpoint and keeps it once online", async () => {
  const store = memoryStore();
  const accounts = await prepareAccountManager({
    appId: ENDPOINT,
    registry,
    store,
    mintToken,
    founding: answers({ answered: false }),
  });
  const handle = (await ensureAutomaticLocalFirst(accounts))!;
  const root = JSON.parse(store.value!).roots[0] as string;
  expect(handle.id).toBe(localFirstAccountId(ENDPOINT, subjectOf(root)));
  // Online later: the app id is learned, and this key stays on its endpoint.
  const online = await prepareAccountManager({
    appId: ENDPOINT,
    registry,
    store,
    mintToken,
    founding: answers({ answered: true, appId: APP_ID }),
  });
  await vi.waitFor(() => expect(JSON.parse(store.value!).foundingApp).toBe(APP_ID));
  expect(online.getLoggedIn()?.id).toBe(handle.id);
  expect(localFirstFoundingOf(online.getLoggedIn()!)).toBeUndefined();
});

it("on an encrypting app's first run offline, waits for its backend before founding", async () => {
  vi.useFakeTimers();
  try {
    const store = memoryStore();
    let online = false;
    const learn = vi.fn(async (): Promise<FoundingAnswer> =>
      online ? { answered: true, appId: APP_ID } : { answered: false },
    );
    let ready = false;
    const preparing = prepareAccountManager({
      appId: ENDPOINT,
      registry,
      store,
      mintToken,
      founding: { learn, required: true },
    }).then((manager) => {
      ready = true;
      return manager;
    });
    await vi.advanceTimersByTimeAsync(10_000);
    expect(ready).toBe(false);
    expect(store.value).toBeNull();
    expect(learn.mock.calls.length).toBeGreaterThan(1);
    online = true;
    await vi.advanceTimersByTimeAsync(30_000);
    const accounts = await preparing;
    const handle = (await ensureAutomaticLocalFirst(accounts))!;
    expect(localFirstFoundingOf(handle)).toBe(APP_ID);
  } finally {
    vi.useRealTimers();
  }
});

it("keeps a key's founding when another tab's older client rewrites the record without it", async () => {
  const store = memoryStore();
  const accounts = await prepareAccountManager({
    appId: ENDPOINT,
    registry,
    store,
    mintToken,
    founding: answers({ answered: true, appId: APP_ID }),
  });
  const handle = (await ensureAutomaticLocalFirst(accounts))!;
  const record = JSON.parse(store.value!);
  // A newer write by this client carries it on (the record keeps its own copy).
  expect(record.foundings[foundingKey(record.roots[0])]).toBe(APP_ID);
  // An older client keeps only the fields it knows. The record alone then
  // can't tell; the default browser store's side copy restores it (covered in
  // account-manager-core's browser store test). Here: a manager that already
  // knows the founding writes it back on its next write.
  store.value = JSON.stringify({
    format: record.format,
    roots: record.roots,
    selected: record.selected,
  });
  accounts.logout();
  await vi.waitFor(() =>
    expect(JSON.parse(store.value!).foundings?.[foundingKey(record.roots[0])]).toBe(APP_ID),
  );
  expect(handle.id).toBe(localFirstAccountId(APP_ID, subjectOf(record.roots[0])));
});

it("doesn't hold an encrypting app's startup offline on a device signed out on purpose", async () => {
  // A shared device after a sign-out: its key forgotten, signed out until
  // someone signs in. It founds no account, so it has nothing to wait for.
  const store = memoryStore(
    JSON.stringify({
      format: "jazz-account-selection-v1",
      roots: [],
      selected: null,
      signedOut: true,
    }),
  );
  const learn = vi.fn(async (): Promise<FoundingAnswer> => ({ answered: false }));
  const accounts = await prepareAccountManager({
    appId: ENDPOINT,
    registry,
    store,
    mintToken,
    founding: { learn, required: true },
  });
  expect(accounts.getLoggedIn()).toBeUndefined();
  expect(learn).toHaveBeenCalledOnce();
});

it("bounds a required first run's wait when given a deadline, warning on each attempt, then names the backend", async () => {
  vi.useFakeTimers();
  const warn = vi.spyOn(console, "warn").mockImplementation(() => {});
  try {
    const learn = vi.fn(async (): Promise<FoundingAnswer> => ({ answered: false }));
    const preparing = prepareAccountManager({
      appId: ENDPOINT,
      registry,
      store: memoryStore(),
      mintToken,
      founding: {
        learn,
        required: true,
        deadline: { ms: 30_000, backend: "http://127.0.0.1:9/jazz" },
      },
    });
    const outcome = preparing.then(
      () => "resolved",
      (error: unknown) => error,
    );
    await vi.advanceTimersByTimeAsync(31_000);
    expect(await outcome).toMatchObject({
      code: "device_account_founding_needs_backend",
      message: expect.stringContaining("http://127.0.0.1:9/jazz"),
    });
    expect(learn.mock.calls.length).toBeGreaterThan(2);
    expect(warn).toHaveBeenCalledWith(expect.stringContaining("http://127.0.0.1:9/jazz"));
  } finally {
    warn.mockRestore();
    vi.useRealTimers();
  }
});

import { afterEach, expect, it } from "vitest";
import { accountAppId } from "../accounts/local-first.js";
import { generateSecret, identityOf, signToken } from "../local-first-auth/index.js";
import { testApp } from "../testing/index.js";
import { acceptDeviceAccounts, createJazz, memory, type Jazz } from "./index.js";

// A browser names no app: it learns the app id to found its device accounts
// under (and encrypt under) from its backend, at `<registry>/founding`. The
// backend names it only when its core founds device accounts under it on the
// backend's word (`GET /apps/<id>/backend/features`); otherwise browsers keep
// founding under their endpoint, as before.

const app = testApp({ tables: { todos: { columns: { title: "string" } } } });
const permissions = { format: 1, tables: { todos: { read: "true", insert: "true" } } };

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  while (cleanups.length) await cleanups.pop()!().catch(() => undefined);
});

async function open(): Promise<Jazz> {
  const jazz = await createJazz({
    app,
    permissions,
    store: memory(),
    authenticate: (request) => acceptDeviceAccounts(request),
  }).ready();
  cleanups.push(() => jazz.close());
  return jazz;
}

const founding = (jazz: Jazz, method = "GET") =>
  jazz.handle(
    new Request("http://127.0.0.1:3000/jazz/apps/any-scope/accounts/founding", { method }),
  );

it("names the app's id for browsers to found device accounts under", async () => {
  const jazz = await open();
  const response = await founding(jazz);
  expect(response.status).toBe(200);
  expect(response.headers.get("cache-control")).toBe("no-store");
  expect(await response.json()).toEqual({ appId: accountAppId(jazz.appId) });
});

it("answers only reads", async () => {
  const jazz = await open();
  expect((await founding(jazz, "POST")).status).toBe(405);
});

const located = async (jazz: Jazz, subject: string) =>
  (
    await jazz.handle(
      new Request(
        `http://127.0.0.1:3000/jazz/apps/any-scope/accounts/founding?subject=${encodeURIComponent(subject)}`,
      ),
    )
  ).json();

it("says where a restored key's account was founded: the app id, the endpoint, or nowhere yet", async () => {
  const jazz = await open();
  const appId = accountAppId(jazz.appId);
  const request = (token: string) =>
    new Request("http://127.0.0.1:3000/api", { headers: { authorization: `Bearer ${token}` } });

  const unknown = generateSecret();
  expect(await located(jazz, identityOf(unknown).subject)).toEqual({ appId, founded: null });

  // Founded under the app id (a browser that learned it proves itself for it).
  const app = generateSecret();
  await jazz.accountFor(request(signToken(app, { audience: jazz.appId })), {
    deviceAccounts: true,
  });
  expect(await located(jazz, identityOf(app).subject)).toEqual({ appId, founded: "app" });

  // Founded under the endpoint (a browser from before).
  const endpoint = generateSecret();
  await jazz.accountFor(request(signToken(endpoint, { audience: "http://127.0.0.1:3000/jazz" })), {
    deviceAccounts: true,
  });
  expect(await located(jazz, identityOf(endpoint).subject)).toEqual({ appId, founded: "endpoint" });
});

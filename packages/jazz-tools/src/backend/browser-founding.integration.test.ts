import { afterEach, expect, it } from "vitest";
import { accountAppId } from "../accounts/local-first.js";
import { generateSecret, signToken } from "../local-first-auth/index.js";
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

it("answers only reads and lookups", async () => {
  const jazz = await open();
  expect((await founding(jazz, "DELETE")).status).toBe(405);
});

it("answers a page on another origin, with no preflight", async () => {
  const jazz = await open();
  const learn = await jazz.handle(
    new Request("http://127.0.0.1:3000/jazz/apps/any-scope/accounts/founding", {
      headers: { origin: "http://app.example.test" },
    }),
  );
  expect(learn.status).toBe(200);
  expect(learn.headers.get("access-control-allow-origin")).toBe("*");
  // The restore lookup is a plain-text POST: no preflight, and not refused
  // for its origin as the backend's other POST routes are.
  const lookup = await jazz.handle(
    new Request("http://127.0.0.1:3000/jazz/apps/any-scope/accounts/founding", {
      method: "POST",
      headers: { origin: "http://app.example.test", "content-type": "text/plain" },
      body: signToken(generateSecret(), { audience: jazz.appId }),
    }),
  );
  expect(lookup.status).toBe(200);
  expect(lookup.headers.get("access-control-allow-origin")).toBe("*");
  expect(await lookup.json()).toEqual({ appId: accountAppId(jazz.appId), founded: null });
});

const located = async (jazz: Jazz, proof?: string) =>
  (
    await jazz.handle(
      new Request("http://127.0.0.1:3000/jazz/apps/any-scope/accounts/founding", {
        method: "POST",
        headers: { "content-type": "text/plain", origin: "http://127.0.0.1:3000" },
        body: proof ?? "",
      }),
    )
  ).json();

it("tells a restored key's holder where its account was founded: the app id, the endpoint, or nowhere yet", async () => {
  const jazz = await open();
  const appId = accountAppId(jazz.appId);
  const endpoint = "http://127.0.0.1:3000/jazz";
  const request = (token: string) =>
    new Request("http://127.0.0.1:3000/api", { headers: { authorization: `Bearer ${token}` } });
  // The restoring browser proves the key, for its own endpoint.
  const proof = (secret: string) => signToken(secret, { audience: endpoint });

  const unknown = generateSecret();
  expect(await located(jazz, proof(unknown))).toEqual({ appId, founded: null });

  // Founded under the app id (a browser that learned it proves itself for it).
  const app = generateSecret();
  await jazz.accountFor(request(signToken(app, { audience: jazz.appId })), {
    deviceAccounts: true,
  });
  expect(await located(jazz, proof(app))).toEqual({ appId, founded: "app" });

  // Founded under this endpoint (a browser from before).
  const old = generateSecret();
  await jazz.accountFor(request(proof(old)), { deviceAccounts: true });
  expect(await located(jazz, proof(old))).toEqual({ appId, founded: "endpoint" });

  // Founded under another endpoint (another origin): not said.
  const other = generateSecret();
  const elsewhere = new Request("http://127.0.0.1:4000/api", {
    headers: {
      authorization: `Bearer ${signToken(other, { audience: "http://127.0.0.1:4000/jazz" })}`,
    },
  });
  await jazz.accountFor(elsewhere, { deviceAccounts: true });
  expect(await located(jazz, proof(other))).toEqual({ appId });
});

it("says nothing about a key without its holder's proof", async () => {
  const jazz = await open();
  const appId = accountAppId(jazz.appId);
  expect(await located(jazz)).toEqual({ appId });
  const forged = signToken(generateSecret(), { audience: "https://elsewhere.example/jazz" });
  expect(await located(jazz, forged)).toEqual({ appId });
});

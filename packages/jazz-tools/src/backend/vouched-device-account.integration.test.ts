import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { exportJWK, generateKeyPair, SignJWT } from "jose";
import { afterEach, expect, it } from "vitest";
import { signToken } from "../local-first-auth/index.js";
import { forgetPublishedMarks } from "../runtime/local-first-sign-in.js";
import {
  decodeWebSocketFrameBatch,
  decodeWireError,
  encodeWebSocketFrameBatch,
  encodeWebSocketPrelude,
  encodeWireClientHello,
  isWireHello,
  peerIdentityForWebSocketAuth,
} from "../runtime/native-runtime/websocket.js";
import { testApp, testPermissions } from "../testing/index.js";
import {
  acceptDeviceAccounts,
  createJazz,
  createJazzClient,
  memory,
  trustWorkload,
} from "./index.js";

// A device account's session stated with `deviceAccountVouched`, through the
// app's main backend to its core, which refuses every Ed25519 sign-in:
//
//   trusted machine ──vouched session──► createJazz ──its secret──► core ──► Hello
//   anyone else     ──vouched session──► createJazz ──► refused

const AUDIENCE = "https://app.example.test";
const app = testApp({ tables: { todos: { columns: { title: "string", owner: "uuid" } } } });
const permissions = {
  format: 1,
  tables: { todos: { read: "owner = session.user", insert: "owner = session.user" } },
};

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => {
  while (cleanups.length) await cleanups.pop()!().catch(() => undefined);
  forgetPublishedMarks();
});

async function listen(server: Server): Promise<string> {
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  cleanups.push(
    () =>
      new Promise((resolve) => {
        server.closeAllConnections();
        server.close(resolve);
      }),
  );
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

/** A stand-in OIDC issuer; returns its URL and the machine's token. */
async function machineToken(): Promise<{ issuer: string; token: string }> {
  const { publicKey, privateKey } = await generateKeyPair("ES256");
  const jwk = { ...(await exportJWK(publicKey)), kid: "k1", alg: "ES256", use: "sig" };
  const server = createServer((req, res) => {
    res.setHeader("content-type", "application/json");
    res.end(
      JSON.stringify(
        req.url === "/jwks" ? { keys: [jwk] } : { issuer, jwks_uri: `${issuer}/jwks` },
      ),
    );
  });
  const issuer = await listen(server);
  const token = await new SignJWT({ sub: "ops" })
    .setProtectedHeader({ alg: "ES256", kid: "k1" })
    .setIssuer(issuer)
    .setAudience(AUDIENCE)
    .setIssuedAt()
    .setExpirationTime("10m")
    .sign(privateKey);
  return { issuer, token };
}

it("only a trusted machine's word admits a device account without its proof", async () => {
  const { issuer, token } = await machineToken();
  const jazz = await createJazz({
    app,
    permissions,
    store: memory(),
    authenticate: (request) => {
      const userId = request.headers.get("x-test-user");
      return userId
        ? { userId, expiresAt: Math.floor(Date.now() / 1000) + 3600 }
        : acceptDeviceAccounts(request);
    },
    deviceAccounts: { classicalKeys: "refuse" },
    backendClients: [
      trustWorkload({ issuer, audience: AUDIENCE, claims: { sub: "ops" }, as: "backend" }),
    ],
  }).ready();
  cleanups.push(() => jazz.close());
  const server = createServer((req, res) => jazz.nodeHandler(req, res));
  await jazz.attach(server);
  const origin = await listen(server);

  // A device that signed in with its published key.
  const device = await createJazzClient({
    app,
    permissions: testPermissions(app, permissions),
    serverUrl: `${origin}/jazz`,
    driver: { type: "memory" },
    initial: "device",
  });
  cleanups.push(() => device.close());
  const { db, session } = device.getSnapshot().client!;
  await db
    .insert(app.todos, { title: "from the device", owner: session!.user! })
    .wait({ tier: "global" });
  const { issuer: deviceIssuer, subject } = session!.identity!;
  const stated = (extra: Record<string, unknown> = {}) => ({
    account_id: session!.user!,
    issuer: deviceIssuer,
    user_id: subject,
    claims: {},
    authMode: "device-account",
    ...extra,
  });
  const vouched = stated({ deviceAccountVouched: true });
  const peer = peerIdentityForWebSocketAuth(
    JSON.stringify({ backend_secret: "stand-in", backend_session: stated() }),
    new Uint8Array(),
  );

  /** The core's or the backend's first answer to a socket opened with `auth`. */
  const answer = (headers: Record<string, string>, auth: Record<string, unknown>) =>
    new Promise<string>((resolve) => {
      const url = `${origin.replace("http", "ws")}/jazz/apps/${jazz.appId}/ws`;
      const socket = new WebSocket(url, { headers } as never);
      socket.binaryType = "arraybuffer";
      socket.addEventListener("open", () => {
        socket.send(encodeWebSocketPrelude(JSON.stringify(auth), peer));
        socket.send(encodeWebSocketFrameBatch([encodeWireClientHello()]));
      });
      socket.addEventListener("message", (event) => {
        const [frame] = decodeWebSocketFrameBatch(new Uint8Array(event.data as ArrayBuffer));
        resolve(isWireHello(frame!) ? "admitted" : decodeWireError(frame!).message);
        socket.close();
      });
      socket.addEventListener("close", (event) => resolve(`closed ${event.code}`));
    });

  const machine = { authorization: `Bearer ${token}` };
  const secret = { backend_secret: "stand-in" };
  await expect(answer(machine, { ...secret, backend_session: vouched })).resolves.toBe("admitted");
  await expect(answer(machine, { ...secret, backend_session: stated() })).resolves.toMatch(
    /^post_quantum_required/,
  );

  // An ordinary client that says the same: with no credential, as a signed-in
  // user, with a made-up secret, or beside the device's own Ed25519 token.
  const user = { "x-test-user": "alice" };
  await jazz.createAccountFor("alice");
  const own = signToken(device.exportDeviceKey(), { audience: jazz.appId });
  for (const [headers, auth] of [
    [{}, { backend_session: vouched }],
    [user, { backend_session: vouched }],
    [user, { ...secret, backend_session: vouched }],
    [{}, { ...secret, backend_session: vouched }],
    [{}, { jwt_token: own, backend_session: vouched }],
    [{}, { jwt_token: own, deviceAccountVouched: true }],
  ] as Array<[Record<string, string>, Record<string, unknown>]>) {
    await expect(answer(headers, auth), JSON.stringify(auth)).resolves.not.toBe("admitted");
  }
}, 60_000);

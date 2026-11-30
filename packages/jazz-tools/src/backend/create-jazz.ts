import { hasSystemTables } from "../encryption/table-names.js";
import { createHash, createHmac, randomBytes, randomUUID, timingSafeEqual } from "node:crypto";
import { verifyChallenge } from "../local-first-auth/server.js";
import { BACKEND_SIGNING_KEY_ROUTE, backendSigningKeys } from "./signing-key.js";
import type { IncomingMessage, Server, ServerResponse } from "node:http";
import type { Http2SecureServer, Http2Server } from "node:http2";
import type { Duplex } from "node:stream";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import type { JazzCoreSocketEvent } from "jazz-napi";
import { declaresEncryption, keylessBackend } from "../encryption/node-host.js";
import { backendNative, inProcessCore } from "./backend-native.js";
import {
  BINDING_ORIGIN,
  bindingCredential,
  bindingTransport,
  networkTransport,
  refuseRedirect,
  type CoreBinding,
  type CoreTransport,
  type CoreWebSocket,
} from "./core-transport.js";
import { registerInProcessTransport } from "../runtime/in-process-transport.js";
import { accountAppId, localFirstAccountId } from "../accounts/local-first.js";
import { AUTHENTICATE_EXPIRES_AT_MISSING } from "../accounts/registry-client.js";
import { LOCAL_FIRST_JWT_ISSUER, parseJwtPayload } from "../runtime/client-session.js";
import { verifyLocalFirstToken } from "../runtime/local-first-token.js";
import { endpointScope } from "../runtime/client-scope.js";
import { mapAuthReason } from "../runtime/auth-state.js";
import {
  clientHelloFeatures,
  decodeWebSocketFrameBatch,
  decodeWireError,
  encodeAuthFailedBatch,
  encodeWebSocketFrameBatch,
  REAUTHENTICATE_WIRE_MESSAGE_PREFIX,
  type WireErrorReasonName,
} from "../runtime/native-runtime/websocket.js";
import {
  SESSION_RENEWAL_HEADER,
  SESSION_RENEWAL_PRELUDE_FIELD,
  WIRE_FRAME_RENEW,
  decodeRenewFrame,
  encodeRenewSoonFrame,
} from "../runtime/native-runtime/session-renewal-wire.js";
import type {
  BrowserWebSocket,
  WebSocketConstructor,
} from "../runtime/native-runtime/websocket.js";
import {
  STREAM_RECORD_MESSAGE,
  STREAM_RECORD_SESSION,
  StreamRecordReader,
  encodeStreamClose,
  encodeStreamRecord,
} from "../runtime/native-runtime/http-stream-socket.js";
import { resolveSchemaSource } from "../schema-source.js";
import { shippedMigrations } from "../runtime/client-migrations.js";
import { checkRunningBindings } from "../dev/app-files.js";
import { loadBackendApp, provideCodegenNapi, type LoadedBackendApp } from "../dev/codegen-napi.js";
import { BUNDLE_HEADER } from "./admission.js";
import { boundApp } from "../typed-app.js";
import type { CompiledPermissionsMap } from "../schema-permissions.js";
import { publishLoadedDeployment } from "../dev/catalogue.js";
import { DeploymentError } from "../dev/catalogue-api.js";
import type { Session } from "../runtime/context.js";
import type { Db } from "../runtime/db.js";
import type { SessionCore } from "../session/state.js";
import {
  backendDbAttributedTo,
  backendDbForSession,
  openJazzSession,
  type JazzClient,
} from "./create-jazz-session.js";
import { DEFAULT_ENVIRONMENT, type BackendSchemaInput } from "./create-jazz-context.js";
import { openThinSessionClient } from "./thin-session-client.js";
import { asksThinResults, ThinRelay, type ThinTransactionClient } from "./thin-relay.js";
import {
  BackendClientsUnavailable,
  backendClientVerifier,
  type BackendClientTrust,
} from "./backend-clients.js";
import { BACKEND_USER_ISSUER } from "./backend-issuer.js";
import { earlyDb, type EarlyDb } from "./early-db.js";
import {
  checkNamespaceOption,
  checkRegionOption,
  coreName,
  onVercelDeployment,
  onVercelHost,
  openVercelCore,
  refuseVercelAppId,
  refuseVercelName,
  type VercelStoreOptions,
} from "./vercel-store.js";
import { logStoreOpened } from "./store-log.js";

export type {
  VercelNamespace,
  VercelNamespaceContext,
  VercelStoreOptions,
} from "./vercel-store.js";
export { perBranch } from "./vercel-store.js";

import { files, type BlobStore } from "./blobs.js";
import {
  createInspector,
  inspectorSettings,
  newTokenSecret,
  type InspectHook,
  type InspectorOptions,
} from "./inspect.js";
import { createInspectorUi } from "./inspect-ui.js";
import { takeStatedFounding } from "./stated-founding.js";
import type { InspectSessionInfo } from "../inspect/protocol.js";
export type { InspectEvent, InspectGrant, InspectHook, InspectorOptions } from "./inspect.js";
export {
  files,
  s3,
  vercelBlob,
  type BlobStore,
  type S3BlobStore,
  type VercelBlobStore,
} from "./blobs.js";
import {
  AuthenticateExpiresAtError,
  reauthenticateAt,
  sessionDeadline,
  startTimer,
  withCheckedExpiry,
} from "./session-expiry.js";
import { NoJazzAccountError } from "./no-account-error.js";
import {
  deviceAccountSession,
  deviceProofOf,
  isAuthenticationUnavailableError,
  RequestAuthenticationError,
} from "./request-auth.js";
import { optionalPeerImportError } from "./optional-peer.js";
import { closingBeforeDeadline } from "./socket-deadline.js";
import { importWs, vercelUpgradesSockets } from "./ws-peer.js";

type DurableObjectLifecycle = "while-connected" | "hibernate";

/** Where the core keeps its data. */
export type JazzStore =
  | {
      readonly kind: "sqlite";
      readonly path: string;
      readonly blobs: BlobStore;
    }
  | { readonly kind: "memory" }
  | {
      readonly kind: "remote";
      readonly url: string;
      /** The app this core serves. */
      readonly appId: string;
      /** This backend's credential for the core, asked for each request and socket. */
      readonly backendCredential: BackendCredential;
      /** The app's secret, when `remote()` was given one: agent tokens are signed with a key derived from it. */
      readonly secret?: string;
    }
  | {
      readonly kind: "durableObjects";
      readonly lifecycle?: DurableObjectLifecycle;
      /** The Worker's origin, or a label for a binding. */
      readonly url: string;
      /** The core's Durable Object binding, in this Worker. */
      readonly binding?: CoreBinding;
      /**
       * The Worker's `JAZZ_CORE_SECRET`. Absent for a binding without one:
       * the object hands its own to this backend over RPC.
       */
      readonly secret?: string;
    }
  | {
      readonly kind: "vercel";
      readonly options: VercelStoreOptions;
      /**
       * What runs outside a Vercel deployment, e.g. under `next dev`
       * (default: `sqlite({ path: ".jazz/local" })`).
       */
      readonly local: Extract<JazzStore, { kind: "sqlite" | "memory" }>;
    };

/**
 * A SQLite core in this process, kept in the directory `path`. It generates
 * its app id on first start and keeps it in its own file, `<path>/jazz.sqlite`,
 * with the rest of its identity, so a copy of that file is the same store
 * (alpha.65's `jazz-alpha59-alpha60-import` leaves an alpha.59 app's id in
 * `<path>/app-id`, which the first open takes over). To
 * open a copy beside the original, detach it first: `jazz-tools store detach`. Large
 * values' bytes go to `blobs`, by default `files()` in `<path>/blobs`.
 *
 * Only one process can open `path` at a time (it holds `<path>/jazz.lock`
 * while the core is open); a second one fails with "already open". It
 * refuses to start on serverless hosts with no lasting disk (Vercel, AWS
 * Lambda, Netlify): use `vercel()` or `remote()` there.
 */
export function sqlite(options: {
  path: string;
  blobs?: BlobStore;
}): Extract<JazzStore, { kind: "sqlite" }> {
  refuseStoreAppId("sqlite", options);
  const blobs = options.blobs ?? files();
  if (
    blobs !== "sqlite" &&
    (typeof blobs !== "object" || (blobs.kind !== "files" && blobs.kind !== "s3"))
  ) {
    throw new Error('sqlite(): blobs must be files(), s3() or "sqlite"');
  }
  return { kind: "sqlite", path: options.path, blobs };
}

/**
 * An in-memory core in this process: for tests and throwaway previews. Each
 * one is its own store, with a new app id.
 */
export function memory(options?: { appId?: never }): Extract<JazzStore, { kind: "memory" }> {
  refuseStoreAppId("memory", options);
  return { kind: "memory" };
}

/** Stores keep their own app id; one passed from JavaScript is refused, not ignored. */
function refuseStoreAppId(store: string, options: unknown): void {
  if (typeof options === "object" && options !== null && "appId" in options) {
    throw new Error(
      `${store}(): appId is not an option: the store keeps its own app id. To keep an alpha.59 app's id, import its data with \`jazz-alpha59-alpha60-import import --app-id\` from the v2.0.0-alpha.65 release.`,
    );
  }
}

/**
 * The credential this backend presents to its core, fresh for each request
 * and socket: the app's secret, or a token that proves which workload this
 * is (a sync server started with `--trusted-workload-*` accepts its
 * platform's OIDC token, such as a Vercel function's).
 */
export type BackendCredential = () => string | Promise<string>;

/**
 * A core running elsewhere (Jazz Cloud, or a sync server you run), serving
 * the app `appId`, reached from this backend with the app's one secret (its
 * admin secret), or with a `backendCredential` of your own. Browsers still
 * talk only to your backend: it decides who each user is, and the core
 * trusts it to say so. The secret never leaves your server.
 */
export function remote(
  options:
    | { url: string; appId: string; secret: string }
    | { url: string; appId: string; backendCredential: BackendCredential },
): Extract<JazzStore, { kind: "remote" }> {
  const appId = options.appId;
  if (typeof appId !== "string" || !appId.trim()) {
    throw new Error("remote(): appId must name the app the core serves (it is empty)");
  }
  let backendCredential: BackendCredential;
  let secret: string | undefined;
  if ("backendCredential" in options) {
    backendCredential = options.backendCredential;
  } else {
    secret = options.secret;
    if (secret === undefined && "adminSecret" in options) {
      throw new Error(
        "remote(): `adminSecret` and `backendSecret` were replaced by one `secret`, the app's admin secret",
      );
    }
    if (typeof secret !== "string" || !secret.trim()) {
      throw new Error("remote(): secret must be the app's admin secret (it is empty)");
    }
    const given = secret;
    backendCredential = () => given;
  }
  return {
    kind: "remote",
    url: options.url.replace(/\/+$/, ""),
    appId,
    backendCredential,
    ...(secret === undefined ? {} : { secret }),
  };
}

/** The shortest core secret a Durable Object core accepts. */
const DURABLE_OBJECT_SECRET_MIN_LENGTH = 32;
/** The hosts a `durableObjects()` url may reach over plain http. */
const LOOPBACK_HOSTS = new Set(["localhost", "127.0.0.1", "[::1]"]);
/** How long the store waits for the core to name its app. */
const DURABLE_OBJECT_APP_TIMEOUT_MS = 30_000;
/** An app id the core may name: no path separators, dots or line breaks. */
const DURABLE_OBJECT_APP_ID = /^[A-Za-z0-9_-]{1,128}$/;

/**
 * A core running in a Cloudflare Durable Object: one SQLite-backed object per
 * app, in a Worker you deploy that exports `JazzCore` and forwards requests to
 * it with `routeJazzRequest` (both from `jazz-tools/durable-object`). `url` is
 * that Worker's origin (e.g. `https://my-app-jazz.example.workers.dev`) and
 * `secret` its `JAZZ_CORE_SECRET`: a random string of at least 32 characters
 * that stays the same across deployments. The object keeps its own app id,
 * which this backend asks it for when the store opens.
 *
 * With `binding` (the core in this Worker, e.g. `env.JAZZ`), `secret` is
 * optional: without one the object hands this backend its own secret over
 * RPC, which only code holding the binding can call. It is
 * `JAZZ_CORE_SECRET` if the Worker sets one, else a secret the object made
 * on its first start and keeps in its SQLite.
 *
 * Large values' bytes go where the core's Worker puts them, so there is no
 * `blobs` option here: bind an R2 bucket to that Worker as `JAZZ_BLOBS`
 * (recommended), or they stay in the object's SQLite.
 *
 * The core admits only this backend, which holds the secret; browsers keep
 * talking to your backend. A Durable Object core doesn't run thin-client
 * transactions (your backend runs them, as with any core) and has no
 * HTTP-stream fallback for the backend's own sockets.
 *
 * @experimental Durable Object cores are new; the options and the Worker's
 * bindings may still change.
 */
export function durableObjects(
  options: { lifecycle?: DurableObjectLifecycle } & (
    | { url: string; secret: string; appId?: never }
    | { binding: CoreBinding; secret?: string; appId?: never }
  ),
): Extract<JazzStore, { kind: "durableObjects" }> {
  if (typeof options === "object" && options !== null && "appId" in options) {
    throw new Error(
      "durableObjects(): appId is not an option: the store keeps its own app id, in the Worker's Durable Object",
    );
  }
  const lifecycle = options?.lifecycle;
  if (lifecycle !== undefined && lifecycle !== "while-connected" && lifecycle !== "hibernate") {
    throw new TypeError('durableObjects(): lifecycle must be "while-connected" or "hibernate"');
  }
  if (typeof options === "object" && options !== null && "binding" in options) {
    const { binding, secret } = options;
    if (
      typeof binding !== "object" ||
      binding === null ||
      (typeof (binding as { fetch?: unknown }).fetch !== "function" &&
        typeof (binding as { idFromName?: unknown }).idFromName !== "function")
    ) {
      throw new Error(
        "durableObjects(): binding must be the Worker's JazzCore Durable Object binding, e.g. env.JAZZ",
      );
    }
    if (secret !== undefined) checkCoreSecret(secret);
    return {
      kind: "durableObjects",
      url: BINDING_ORIGIN,
      binding,
      ...(secret !== undefined && { secret }),
      ...(lifecycle && { lifecycle }),
    };
  }
  const { url, secret } = (options ?? {}) as { url: string; secret: string };
  let origin: URL | undefined;
  try {
    origin = new URL(url);
  } catch {
    // Refused below.
  }
  if (
    !origin ||
    (origin.protocol !== "https:" && origin.protocol !== "http:") ||
    origin.pathname.replace(/\/+$/, "") !== "" ||
    origin.search ||
    origin.hash
  ) {
    throw new Error(
      `durableObjects(): url must be the Worker's origin, like "https://my-app-jazz.example.workers.dev"; got ${JSON.stringify(url)}`,
    );
  }
  if (origin.username || origin.password) {
    throw new Error(
      "durableObjects(): url must not carry a user name or password; the core secret is the only credential",
    );
  }
  // The secret goes with every request: in the clear only to this machine
  // (`wrangler dev`, tests).
  if (origin.protocol === "http:" && !LOOPBACK_HOSTS.has(origin.hostname)) {
    throw new Error(
      `durableObjects(): url must be https:// (http:// only for localhost, 127.0.0.1 or [::1]); got ${JSON.stringify(url)}`,
    );
  }
  checkCoreSecret(secret);
  return { kind: "durableObjects", url: origin.origin, secret, ...(lifecycle && { lifecycle }) };
}

function checkCoreSecret(secret: unknown): void {
  if (typeof secret !== "string" || secret.length < DURABLE_OBJECT_SECRET_MIN_LENGTH) {
    throw new Error(
      `durableObjects(): secret must be the Worker's JAZZ_CORE_SECRET, a random string of at least ${DURABLE_OBJECT_SECRET_MIN_LENGTH} characters`,
    );
  }
}

/**
 * The `remote()` store a `durableObjects()` store opens as: the Worker's
 * object tells this backend its app id (`GET /app`, with the core secret).
 */
async function durableObjectCore(store: Extract<JazzStore, { kind: "durableObjects" }>) {
  const transport = store.binding ? bindingTransport(store.binding) : networkTransport();
  // A binding without a secret: the object's own, which only a binding reaches.
  const secret = store.secret ?? (await bindingCredential(store.binding!));
  let response: Response;
  let body: { appId?: unknown } | undefined;
  try {
    response = await transport.fetch(`${store.url}/app`, {
      headers: { [CREDENTIAL_HEADER]: secret },
      redirect: "manual",
      signal: AbortSignal.timeout(DURABLE_OBJECT_APP_TIMEOUT_MS),
    });
    await refuseRedirect(store.url, `${store.url}/app`, response, "durableObjects()");
    body = (await response.json().catch(() => undefined)) as typeof body;
  } catch (error) {
    if ((error as { name?: unknown } | null)?.name === "TimeoutError") {
      throw new Error(
        `createJazz: the Durable Object core at ${store.url} did not answer within ${DURABLE_OBJECT_APP_TIMEOUT_MS / 1000}s; this Jazz tries again on its next use`,
        { cause: error },
      );
    }
    throw unreachableCore(store.url, error);
  }
  if (response.status === 401 || response.status === 403) {
    throw new Error(
      `createJazz: the Durable Object core at ${store.url} refused the secret: durableObjects()'s secret must be the Worker's JAZZ_CORE_SECRET`,
    );
  }
  // The id goes into request paths and log lines: only a plain one.
  if (!response.ok || typeof body?.appId !== "string" || !DURABLE_OBJECT_APP_ID.test(body.appId)) {
    throw new Error(
      `createJazz: ${store.url} did not answer as a Jazz Durable Object core (GET /app: ${response.status}); is url the Worker that exports JazzCore, on this jazz-tools version?`,
    );
  }
  return {
    ...remote({ url: store.url, appId: body.appId, secret }),
    transport,
    lifecycle: store.lifecycle,
  };
}

/**
 * The store for apps deployed on Vercel. Use it in dev too: outside a
 * production or preview deployment (`next dev`, `vercel dev`, tests) it runs
 * `local`, by default `sqlite({ path: ".jazz/local" })`.
 *
 * Deployed, it runs a core in a persistent Vercel Sandbox in your own Vercel
 * project, with its data on a Drive, in `region` (required, e.g. `"iad1"`,
 * where earlier versions created every core; fixed at creation, and a
 * different region for an existing core throws). `namespace` (required) says which: the
 * Sandbox is `jazz-<project>-<namespace>`, e.g. one core per environment
 * with `namespace: ({ environment }) => environment`, or production's core
 * and one per preview branch with
 * `namespace: ({ environment, branch }) => environment === "production" ? "production" : perBranch(branch)`.
 * It is created on first use, wakes when a request needs it (about a second)
 * and stops after `idleMs` without requests or sockets. The function's Vercel
 * OIDC token is its only credential, so there are no secrets and no env vars:
 * the core admits only tokens naming the workload its first start pinned
 * (team, project and environment by name), and a deployment of another
 * environment refuses to start or retarget it. All previews share one
 * workload, so preview branches' cores are kept apart, not secured from each
 * other. Anyone with Sandbox access to the project controls its cores. The
 * token comes with each request (it can't be read at module scope), so the
 * core opens on the first request, not when `createJazz` is called; work
 * between requests uses the freshest one seen, and open sockets outlive its
 * expiry. A team or project rename (or
 * a change of OIDC issuer mode) changes the workload: delete `/data/trust` in
 * the Sandbox to re-pin the core. Install `@vercel/sandbox` and
 * `@vercel/functions` next to `jazz-tools`. A deployment of a newer jazz-tools
 * restarts the core on its version, and an older deployment never moves it
 * back. Branch cores are not deleted when a branch merges yet: each keeps its
 * Sandbox and a Drive of up to `maxDriveBytes` until you remove them.
 */
export function vercel(
  options: VercelStoreOptions & { local?: Extract<JazzStore, { kind: "sqlite" | "memory" }> },
): JazzStore {
  // Refused here, not on the first deployed request: in dev the local
  // store runs and would never read them.
  refuseVercelAppId(options ?? {});
  refuseVercelName(options ?? {});
  checkNamespaceOption(options ?? {});
  checkRegionOption(options ?? {});
  const { local, ...rest } = options;
  return { kind: "vercel", options: rest, local: local ?? sqlite({ path: ".jazz/local" }) };
}

function blobOptions(blobs: BlobStore): {
  blobs: "files" | "s3" | "sqlite";
  blobsDir?: string;
  s3Bucket?: string;
  s3Region?: string;
  s3Endpoint?: string;
  s3Prefix?: string;
} {
  if (blobs === "sqlite") return { blobs: "sqlite" };
  if (blobs.kind === "s3") {
    return {
      blobs: "s3",
      ...(blobs.bucket === undefined ? {} : { s3Bucket: blobs.bucket }),
      ...(blobs.region === undefined ? {} : { s3Region: blobs.region }),
      ...(blobs.endpoint === undefined ? {} : { s3Endpoint: blobs.endpoint }),
      ...(blobs.prefix === undefined ? {} : { s3Prefix: blobs.prefix }),
    };
  }
  return { blobs: "files", ...(blobs.dir === undefined ? {} : { blobsDir: blobs.dir }) };
}

declare const localFirstGuestBrand: unique symbol;

/**
 * `authenticate`'s answer for a request from a device account: an account a
 * browser made on its own, before (or without) signing in, as guests have.
 * Return {@link acceptDeviceAccounts} for the requests you let device accounts
 * make; any other answer refuses them.
 */
export interface DeviceAccountsAnswer {
  readonly [localFirstGuestBrand]: true;
}

/**
 * The marker's brand, registered globally like `createJazz`'s store registry:
 * a bundler may load this module more than once (Next dev evaluates it per
 * route), and a shared Jazz must still recognise a marker made by another copy.
 */
const LOCAL_FIRST_GUEST_BRAND = Symbol.for("jazz-tools.acceptDeviceAccounts.guest");

const LOCAL_FIRST_GUEST = Object.freeze({
  [LOCAL_FIRST_GUEST_BRAND]: true,
  kind: "jazz:local-first-guest",
}) as unknown as DeviceAccountsAnswer;

/** Whether `answer` is {@link acceptDeviceAccounts}'s marker, from any copy of this module. */
function isDeviceAccountsAnswer(answer: unknown): answer is DeviceAccountsAnswer {
  return (
    typeof answer === "object" &&
    answer !== null &&
    (answer as Record<symbol, unknown>)[LOCAL_FIRST_GUEST_BRAND] === true
  );
}

/**
 * `authenticate`'s answer, checked: a user must have a string `userId`. Any
 * other answer is a bug in the app's `authenticate`, said so here rather than
 * as a failure from the core about a missing identity.
 */
function checkedUser(answer: unknown): JazzUser {
  const userId = (answer as { userId?: unknown } | null)?.userId;
  if (typeof answer === "object" && answer !== null && typeof userId === "string" && userId !== "")
    return answer as JazzUser;
  throw new TypeError(
    `createJazz: authenticate must return { userId: string, expiresAt: number }, acceptDeviceAccounts(request) or null; it returned ${describeAnswer(answer)}`,
  );
}

/**
 * `authenticate`'s answer for an error message: its shape, never its values,
 * since a wrong answer may well be a token or a session.
 */
function describeAnswer(answer: unknown): string {
  if (typeof answer !== "object" || answer === null) return kindOf(answer);
  const keys = Reflect.ownKeys(answer).map(String);
  const detail =
    "userId" in answer ? `, userId: ${kindOf((answer as { userId?: unknown }).userId)}` : "";
  return `an object with keys [${keys.join(", ")}]${detail}`;
}

function kindOf(value: unknown): string {
  if (value === null || value === undefined) return String(value);
  if (value === "") return "an empty string";
  const type = Array.isArray(value) ? "array" : typeof value;
  return `${/^[aeiou]/.test(type) ? "an" : "a"} ${type}`;
}

/** `request` without the credentials a browser sends with it (its cookies, an `Authorization` header). */
function withoutCredentials(request: Request): Request {
  const headers = new Headers(request.headers);
  headers.delete("cookie");
  headers.delete("authorization");
  return new Request(request.url, { method: request.method, headers });
}

/**
 * Let this request through as a device account, when it comes from one: an
 * account whose key lives on the user's device, with no user in your auth.
 * It's how your app lets people in as guests, and a local-first friendly way
 * to sign in at all. Device accounts are refused unless `authenticate`
 * returns this, since only your permissions stand between them and your
 * data.
 *
 * ```ts
 * authenticate: async (request) => {
 *   const session = await auth.api.getSession({ headers: request.headers });
 *   if (!session) return acceptDeviceAccounts(request);
 *   return {
 *     userId: session.user.id,
 *     expiresAt: Math.floor(session.session.expiresAt.getTime() / 1000),
 *   };
 * },
 * ```
 *
 * An app with no sign-in of its own, where every browser has a device
 * account, passes it as is: `authenticate: acceptDeviceAccounts`.
 *
 * For a request that is not a device account's, it means the same as `null`:
 * no one is signed in.
 *
 * A device account's request may also carry a user's cookie: someone signed
 * in (or up) on that browser, and the device account still uploads its
 * writes before it links to them. Jazz then asks `authenticate` about the
 * request without its cookies and `Authorization` header, so the device
 * account is let in as it would be on its own.
 *
 * This gates device accounts' sync, and their requests to your own routes:
 * `forReqUser` takes the device's proof (`Authorization: Bearer`), and
 * `withAttribution` and `accountFor` do with `{ deviceAccounts: true }`.
 * Linking one to a user who signs up
 * (`linkDeviceAccount()`) is authorised by your sign-in (`authenticate`
 * naming that user) plus the device key's proof of a one-time challenge, so
 * it works even when your app doesn't accept device accounts for sync.
 */
export function acceptDeviceAccounts(_request: Request): DeviceAccountsAnswer {
  return LOCAL_FIRST_GUEST;
}

/** Whether `withAttribution` and `accountFor` take a device account's request. */
export interface DeviceAccountsOption {
  /**
   * Act for (or name) the device account whose proof the request carries,
   * when `authenticate` lets it in (`acceptDeviceAccounts`). Off by default:
   * anyone can make a device account.
   */
  deviceAccounts?: boolean;
}

/** Who the request's user is, as the app's own auth decides. */
export interface JazzUser {
  /** Stable user id in your auth system. Becomes the identity's `sub`. */
  userId: string;
  /** Extra claims your permissions can read through `session.claims`. */
  claims?: Record<string, unknown>;
}

/**
 * The user `authenticate` names, and until when that answer holds.
 */
export interface AuthenticatedUser extends JazzUser {
  /**
   * When this answer stops holding, as Unix time in seconds: your app
   * session's expiry, or its token's `exp`. Required. Shortly before then
   * an open sync session asks its client to connect again, and
   * `authenticate` decides again on that new request, with the client's
   * current cookies or token: a browser on the app's cookie renews its open
   * session over HTTP (through `refresh`, if set) without reconnecting.
   * With `refresh`, return the access token's `exp`, so a sign-out reaches
   * open sessions within its lifetime. Without it, return the expiry of the
   * session the user is signed in with (the one a sign-out ends), not of a
   * short-lived access token nothing refreshes on Jazz's routes.
   */
  expiresAt: number;
}

/**
 * An app's `jazz.permissions.json`, as a backend imports it
 * (`import permissions from "./jazz.permissions.json" with { type: "json" }`).
 * Jazz's Rust loader reads and checks it against the app's bindings.
 */
export type AppPermissionsFile = ({ readonly $schema: string } | { readonly format: number }) &
  Readonly<Record<string, unknown>>;

export interface CreateJazzOptions {
  /** The app, as `jazz.generated.ts` exports it. */
  app: BackendSchemaInput;
  /** The app's `jazz.permissions.json`, imported as JSON. */
  permissions: AppPermissionsFile;
  store: JazzStore;
  /**
   * Decide who sent `request`, with your app's own session (a cookie, a
   * header). Return null for a signed-out request. Jazz calls it when a
   * browser signs in or opens a sync session, and in `forReqUser`.
   *
   * Return when the answer stops holding as `expiresAt` (Unix seconds),
   * which is required: an open sync session asks its client to connect again
   * shortly before then, and Jazz calls `authenticate` again on that new
   * request, with the client's current cookies. Jazz only ever calls it
   * while handling a request, so your framework's request helpers work.
   *
   * Only read and verify the session here; never refresh it. A session that
   * needs refreshing (short access tokens, single-use refresh tokens) is
   * refreshed in `refresh`, which Jazz runs where a response can set the
   * rotated cookie, one window at a time. Keep other auth middleware that
   * refreshes sessions off Jazz's routes (`basePath`): a browser with several
   * windows reaching it at once can race a single-use refresh token and lose
   * the session.
   *
   * ```ts
   * authenticate: async (request) => {
   *   const session = await auth.api.getSession({ headers: request.headers });
   *   if (!session) return null;
   *   return {
   *     userId: session.user.id,
   *     expiresAt: Math.floor(session.session.expiresAt.getTime() / 1000),
   *   };
   * },
   * ```
   *
   * Local-first guests are refused unless it returns
   * `acceptDeviceAccounts(request)` for them; an app with no sign-in passes
   * `authenticate: acceptDeviceAccounts`. Without `authenticate`, only
   * backend code reaches the data.
   */
  authenticate?: (
    request: Request,
  ) =>
    | AuthenticatedUser
    | DeviceAccountsAnswer
    | null
    | Promise<AuthenticatedUser | DeviceAccountsAnswer | null>;
  /**
   * Refresh the app's own session, as middleware: Jazz runs it on the one
   * ordinary request a browser makes to ask who is signed in, before a sync
   * session expires (and on sign-in checks). Call `next` with the request
   * `authenticate` should see (with the refreshed cookie, if you refreshed),
   * and return its response with your rotated `Set-Cookie` added.
   *
   * A browser asks one window at a time, so a single-use refresh token is
   * spent once: the next window's request already carries the new cookie.
   * An open sync session is then renewed in place, without reconnecting,
   * until the expiry `authenticate` returns on that request. So return the
   * access token's `exp` from `authenticate`: a sign-out or ban reaches open
   * sessions within one access token's lifetime (or at once with
   * `jazz.revokeUser`).
   *
   * ```ts
   * refresh: async (request, next) => {
   *   const session = await readSession(request); // your auth's sealed session
   *   // Refresh a token that expires within two minutes: an open session
   *   // renews up to ~90 s before the expiry `authenticate` returned.
   *   if (!session || session.expiresInSeconds > 120) return next(request);
   *   const refreshed = await session.refresh(); // rotates the refresh token
   *   if (!refreshed) return next(request); // `authenticate` then says signed out
   *   const headers = new Headers(request.headers);
   *   headers.set("cookie", `session=${refreshed.cookie}`);
   *   const response = await next(new Request(request, { headers }));
   *   response.headers.append("Set-Cookie", refreshed.setCookie);
   *   return response;
   * },
   * ```
   *
   * Bearer-token clients (React Native, backend clients) don't use it: their
   * token provider refreshes, and each connection asks it for a token.
   */
  refresh?: (
    request: Request,
    next: (request: Request) => Promise<Response>,
  ) => Response | Promise<Response>;
  /** The path Jazz is mounted under. Defaults to `/jazz`. */
  basePath?: string;
  /**
   * The URL browsers reach Jazz at, when a proxy in front of this backend
   * changes the host or path (e.g. pages call `https://app.example.com/api/jazz`
   * and the proxy forwards to `/jazz` here). A browser client is scoped by the
   * URL it uses, so its guests' proofs name that URL. Recommended in
   * production: without it, Jazz accepts the page's own origin (or an
   * `allowedOrigins` entry) and this request's Host, each under `basePath`,
   * and a caller that reaches the backend directly can name any Host. When
   * set, only these URLs are accepted, so list your dev URL too if a dev
   * server uses this backend.
   */
  publicUrl?: string | string[];
  /**
   * The longest a sync session goes without `authenticate` deciding anew:
   * on a renewal request (a browser on your cookie renews its open session
   * in place) or on its client's new connection. Defaults to one hour.
   * A signed-in user's session ends sooner if the `expiresAt` `authenticate`
   * returned comes first; a device account is let in anew each time. So
   * a sign-out elsewhere, a ban or a changed role reaches an open session
   * within this long, or at once with `jazz.revokeUser(userId)`.
   */
  sessionTtlSeconds?: number;
  /**
   * How long an HTTP stream session may reuse `authenticate`'s answer for
   * its client's later sends, in seconds. Defaults to 60. A send asks
   * `authenticate` again sooner if its headers differ from the ones that
   * answer came from, or the answer's `expiresAt` has passed; `revokeUser`
   * ends the session at once either way. So a sign-out elsewhere that left
   * the browser's cookie in place, a ban without `revokeUser`, or a revoked
   * scoped backend credential reaches an open stream session within this
   * long. Pass 0 for an `authenticate` that must run on every request
   * (single-use tokens, per-request rate limits, sessions bound to a
   * client IP). WebSocket sessions authenticate once, when they open.
   */
  streamAuthReuseSeconds?: number;
  /**
   * Removed. Sessions no longer re-check `authenticate` from a timer: each
   * lasts until the `expiresAt` `authenticate` returns, then its client
   * connects again and `authenticate` decides on that new request. To end a
   * user's open sessions now (they signed out elsewhere, or were banned),
   * call `jazz.revokeUser(userId)`.
   */
  recheckSeconds?: never;
  /**
   * What happens to a device account's key once it links to a signed-in
   * user (`linkDeviceAccount()`):
   * - `"keep"` (the default): the key stays an identity of the account, so
   *   the device can still sign in as the guest (e.g. offline) alongside
   *   the linked user.
   * - `"revoke"`: the key is retired. Only the linked user signs in to the
   *   account from then on, so a leaked guest key opens nothing.
   */
  guestKeyAfterLink?: "keep" | "revoke";
  /**
   * Browser origins, besides the backend's own, that may open sync sessions
   * and call sign-in (e.g. `["https://app.example.com"]` when the page is
   * served from another host than the backend). A request from any other
   * origin is refused, so a page elsewhere can't act with your users'
   * cookies.
   */
  allowedOrigins?: string[];
  /**
   * Set when your host upgrades sync sockets itself and hands them to
   * `acceptSocket` (Bun, Deno, uWebSockets, your own `ws` setup). Then a
   * socket that fails to open is retried as a socket, instead of the
   * browser switching to the HTTP stream. `attach()` and `next()` on Vercel
   * know this on their own.
   */
  upgradesSockets?: boolean;
  /**
   * Backend clients: machines outside this main backend (a CI job, a worker
   * elsewhere, a partner's service) that sync through it with their
   * platform's OIDC token instead of a user's session. Each is trusted with
   * {@link trustWorkload}, either as a trusted machine (backend authority,
   * your permissions not checked) or as a scoped machine acting as a user.
   * A request carrying a token from one of these issuers is decided here
   * alone: a token that doesn't verify is refused, never passed on to
   * `authenticate`.
   */
  backendClients?: BackendClientTrust[];
  /**
   * Confirms that this deployment may switch tables it declares
   * `.history("latest")` from full history: their past versions are dropped
   * at each row's next write, for good. Without it, starting a backend whose
   * schema makes that switch fails, naming the tables. Remove it again once
   * the deployment is out.
   */
  allowDroppingHistory?: boolean;
  /**
   * Who may use the Inspector and agent debug access at `<basePath>/inspect`:
   * return `{ by, write? }` for a request that may, null for one that may
   * not.
   *
   * **This grants unlimited access.** Whoever it lets in reads every row of
   * every table, with your permissions not checked, and with `write: true`
   * changes any of them. They can also let agents in, with tokens that last
   * up to a day. Grant it only to people who may see all of your users'
   * data, and where you can, gate it with infrastructure that is separate
   * from your users' sign-in (Vercel deployment protection, Cloudflare
   * Access, a VPN or SSO proxy) rather than a flag on a user account, which
   * one compromised account or one bug in your auth would hand out.
   *
   * Without it, only local development is let in: a request whose socket
   * comes from this machine while NODE_ENV is "development". Only hosts that
   * hand Jazz their Node request (`attach()`, `nodeHandler`) know the socket's
   * address; on others (Next.js route handlers, Hono, Bun, Deno) the default
   * is off, since a Host header proves nothing. A browser is let in only from
   * a page on this machine (by its Origin). A dev proxy that forwards other
   * machines' requests without `X-Forwarded-For` (Vite's `server.proxy`
   * without `xfwd`, on a dev server started with `--host`) makes non-browser
   * clients on those machines look local: pass an `inspect` hook when your
   * dev server is reachable from other machines. Pass `() => null` to turn
   * even the default off.
   */
  inspect?: InspectHook;
  /** Redaction, auditing and agent token settings for {@link inspect}. */
  inspector?: InspectorOptions;
}

/** How long a stream session reuses `authenticate`'s answer by default (`streamAuthReuseSeconds`). */
const DEFAULT_STREAM_AUTH_REUSE_SECONDS = 60;

/**
 * Request headers that differ from send to send without saying who sent it:
 * set per request by proxies, hosts and tracing, or describing the body.
 * Named one by one: every other header counts as a credential, since an
 * app's `authenticate` may read any of them (an identity-aware proxy's
 * `x-forwarded-user`, `cf-access-jwt-assertion`, a client certificate), and
 * a changed one asks `authenticate` again.
 */
const PER_REQUEST_HEADER =
  /^(content-length|content-type|content-encoding|transfer-encoding|date|via|forwarded|traceparent|tracestate|baggage|sentry-trace|x-request-id|x-correlation-id|x-amzn-trace-id|x-cloud-trace-context|x-b3-(traceid|spanid|parentspanid|sampled|flags)|b3|x-real-ip|true-client-ip|x-jazz-stream-key|x-forwarded-(for|host|proto|port|prefix|server)|cf-(ray|ipcountry|visitor|worker|ew-via|cache-status|connecting-ip)|x-vercel-(id|deployment-url|forwarded-for|ip-[a-z-]+|proxied-for|proxy-signature(-ts)?|sc-[a-z-]+|internal-[a-z-]+)|x-matched-path)$/;

/** A digest of what an app's `authenticate` may read off a stream send. */
function streamCredentials(request: Request): string {
  const hash = createHash("sha256").update(request.url).update("\0");
  const names: string[] = [];
  request.headers.forEach((_, name) => {
    if (!PER_REQUEST_HEADER.test(name)) names.push(name);
  });
  for (const name of names.sort()) {
    hash
      .update(name)
      .update("\0")
      .update(request.headers.get(name) ?? "")
      .update("\0");
  }
  return hash.digest("base64url");
}

/** A WebSocket as the `ws` package (and Vercel's `upgradeWebSocket`) hands it over. */
export interface WsLikeSocket {
  send(data: Uint8Array): void;
  close(code?: number, reason?: string): void;
  on(event: "message", listener: (data: unknown, isBinary?: boolean) => void): unknown;
  on(event: "close", listener: () => void): unknown;
  on(event: "error", listener: (error: unknown) => void): unknown;
  /** Stop reading from the client until `resume` (the `ws` package has both). */
  pause?(): void;
  resume?(): void;
}

export interface Jazz {
  /**
   * The app id the store runs as. Known once the store has opened (on first
   * use, or `await jazz.ready()`); reading it before throws.
   */
  readonly appId: string;
  readonly basePath: string;
  /**
   * Open the store now, rather than on first use, and apply the app, schema
   * and permissions: to fail at startup instead of on the first request, or
   * to read `appId`. Resolves to this Jazz.
   */
  ready(): Promise<Jazz>;
  /** Answer one request under `basePath` (sync, sign-in, the HTTP stream). */
  handle(request: Request): Promise<Response>;
  /**
   * Route handlers for a Next.js catch-all route:
   *
   * ```ts
   * // app/jazz/[...path]/route.ts
   * import { jazz } from "@/lib/jazz.server"; // export const jazz = createJazz({ ... })
   *
   * export const { GET, POST, DELETE } = jazz.next();
   * ```
   */
  next(): {
    GET(request: Request): Promise<Response>;
    POST(request: Request): Promise<Response>;
    DELETE(request: Request): Promise<Response>;
  };
  /**
   * Accept sync sockets on a Node HTTP server (needs the `ws` package),
   * such as the one Hono's `serve()` returns. It doesn't open the store:
   * that happens on the first socket or request, and while the store can't
   * open (a remote core that is down) sockets and requests get a 503 the
   * clients retry. Plain requests still go through `nodeHandler` or `handle`.
   */
  attach(server: Server | Http2Server | Http2SecureServer): Promise<void>;
  /** Node `(req, res)` handler for requests under `basePath` (Express, Fastify's raw mode). */
  nodeHandler(req: IncomingMessage, res: ServerResponse, next?: () => void): void;
  /** Bridge an upgraded socket (the `ws` package's shape) to a sync session. */
  acceptSocket(request: Request, socket: WsLikeSocket): void;
  /**
   * The backend's own database, with backend permissions. It works before
   * the store opens: writes return at once and apply as it opens, and reads
   * wait for it.
   */
  readonly db: Db;
  /**
   * The database as the request's user, judged by your permissions. Throws
   * a {@link NoJazzAccountError} (`code: "no_account"`) for a user who has no
   * account yet (see {@link createAccountFor}).
   *
   * When `authenticate` answers {@link acceptDeviceAccounts} for the request,
   * it acts as the device account whose proof the request carries as
   * `Authorization: Bearer <proof>`, from `db.getDeviceAccountProof()`
   * in the browser. The proof is checked as a sync connection's is (its
   * signature, expiry, and an audience of this app or `publicUrl`), and a
   * key a link revoked is refused. A proof that doesn't pass throws a
   * {@link RequestAuthenticationError} (`code: "invalid_device_proof"` or
   * `"device_account_revoked"`); no proof at all is `"signed_out"`. Anyone
   * can make a device account, so a device account's db is only as
   * restricted as your permissions make it, as for its own sync. The db
   * acts while the proof is unexpired (at most an hour): use it for the
   * request.
   */
  forReqUser(request: Request): Promise<Db>;
  /**
   * The Jazz account of the request's signed-in user, or null when
   * `authenticate` names no user or the user has no account yet. For a
   * user, it never creates one (see {@link createAccountFor}). For API
   * routes that act on the user's data with the backend's own `db`.
   *
   * A device account's request (see {@link forReqUser}) answers null, as
   * anyone can make a device account, unless you pass
   * `{ deviceAccounts: true }`: then it names that device account. That
   * creates the account on the core if the device never synced (as its
   * first sync would), and throws for an invalid or revoked proof as
   * `forReqUser` does. Don't treat that answer as "a signed-in user".
   */
  accountFor(request: Request, options?: DeviceAccountsOption): Promise<string | null>;
  /**
   * Create the Jazz account of `userId` (the id your `authenticate` returns
   * for them), or return the one they have. Jazz never creates accounts on
   * its own on the backend: a user gets one when they sign in from a client,
   * when a device account links to them (`linkDeviceAccount()`, so its data
   * becomes theirs), or here. Call it for a user who never
   * opens a client (a webhook, an import, an API-only user) or to seed data
   * before their first visit. A user with an account can no longer link a
   * guest, so don't call it in a sign-up flow whose browser may hold one.
   * Returns the account id.
   */
  createAccountFor(userId: string): Promise<string>;
  /**
   * End `userId`'s open sync sessions now, on every backend instance, as
   * refused: each client asks your backend who is signed in, and signs out
   * if `authenticate` no longer names that user (or reconnects if it still
   * does). Call it from your sign-out handler or your auth provider's
   * session-revoked webhook, so a sign-out reaches open sessions before
   * their `expiresAt`. On serverless hosts the call usually runs on another
   * instance than the user's sessions: it records the revocation at the
   * core, which ends the sessions any instance serves, and refuses those an
   * instance admits afterwards on an `authenticate` answer from before the
   * call (a sign-in still running, or an HTTP stream's reused answer). A
   * sign-in that starts after the call is admitted as usual. Times are
   * compared on your backend instances' clocks.
   *
   * Resolves with how many open sessions it ended on this instance (it
   * can't count the others), once the core has recorded the revocation.
   * Against a core older than this (no session revocation), it ends this
   * instance's sessions only, and warns once: upgrade the core.
   */
  revokeUser(userId: string): Promise<number>;
  /**
   * The backend's own database (backend permissions), with every write
   * stamped as the request's signed-in user: for server actions that do what
   * the user may not do directly, on their behalf.
   *
   * **Your permissions are not checked.** It writes with the backend's full
   * authority; only the attribution is the user's. Check yourself that the
   * user may do what the action does, and keep it in server-only code.
   *
   * Throws a {@link NoJazzAccountError} (`code: "no_account"`) for a user
   * who has no account yet (see {@link createAccountFor}).
   *
   * A device account's request (see {@link forReqUser}) is `signed_out`
   * here, since anyone can make a device account and this db skips your
   * permissions, unless you pass `{ deviceAccounts: true }`: then it is
   * stamped as that device account, with backend authority all the same.
   */
  withAttribution(request: Request, options?: DeviceAccountsOption): Promise<Db>;
  /**
   * Make `to` another identity of the account `from` already uses: after
   * this, `authenticate` returning `to` opens that same account and its data.
   * Call it once your own auth has verified both, as when an anonymous user
   * or a guest (a device account) signs up, or a user adds a second sign-in
   * method. `to` must not have its own account yet. Returns the account id.
   */
  linkIdentity(link: { from: string; to: string }): Promise<{ account: string }>;
  /** Close every session, the backend database and the core. */
  close(): Promise<void>;
}

const DEFAULT_BASE_PATH = "/jazz";
// Routes a browser may reach. Everything else (admin, backend admission,
// shutdown) stays behind this backend.
/** How long a sync session may take to send its sign-in (its first message). */
const PRELUDE_DEADLINE_MS = 30_000;
/** On createJazz's 426 for a socket path: this endpoint serves the HTTP stream. */
const STREAM_AVAILABLE_HEADER = "x-jazz-stream";
/** The answer for a socket path where this host can't upgrade sockets. */
const useHttpStream = () =>
  new Response("WebSocket upgrade not available here; use the HTTP stream", {
    status: 426,
    headers: { [STREAM_AVAILABLE_HEADER]: "1" },
  });
/** The stream session's key, on each send and close (see `openStream`). */
const STREAM_KEY_HEADER = "x-jazz-stream-key";
const PUBLIC_APP_ROUTES = /^\/apps\/[^/]+\/(schemas|schema\/[^/]+)$/;
// What a browser can't hand the core: secrets, a backend credential or the
// access it states, or the core's own mark for sockets a credential vouched for.
// Nor a bearer token: this backend decides who a request is (`authenticate`,
// backend clients), never the core.
const STRIPPED_HEADERS = [
  "authorization",
  "x-jazz-backend-secret",
  "x-jazz-admin-secret",
  "x-jazz-session",
  "x-jazz-backend-credential",
  "x-jazz-backend-access",
  "x-jazz-internal-workload-vouched",
];
const CREDENTIAL_HEADER = "x-jazz-backend-credential";
const ACCESS_HEADER = "x-jazz-backend-access";
// What the secret slots carry to a remote core: the access stated next to
// the backend credential decides what a request gets, not these.
const STAND_IN_SECRET = "stated-by-backend-credential";

/**
 * The app's secret, when this backend holds it: `remote()`'s `secret`, or
 * an in-process core's own. A core reached with a backend credential holds
 * only {@link STAND_IN_SECRET}, which is no secret.
 */
function appSecretOf(store: JazzStore, core: { adminSecret: string }): string | undefined {
  if (store.kind === "remote" && store.secret) return store.secret;
  return core.adminSecret === STAND_IN_SECRET ? undefined : core.adminSecret;
}

/**
 * The refusal of every local-first identity by a core that admits none: one
 * an older jazz-tools started with local-first auth off (cores have no such
 * switch since 2.0.0-alpha.62), or a Jazz Cloud app's with it turned off.
 */
const LOCAL_FIRST_AUTH_DISABLED = "local_first_auth_disabled";
/** The core's answer for an identity it refuses: one a link retired, or a revoked user. */
const IDENTITY_NOT_AUTHORIZED = "identity_not_authorized";
/**
 * What such a core tells a guest's session (jazz-server's
 * `LOCAL_FIRST_AUTH_DISABLED_MESSAGE` before 2.0.0-alpha.62).
 */
const CORE_REFUSES_GUESTS = "Local-first auth is not enabled";
// The core's refusal of a user session `jazz.revokeUser` ended: an
// `auth_failed` / `after_auth` error frame with its `SESSION_REVOKED`
// message. Batches larger than an error batch can be aren't decoded.
const CORE_REVOKED_SESSION = "session revoked: jazz.revokeUser ended this user's sessions";
const CORE_REVOKED_BATCH_MAX_BYTES = 512;
// `WireFrame::Error`'s postcard tag, the first byte of its frame.
const WIRE_FRAME_ERROR_TAG = 1;

/**
 * Whether a core→client batch is the core ending the session as revoked.
 * Only a decoded error frame counts: row data that happens to contain the
 * message (any user can write it) never does.
 */
function isCoreRevocation(data: Uint8Array): boolean {
  if (data.byteLength > CORE_REVOKED_BATCH_MAX_BYTES) return false;
  let frames: Uint8Array[];
  try {
    frames = decodeWebSocketFrameBatch(data);
  } catch {
    return false;
  }
  return frames.some((frame) => {
    if (frame[0] !== WIRE_FRAME_ERROR_TAG) return false;
    try {
      const error = decodeWireError(frame);
      return (
        error.code === "auth_failed" &&
        error.retry === "after_auth" &&
        error.message === CORE_REVOKED_SESSION
      );
    } catch {
      return false;
    }
  });
}
// What a browser's request to a public route carries on to a remote core:
// never its cookies or its app session.
const REMOTE_FORWARDED_HEADERS = ["accept", "content-type", "if-none-match"];
const MAX_STREAM_MESSAGE_BYTES = 2 * 1024 * 1024;
/**
 * Bytes a session's client may have sent that the core has not taken yet.
 * A transport that waits for the core stays well under it; past it, the
 * client ignored flow control and its session ends.
 */
const MAX_WAITING_SESSION_BYTES = 32 * 1024 * 1024;

interface CoreReply {
  status: number;
  headers: string[][];
  body: Uint8Array;
}

/** One sync session on the core. */
export interface CoreSocket {
  /** False once the session ended. */
  send(data: Uint8Array): boolean;
  /**
   * `send`, resolving once the session has read enough of the messages
   * before it, so a host that awaits it holds a fast client back. A core
   * without it takes `send`'s word. Don't call `send` while a
   * `sendWithRoom` is pending: it can overtake the waiting message.
   */
  sendWithRoom?(data: Uint8Array): Promise<boolean>;
  close(): void;
  /**
   * Resolves once the session reaches the core. A session that never does
   * ends with its close event instead, and this stays pending. Without it,
   * the session counts as open at once (a core in this process).
   */
  readonly opened?: Promise<void>;
}

/**
 * The access this backend states for a request or socket: `admin` (schema,
 * permissions and account admin calls), `backend` (its own client, and
 * sessions it vouches for) or `session` (a guest's session, or a public
 * route, relayed as is).
 */
type BackendAccess = "admin" | "backend" | "session";

/** The core this backend fronts: in this process, or reached over the network. */
interface Core {
  /**
   * The app the core serves: the one `remote()` names, or the id an
   * in-process or Vercel core keeps with its data.
   */
  readonly appId: string;
  /** What an in-process SQLite core keeps for signing agent tokens. */
  readonly tokenSecret?: string;
  /** Where this process's own clients reach it. */
  readonly serverUrl: string;
  /**
   * What requests and preludes carry in their secret slots: the core's own
   * secrets in this process. A remote core replaces them by the `access`
   * stated next to the backend credential.
   */
  readonly adminSecret: string;
  readonly backendSecret: string;
  handle(
    method: string,
    path: string,
    headers: string[][],
    body: Uint8Array,
    access?: BackendAccess,
  ): Promise<CoreReply>;
  openSocket(
    headers: string[][],
    onEvent: (error: Error | null, event: JazzCoreSocketEvent) => void,
    access?: BackendAccess,
  ): CoreSocket;
  close(): Promise<void>;
}

/** What `inspector` is when createJazz isn't given one: one object, so the Inspector reads it once. */
const NO_INSPECTOR_OPTIONS: InspectorOptions = Object.freeze({});

/** The peer address of requests that came through a Node handler, where Jazz can know it. */
const remoteAddresses = new WeakMap<Request, string>();

function headerPairs(headers: Headers): string[][] {
  const pairs: string[][] = [];
  headers.forEach((value, name) => {
    if (!STRIPPED_HEADERS.includes(name.toLowerCase())) pairs.push([name, value]);
  });
  return pairs;
}

function coreResponse(response: {
  status: number;
  headers: string[][];
  body: Uint8Array;
}): Response {
  const headers = new Headers();
  for (const [name, value] of response.headers) headers.append(name!, value!);
  const nullBody = response.status === 204 || response.status === 304;
  return new Response(nullBody ? null : (response.body as BodyInit), {
    status: response.status,
    headers,
  });
}

function toBytes(data: unknown): Uint8Array {
  if (data instanceof Uint8Array) return data;
  if (data instanceof ArrayBuffer) return new Uint8Array(data);
  if (Array.isArray(data)) return Buffer.concat(data as Uint8Array[]);
  if (typeof data === "string") return new TextEncoder().encode(data);
  throw new Error("unsupported socket message");
}

function arrayBufferOf(bytes: Uint8Array): ArrayBuffer {
  return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength) as ArrayBuffer;
}

/** A WebSocket-shaped session on the core, for clients in this process. */
function inProcessWebSocket(
  open: (
    url: string,
    onEvent: (error: Error | null, event: JazzCoreSocketEvent) => void,
  ) => CoreSocket,
): WebSocketConstructor {
  return class InProcessSocket implements BrowserWebSocket {
    binaryType: "arraybuffer" | "blob" = "arraybuffer";
    readyState = 0;
    private readonly listeners = new Map<string, Array<(event?: any) => void>>();
    private session: CoreSocket | undefined;

    constructor(url: string) {
      queueMicrotask(() => {
        if (this.readyState !== 0) return;
        try {
          this.session = open(url, (error, event) => this.onCoreEvent(error, event));
        } catch (error) {
          this.emit("error", error);
          this.finish(1011, error instanceof Error ? error.message : String(error));
          return;
        }
        // Open only once the core's side is: a session that never reaches
        // the core then closes without having opened, which a client (and
        // the vercel() store's waking socket) can tell from a session that
        // dropped.
        const opened = this.session.opened;
        if (!opened) return this.markOpen();
        void opened.then(() => this.markOpen());
      });
    }

    private markOpen(): void {
      if (this.readyState !== 0) return;
      this.readyState = 1;
      this.emit("open");
    }

    addEventListener(type: string, listener: (event?: any) => void): void {
      const list = this.listeners.get(type) ?? [];
      list.push(listener);
      this.listeners.set(type, list);
    }

    send(data: Uint8Array | string): void {
      if (this.readyState !== 1 || !this.session) throw new Error("socket is not open");
      // Like a socket's own buffer: messages wait here, in order, until the
      // core has room, so this client's pace is the core's.
      this.outbox.push(toBytes(data));
      void this.drain();
    }

    private readonly outbox: Uint8Array[] = [];
    private draining = false;

    private async drain(): Promise<void> {
      if (this.draining) return;
      this.draining = true;
      try {
        while (this.outbox.length > 0 && this.readyState === 1 && this.session) {
          const data = this.outbox.shift()!;
          const sent = this.session.sendWithRoom
            ? await this.session.sendWithRoom(data)
            : this.session.send(data);
          if (!sent) break;
        }
      } catch (error) {
        this.emit("error", error);
        this.close();
      } finally {
        this.draining = false;
      }
    }

    close(): void {
      if (this.readyState >= 2) return;
      this.session?.close();
      this.finish(1000, "client closed");
    }

    private onCoreEvent(error: Error | null, event: JazzCoreSocketEvent): void {
      if (error) {
        this.emit("error", error);
        this.finish(1011, error.message);
      } else if (event.kind === "message" && event.data) {
        this.emit("message", { data: arrayBufferOf(event.data) });
      } else if (event.kind === "close") {
        this.finish(event.code ?? 1000, event.reason ?? "");
      }
    }

    private emit(type: string, event?: unknown): void {
      for (const listener of this.listeners.get(type) ?? []) listener(event);
    }

    private finish(code: number, reason: string): void {
      if (this.readyState >= 2) return;
      this.readyState = 3;
      this.emit("close", { code, reason });
    }
  };
}

/** The app's schema versions, migrations and permissions, as its code declares them. */
async function applyBundle(
  origin: string,
  options: {
    appId: string;
    adminSecret: string;
    /** What the Rust loader built from the app's bindings and jazz.permissions.json. */
    loaded: LoadedBackendApp;
    allowDroppingHistory?: boolean;
    /** A test harness's backend: print no warnings. */
    quiet?: boolean;
  },
): Promise<string> {
  // Published, never activated: this backend's sessions are pinned to its
  // bundle, so deployments of the app serve side by side and a rollback is
  // publishing the older bundle again.
  const deployed = await publishLoadedDeployment(
    {
      appId: options.appId,
      serverUrl: origin,
      adminSecret: options.adminSecret,
      allowDroppingHistory: options.allowDroppingHistory,
    },
    options.loaded,
  ).catch((error: unknown) => {
    // A core without `/bundles` predates per-deployment permissions; it
    // must not be handed a deployment it would activate for every backend.
    if (error instanceof DeploymentError && (error.status === 404 || error.status === 405)) {
      throw new Error(
        "createJazz: the sync server predates per-deployment permissions bundles; upgrade it before this backend",
        { cause: error },
      );
    }
    throw error;
  });
  // An older core answers a publish without the bundle it made.
  if (!deployed.bundle) {
    throw new Error("createJazz: the core did not publish a permissions bundle; upgrade it");
  }
  // The loader's own warnings were printed when the permissions loaded; the
  // rest (tables without policies) are the publish's.
  if (!options.quiet) {
    for (const warning of deployed.warnings ?? []) {
      if (!options.loaded.warnings.includes(warning)) console.warn(`jazz: ${warning}`);
    }
  }
  return deployed.bundle;
}

/**
 * `socket`, its first frame (the prelude) pinned to the published bundle
 * this backend serves with. The core honours the pin only on this backend's
 * word, so whatever bundle a browser stated is replaced.
 */
export function pinnedSocket(socket: CoreSocket, bundle: () => string | undefined): CoreSocket {
  let first = true;
  /** `data`, with the pin stamped into the prelude; null if it can't be. */
  const pin = (data: Uint8Array): Uint8Array | null => {
    if (!first) return data;
    first = false;
    const pinned = withBundle(data, bundle());
    // A prelude the pin cannot be stamped into would open unpinned.
    if (pinned === null) socket.close();
    return pinned;
  };
  return {
    send(data) {
      const pinned = pin(data);
      return pinned !== null && socket.send(pinned);
    },
    async sendWithRoom(data) {
      const pinned = pin(data);
      if (pinned === null) return false;
      return socket.sendWithRoom ? socket.sendWithRoom(pinned) : socket.send(pinned);
    },
    close: () => socket.close(),
    ...(socket.opened ? { opened: socket.opened } : {}),
  };
}

/**
 * `prelude` pinned to `bundle`, or with no pin while none is published yet
 * (the backend's own sockets while it boots): a bundle a browser stated
 * never reaches the core. `null` when the prelude is not a JSON object.
 */
function withBundle(prelude: Uint8Array, bundle: string | undefined): Uint8Array | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(new TextDecoder().decode(prelude));
  } catch {
    return null;
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
  const { bundle: _stated, ...rest } = parsed as Record<string, unknown>;
  return new TextEncoder().encode(
    JSON.stringify(bundle === undefined ? rest : { ...rest, bundle }),
  );
}

/** `bundle` is the published bundle every socket the core opens is pinned to. */
async function openInProcessCore(
  store: Extract<JazzStore, { kind: "sqlite" | "memory" }>,
  bundle: () => string | undefined,
): Promise<Core> {
  const backendSecret = randomBytes(32).toString("base64url");
  const adminSecret = randomBytes(32).toString("base64url");
  // The core holds `<path>/jazz.lock` with an OS lock while it's open.
  if (store.kind === "sqlite") refuseServerlessDisk(store.path);
  // A SQLite store keeps its app id in its own file: a new one on first
  // start, so the app's identities stay the same across restarts (and
  // restores of the file) without the app naming an id.
  const core = await inProcessCore(store.kind).open({
    ...(store.kind === "sqlite" ? {} : { appId: randomUUID() }),
    backendSecret,
    adminSecret,
    ...(store.kind === "sqlite"
      ? { dataDir: store.path, ...blobOptions(store.blobs) }
      : { inMemory: true }),
  });
  const handle = async (method: string, path: string, headers: string[][], body: Uint8Array) =>
    core.handle(method, path, headers, Buffer.from(body));
  const serverUrl = `http://jazz-${randomUUID()}.invalid`;
  const unregister = registerInProcessTransport(serverUrl, {
    fetch: async (input, init) => {
      const request = new Request(input, init);
      const url = new URL(request.url);
      return coreResponse(
        await handle(
          request.method,
          url.pathname + url.search,
          [...request.headers].map(([name, value]) => [name, value]),
          new Uint8Array(await request.arrayBuffer()),
        ),
      );
    },
    // This process's own clients: no handshake deadline, as a burst of
    // synchronous writes right after one opens holds its Hello back.
    WebSocket: inProcessWebSocket((_url, onEvent) =>
      pinnedSocket(core.openInProcessSocket(onEvent), bundle),
    ),
  });
  const appId = core.appId;
  const opened: Core = {
    appId,
    ...(core.tokenSecret == null ? {} : { tokenSecret: core.tokenSecret }),
    serverUrl,
    adminSecret,
    backendSecret,
    handle,
    openSocket: (headers, onEvent) => pinnedSocket(core.openSocket(headers, onEvent), bundle),
    async close() {
      unregister();
      await core.close();
    },
  };
  return opened;
}

/**
 * Serverless functions have no disk that outlives an instance (or none
 * writable at all), so a sqlite store there loses data silently.
 */
function refuseServerlessDisk(dir: string): void {
  const host = onVercelHost()
    ? "Vercel"
    : process.env.AWS_LAMBDA_FUNCTION_NAME
      ? "AWS Lambda"
      : process.env.NETLIFY
        ? "Netlify"
        : undefined;
  if (!host) return;
  throw new Error(
    `sqlite({ path: ${JSON.stringify(dir)} }) can't keep data on ${host}: its functions have no lasting disk. ` +
      (host === "Vercel" ? "Use vercel(), whose local store runs sqlite() in dev, or " : "Use ") +
      "remote({ url, appId, secret }) to a sync server or Jazz Cloud.",
  );
}

/** The access a request from this process's own clients asks for, by the secret slot it fills. */
function accessOffered(headers: Headers): BackendAccess {
  if (headers.has("x-jazz-admin-secret")) return "admin";
  if (headers.has("x-jazz-backend-secret")) return "backend";
  return "session";
}

/**
 * A core reached over the network. Every request and socket carries the
 * backend credential and the access it states; a core that trusts a workload
 * admits nothing else, and either way the secrets a request offers itself
 * never count next to it. `secrets` fill the secret slots (stand-ins unless
 * the caller holds the real ones).
 */
function openRemoteCore(
  appId: string,
  target: {
    url: string;
    backendCredential: BackendCredential;
    secrets?: { adminSecret: string; backendSecret: string };
    transport?: CoreTransport;
    lifecycle?: DurableObjectLifecycle;
  },
  bundle: () => string | undefined,
): Core {
  const socketUrl = `${target.url.replace(/^http/, "ws")}/apps/${encodeURIComponent(appId)}/ws`;
  const transport = target.transport ?? networkTransport();
  const credentialHeaders = async (access: BackendAccess): Promise<string[][]> => {
    const credential = await target.backendCredential();
    if (typeof credential !== "string" || !credential) {
      throw new Error("backendCredential() returned no credential");
    }
    return access === "session"
      ? [[CREDENTIAL_HEADER, credential]]
      : [
          [CREDENTIAL_HEADER, credential],
          [ACCESS_HEADER, access],
        ];
  };
  const withoutStated = (headers: string[][]) =>
    headers.filter(([name]) => {
      const lower = name!.toLowerCase();
      return lower !== CREDENTIAL_HEADER && lower !== ACCESS_HEADER;
    });

  const core: Core = {
    appId,
    serverUrl: `http://jazz-remote-${randomUUID()}.invalid`,
    adminSecret: target.secrets?.adminSecret ?? STAND_IN_SECRET,
    backendSecret: target.secrets?.backendSecret ?? STAND_IN_SECRET,
    async handle(method, path, headers, body, access = "session") {
      const requestUrl = `${target.url}${path}`;
      const response = await transport.fetch(requestUrl, {
        method,
        // The request carries this backend's credential: never to another
        // URL. ("manual", not "error", which workerd doesn't implement.)
        redirect: "manual",
        headers: [...withoutStated(headers), ...(await credentialHeaders(access))].map(
          ([name, value]) => [name!, value!] as [string, string],
        ),
        ...(method === "GET" || method === "HEAD" ? {} : { body: body as BodyInit }),
      });
      await refuseRedirect(target.url, requestUrl, response);
      const replyHeaders: string[][] = [];
      response.headers.forEach((value, name) => {
        // fetch already decoded the body.
        if (name !== "content-encoding" && name !== "content-length") {
          replyHeaders.push([name, value]);
        }
      });
      return {
        status: response.status,
        headers: replyHeaders,
        body: new Uint8Array(await response.arrayBuffer()),
      };
    },
    openSocket: (_headers, onEvent, access = "session") =>
      pinnedSocket(connect(socketUrl, onEvent, access), bundle),
    async close() {
      unregister();
    },
  };
  // Browsers' own headers stay here: the core sees only this backend.
  function connect(
    url: string,
    onEvent: (error: Error | null, event: JazzCoreSocketEvent) => void,
    access: BackendAccess,
  ): CoreSocket {
    let ws: CoreWebSocket | undefined;
    const queued: Uint8Array[] = [];
    let ended = false;
    let markOpened!: () => void;
    const opened = new Promise<void>((resolve) => {
      markOpened = resolve;
    });
    const finish = (code: number, reason: string) => {
      if (ended) return;
      ended = true;
      onEvent(null, { kind: "close", code, reason });
    };
    credentialHeaders(access)
      .then((headers) => {
        if (ended) return;
        if (target.lifecycle === "hibernate")
          headers.push(["x-jazz-socket-lifecycle", "hibernate"]);
        ws = transport.openWebSocket(url, Object.fromEntries(headers));
        ws.binaryType = "arraybuffer";
        ws.addEventListener("open", () => {
          for (const data of queued.splice(0)) ws!.send(data as Uint8Array<ArrayBuffer>);
          if (!ended) markOpened();
        });
        ws.addEventListener("message", (event) => {
          const data =
            typeof event.data === "string"
              ? new TextEncoder().encode(event.data)
              : new Uint8Array(event.data as ArrayBuffer);
          onEvent(null, { kind: "message", data });
        });
        ws.addEventListener("close", (event) => finish(event.code, event.reason));
        // A socket that never connects (the core is down or restarting) can
        // report only the error, and stay CONNECTING: without this, the link
        // waits on it forever instead of retrying.
        ws.addEventListener("error", () => {
          finish(1006, "connection to the core failed");
          try {
            ws?.close();
          } catch {
            // Already closing.
          }
        });
      })
      // A failing credential hook, or a socket that can't even be created.
      .catch((error: unknown) =>
        finish(1011, error instanceof Error ? error.message : "no backend credential"),
      );
    return {
      send(data) {
        if (ended) return false;
        if (ws?.readyState === 1) ws.send(data as Uint8Array<ArrayBuffer>);
        else queued.push(data);
        return true;
      },
      close() {
        ended = true;
        ws?.close();
      },
      opened,
    };
  }
  // This process's own clients (the backend's session) reach the core
  // through an in-process origin, so they present the credential too.
  const unregister = registerInProcessTransport(core.serverUrl, {
    fetch: async (input, init) => {
      const request = new Request(input, init);
      const url = new URL(request.url);
      const headers: string[][] = [];
      request.headers.forEach((value, name) => headers.push([name, value]));
      return coreResponse(
        await core.handle(
          request.method,
          url.pathname + url.search,
          headers,
          new Uint8Array(await request.arrayBuffer()),
          accessOffered(request.headers),
        ),
      );
    },
    WebSocket: inProcessWebSocket((url, onEvent) => {
      const { pathname, search } = new URL(url);
      return pinnedSocket(
        connect(`${target.url.replace(/^http/, "ws")}${pathname}${search}`, onEvent, "backend"),
        bundle,
      );
    }),
  });
  return core;
}

/**
 * A request `authenticate` names no user for: what an app answers with 401.
 * (A throwing `authenticate` passes its own error through instead.)
 */
function signedOut(operation: string): RequestAuthenticationError {
  return new RequestAuthenticationError(`${operation}: the request has no signed-in user`, {
    code: "signed_out",
  });
}

/** How long `close()` waits for pending writes to reach the core. */
const CLOSE_SYNC_TIMEOUT_MS = 10_000;

/** What `createJazz` derives from its options, checked when it is called. */
interface JazzSettings {
  basePath: string;
  publicUrls: string[];
  allowedOrigins: Set<string>;
}

function jazzSettings(options: CreateJazzOptions): JazzSettings {
  if ((options as { recheckSeconds?: unknown }).recheckSeconds !== undefined)
    throw new Error(
      "createJazz: recheckSeconds was removed. A sync session now lasts until the expiresAt your authenticate returns, and then authenticates again on its client's new connection; to end a user's sessions at once, call jazz.revokeUser(userId).",
    );
  const reuse = options.streamAuthReuseSeconds;
  if (reuse !== undefined && !(typeof reuse === "number" && reuse >= 0 && Number.isFinite(reuse)))
    throw new Error(
      `createJazz: streamAuthReuseSeconds must be a number of seconds, 0 or more; got ${JSON.stringify(reuse)}`,
    );
  const basePath = (options.basePath ?? DEFAULT_BASE_PATH).replace(/\/+$/, "");
  const publicUrls = [options.publicUrl ?? []].flat().map((value) => {
    try {
      // The same form a browser client scopes itself by (`clientScope`).
      if (!/^(https?|wss?):\/\//.test(value)) throw new Error("relative");
      return endpointScope(value);
    } catch {
      throw new Error(
        `createJazz: publicUrl ${JSON.stringify(value)} is not an absolute URL like "https://app.example.com/jazz"`,
      );
    }
  });
  const allowedOrigins = new Set(
    (options.allowedOrigins ?? []).map((origin) => {
      let parsed: string | undefined;
      try {
        parsed = new URL(origin).origin;
      } catch {
        // Not a URL: refused below.
      }
      // "localhost:3000" parses with an opaque "null" origin, which would let
      // sandboxed iframes and file:// pages through.
      if (!parsed || parsed === "null") {
        throw new Error(
          `createJazz: allowedOrigins entry ${JSON.stringify(origin)} is not an origin like "https://app.example.com"`,
        );
      }
      return parsed;
    }),
  );
  if ("appId" in options) {
    throw new Error(
      "createJazz(): appId moved to the store: remote({ url, appId, secret }) names the app it serves, and sqlite(), memory() and vercel() keep their own id.",
    );
  }
  return { basePath, publicUrls, allowedOrigins };
}

/** The store this process runs: `vercel()` outside a Vercel deployment runs its `local` store. */
function runningStore(store: JazzStore): JazzStore {
  return store.kind === "vercel" && !onVercelDeployment() ? store.local : store;
}

/** The line a store logs when it opens (a `vercel()` core logs its own). */
function storeOpenedLine(
  store: Exclude<JazzStore, { kind: "vercel" | "durableObjects" }>,
  provider: JazzStore["kind"],
): string {
  if (store.kind === "sqlite") return `jazz: store sqlite at ${store.path}`;
  if (store.kind === "memory") return "jazz: store memory (its data lasts as long as this process)";
  return `jazz: store ${provider} at ${store.url} (app ${store.appId})`;
}

/** A Jazz with its store open: what a `createJazz` facade hands each call to. */
interface OpenedJazz extends Omit<Jazz, "ready" | "db" | "attach"> {
  readonly db: Db;
  /** Take over a sync socket's upgrade request that an attached server received. */
  upgrade(wss: SocketUpgrader, req: IncomingMessage, socket: Duplex, head: Buffer): void;
  /** A server is attached: socket upgrades work on this host. */
  markAttached(): void;
  /** Apply a later `createJazz` call's app, permissions and options to this open store. */
  reload(options: CreateJazzOptions): Promise<void>;
}

/**
 * Open `store` and apply the schema, migrations and permissions `options`
 * declare to its core.
 */
async function openJazz(initial: CreateJazzOptions, opening: JazzStore): Promise<OpenedJazz> {
  await compiledApp(initial);
  const store = opening.kind === "durableObjects" ? await durableObjectCore(opening) : opening;
  let options = initial;
  let { basePath, publicUrls, allowedOrigins } = jazzSettings(options);
  // The bundle this backend published: every socket to the core carries it,
  // and the core governs this backend's sessions by its permissions alone.
  let pin: string | undefined;
  const bundle = () => pin;
  const core =
    store.kind === "remote"
      ? openRemoteCore(store.appId, store, bundle)
      : store.kind === "vercel"
        ? await openVercelCore({
            options: store.options,
            // The function's OIDC token is the core's only credential.
            openRemote: ({ appId, url, backendCredential }) =>
              openRemoteCore(appId, { url, backendCredential }, bundle),
          })
        : await openInProcessCore(store, bundle);
  // A vercel() core says which it opened itself.
  if (store.kind !== "vercel") logStoreOpened(storeOpenedLine(store, opening.kind));
  const appId = core.appId;
  // The environment the backend's own session opens the app in; the
  // clients serving thin sessions' transactions build their keyless hooks
  // for the same one.
  const environment = DEFAULT_ENVIRONMENT;
  const issuer = BACKEND_USER_ISSUER;
  // An in-memory store's agent tokens last as long as its data: this process.
  const memoryTokenSecret = newTokenSecret();

  /** Publish `next`'s bundle: what it is pinned by. Publishing one already published changes nothing. */
  const publish = async (next: CreateJazzOptions) => {
    return applyBundle(core.serverUrl, {
      ...next,
      loaded: await compiledApp(next),
      appId,
      adminSecret: core.adminSecret,
      quiet: testHarnessOptions.has(next),
    });
  };

  /** Publish `next`'s bundle and open the backend's own session on it. */
  async function backendSession(
    next: CreateJazzOptions,
    published?: string,
  ): Promise<{ session: SessionCore<JazzClient>; client: JazzClient }> {
    pin = published ?? (await publish(next));
    const session = await openJazzSession({
      appId,
      env: environment,
      app: next.app,
      permissions: compiledPermissionsOf(next),
      serverUrl: core.serverUrl,
      driver: { type: "memory" },
      initial: { backendSecret: core.backendSecret },
    });
    const opened = session.getSnapshot();
    if (opened.status !== "ready" || !opened.client) {
      await session.close();
      throw opened.error ?? new Error(`Jazz backend session did not open (${opened.status})`);
    }
    return { session, client: opened.client };
  }

  let session: SessionCore<JazzClient>;
  let backend: JazzClient;
  try {
    ({ session, client: backend } = await backendSession(options));
  } catch (error) {
    await core.close();
    throw store.kind === "remote" ? unreachableCore(store.url, error) : error;
  }

  let backendClients = backendClientVerifier(options.backendClients ?? []);

  /**
   * A later `createJazz` for this store (a dev server's hot reload): publish
   * its bundle, move the backend's own database to it, and read its options
   * from now on. Open sync sessions stay; the core reconnects those pinned
   * to the old bundle.
   */
  async function reload(next: CreateJazzOptions): Promise<void> {
    const settings = jazzSettings(next);
    inspectorSettings(next.inspector ?? NO_INSPECTOR_OPTIONS);
    // The same app and permissions (a reload of a module that imports them
    // unchanged, or a hot reload that rebuilt equal ones): the bundle, and
    // the backend's session with its writes and `forReqUser` dbs, stay.
    if (next.app !== options.app || next.permissions !== options.permissions) {
      const published = await publish(next);
      if (published !== pin) {
        const previousPin = pin;
        let fresh: { session: SessionCore<JazzClient>; client: JazzClient };
        try {
          fresh = await backendSession(next, published);
        } catch (error) {
          pin = previousPin;
          throw error;
        }
        retire(session);
        ({ session, client: backend } = fresh);
      }
    }
    options = next;
    ({ basePath, publicUrls, allowedOrigins } = settings);
    backendClients = backendClientVerifier(next.backendClients ?? []);
    upgradesSockets = attached || (next.upgradesSockets ?? false);
  }

  /**
   * Sessions a reload replaced. Each stays open for
   * `RETIRED_SESSION_GRACE_MS`, so the writes it has in flight and the
   * `forReqUser` dbs requests still hold finish, then closes (draining its
   * writes); a close of this Jazz closes those left.
   */
  const retiring = new Set<() => Promise<void>>();
  function retire(old: SessionCore<JazzClient>): void {
    let closed: Promise<void> | undefined;
    const closeOld = (): Promise<void> => {
      clearTimeout(timer);
      return (closed ??= old
        .close()
        .catch((error: unknown) => console.error("jazz: a retired session did not close", error))
        .finally(() => retiring.delete(closeOld)));
    };
    const timer = setTimeout(closeOld, RETIRED_SESSION_GRACE_MS);
    (timer as { unref?: () => void }).unref?.();
    retiring.add(closeOld);
  }

  // An `authenticate` that returns expired answers, or none at all, is a
  // bug in the app: said once per process.
  let warnedExpiredAnswer = false;
  function warnExpiredAnswer() {
    if (warnedExpiredAnswer) return;
    warnedExpiredAnswer = true;
    console.error(
      "createJazz: authenticate named a user with an expiresAt in the past, so Jazz treats them as signed out. Return the expiry of the session the user is signed in with (the one a sign-out ends), in Unix seconds, not of a short-lived access token.",
    );
  }
  let warnedMissingExpiry = false;
  function warnMissingExpiry(error: Error) {
    if (warnedMissingExpiry) return;
    warnedMissingExpiry = true;
    console.error(error.message);
  }

  /**
   * Who sent `request`: a scoped backend client's user, or the user the
   * app's own `authenticate` names. A trusted backend client has no user.
   */
  async function authenticate(
    request: Request,
  ): Promise<(JazzUser & { expiresAt: number }) | null> {
    const answer = await requestAnswer(request);
    return answer === "device-account" ? null : answer;
  }

  /**
   * {@link authenticate}, telling apart a request `authenticate` let in as a
   * device account (`acceptDeviceAccounts`) from one it names no one for.
   * Only the backend's own API (`forReqUser` and friends) needs that: a
   * socket's guest is decided from its prelude instead (`admitPrelude`).
   */
  async function requestAnswer(
    request: Request,
  ): Promise<(JazzUser & { expiresAt: number }) | "device-account" | null> {
    const client = await backendClients.resolve(request);
    if (client !== null)
      return client !== "refused" && client.kind === "user"
        ? { ...client.user, expiresAt: client.expiresAt }
        : null;
    const answer = await askAuthenticate(request);
    if (answer === null) return null;
    if (isDeviceAccountsAnswer(answer)) return "device-account";
    const user = withCheckedExpiry(checkedUser(answer));
    // An answer that has already expired names no one, here and in every
    // other place that asks (who is signed in, sign-in, forReqUser), so a
    // client can't be told it is signed in while its sync is refused.
    if (user.expiresAt * 1000 <= Date.now()) {
      warnExpiredAnswer();
      return null;
    }
    return user;
  }

  async function askAuthenticate(
    request: Request,
  ): Promise<JazzUser | DeviceAccountsAnswer | null> {
    if (!options.authenticate) return null;
    try {
      return (await options.authenticate(request)) ?? null;
    } catch (error) {
      // The app's own code failed (a missing auth secret, its session store
      // down). Its own API calls (forReqUser) get the error as it is; a Jazz
      // route answers 500 and logs it, rather than reject (see `handle`).
      const thrown = isObject(error) ? error : new Error(String(error));
      thrownByAuthenticate.add(thrown);
      throw thrown;
    }
  }

  /** Whether the app lets `request` in as a device account (`acceptDeviceAccounts`). */
  let warnedGuestsOff = false;
  async function acceptsGuest(request: Request): Promise<boolean> {
    const answer = await askAuthenticate(request);
    if (isDeviceAccountsAnswer(answer)) return true;
    // A user is signed in on this browser too: one who just signed up, whose
    // guest still uploads its writes before it links to them. A guest is
    // bound to its own key, never to that user, and whether the app lets
    // guests in doesn't depend on who else is signed in: ask as the request
    // would be without the user's credentials.
    if (answer && isDeviceAccountsAnswer(await askAuthenticate(withoutCredentials(request))))
      return true;
    if (!warnedGuestsOff) {
      warnedGuestsOff = true;
      console.warn(
        "createJazz: refused a device account. To let guests sync, return acceptDeviceAccounts(request) from authenticate for them.",
      );
    }
    return false;
  }

  /** Say once that the core turns every device account away, whatever `authenticate` says. */
  let warnedGuestsOffOnCore = false;
  function warnGuestsOffOnCore() {
    if (warnedGuestsOffOnCore) return;
    warnedGuestsOffOnCore = true;
    console.error(
      "createJazz: the core refuses device accounts (local_first_auth_disabled), so they can't sync or link. It runs an older jazz-tools with device accounts off: upgrade it (a vercel() core is restarted on the newer version by the next deployment), or turn them on for a Jazz Cloud app with `jazz-tools apps auth set <appId> --allow-device-accounts true`.",
    );
  }

  let warnedNoCoreRevocation = false;
  function warnNoCoreRevocation() {
    if (warnedNoCoreRevocation) return;
    warnedNoCoreRevocation = true;
    console.error(
      "createJazz: the core has no session revocation (it runs an older jazz-tools), so jazz.revokeUser ends only the sessions this backend instance serves; sessions on other instances end at their expiresAt. Upgrade the core (a vercel() core is restarted on the newer version by the next deployment).",
    );
  }

  /** One admin account request to the core: this backend vouches for the identities. */
  async function adminAccounts(operation: string, body: unknown): Promise<{ account: string }> {
    const parsed = (await adminAccountsCall(operation, body)) as { account: unknown };
    return { ...parsed, account: String(parsed.account) };
  }

  async function adminAccountsCall(operation: string, body: unknown): Promise<unknown> {
    const response = await core.handle(
      "POST",
      `/apps/${encodeURIComponent(accountAppId(appId))}/admin/accounts/${operation}`,
      [
        ["x-jazz-admin-secret", core.adminSecret],
        ["content-type", "application/json"],
      ],
      new TextEncoder().encode(JSON.stringify(body)),
      "admin",
    );
    const text = new TextDecoder().decode(response.body);
    if (response.status !== 200) {
      throw Object.assign(
        new Error(`Jazz account ${operation} failed (${response.status}): ${text}`),
        {
          status: response.status,
          code: text.trim(),
        },
      );
    }
    return JSON.parse(text) as unknown;
  }

  /**
   * Whether the core founds a device account under this app's id when this
   * backend vouches for that namespace (`local_first_founding`), from
   * `GET /apps/<id>/backend/features`: true, false (a core that says no, or
   * one from before the route, which answers 404 and founds a browser's
   * device accounts under the endpoint only), or undefined while the core
   * can't be asked (unreachable, a 5xx, still starting). Only answers are
   * kept: a yes for good, a no for a few minutes (the core may be upgraded);
   * an unknown is asked again next time, never taken for a no.
   */
  let localFirstFoundingKnown: { supported: boolean; at: number } | undefined;
  let localFirstFoundingAsked: Promise<boolean | undefined> | undefined;
  async function coreFoundsUnderAppId(): Promise<boolean | undefined> {
    const known = localFirstFoundingKnown;
    if (known && (known.supported || Date.now() - known.at < 5 * 60_000)) return known.supported;
    localFirstFoundingAsked ??= (async () => {
      let supported: boolean | undefined;
      try {
        const response = await core.handle(
          "GET",
          `/apps/${encodeURIComponent(accountAppId(appId))}/backend/features`,
          [["x-jazz-backend-secret", core.backendSecret]],
          new Uint8Array(0),
          "backend",
        );
        if (response.status === 404) supported = false;
        else if (response.status === 200) {
          const features = JSON.parse(new TextDecoder().decode(response.body)) as {
            localFirstFounding?: unknown;
          };
          supported = features?.localFirstFounding === true;
        }
      } catch {
        // Unreachable or unreadable: unknown, asked again next time.
      }
      if (supported !== undefined) localFirstFoundingKnown = { supported, at: Date.now() };
      return supported;
    })().finally(() => {
      localFirstFoundingAsked = undefined;
    });
    return localFirstFoundingAsked;
  }

  /**
   * What a browser asks before it founds a device account
   * (`GET <basePath>/apps/<scope>/accounts/founding`): the app id to found it
   * under, when the core founds device accounts under it on this backend's
   * word (see `coreFoundsUnderAppId`), else nothing, and the browser founds
   * under its endpoint as before. The app id isn't secret: it names the app.
   * POSTed a device key's proof (its plain-text body), also where that
   * key's account was founded (`founded`: "app", one of this endpoint's
   * URLs, or null for a key the core doesn't know).
   */
  async function localFirstFounding(request: Request): Promise<Response> {
    // GET: the app id. POST, with a device key's proof as its plain-text
    // body: also where that key's account was founded. Both are requests a
    // page on another origin makes with no preflight.
    if (request.method !== "GET" && request.method !== "HEAD" && request.method !== "POST")
      return new Response(null, { status: 405 });
    const supported = await coreFoundsUnderAppId();
    // Not known yet: the browser asks again (an app that encrypts waits),
    // rather than found its first account under the endpoint for good.
    if (supported === undefined)
      return new Response("core unavailable", {
        status: 503,
        headers: { "Cache-Control": "no-store", "Retry-After": "5" },
      });
    if (!supported) return Response.json({}, { headers: { "Cache-Control": "no-store" } });
    // A key the browser restores (a backup, another browser) proves itself
    // (a proof signed by that key, POSTed as the body): say which
    // namespace its account was founded in, so the browser opens that
    // account, not one under its own default. Only to the key's holder.
    // A proof is a few hundred bytes: a body that says it's longer isn't read.
    const declared = Number(request.headers.get("content-length") ?? "0");
    const body =
      request.method === "POST" && !(declared > MAX_FOUNDING_PROOF_BYTES)
        ? (await request.text()).trim()
        : "";
    const token =
      body.length > 0 &&
      body.length <= MAX_FOUNDING_PROOF_BYTES &&
      parseJwtPayload(body)?.iss === LOCAL_FIRST_JWT_ISSUER
        ? body
        : null;
    const proven = token === null ? null : guestAudience(request, token);
    let founded: "app" | "endpoint" | null | undefined;
    if (proven) {
      const { subject } = proven;
      try {
        const { account } = await adminAccounts("resolve", {
          identity: { issuer: LOCAL_FIRST_JWT_ISSUER, subject },
        });
        if (account === localFirstAccountId(appId, subject)) founded = "app";
        else if (
          endpointAudiences(request).some(
            (endpoint) => account === localFirstAccountId(endpoint, subject),
          )
        )
          founded = "endpoint";
        // Any other account (another endpoint's): unknown, said as nothing.
      } catch (error) {
        const { status, code } = error as { status?: number; code?: string };
        if (status === 404 && code === "identity_not_assigned") founded = null;
        // Otherwise unknown: the browser keeps its default.
      }
    }
    return Response.json(
      { appId: accountAppId(appId), ...(founded !== undefined ? { founded } : {}) },
      { headers: { "Cache-Control": "no-store" } },
    );
  }

  /**
   * The keys this backend signs its own statements with (link challenges,
   * session renewal tickets), one per label: derived from the app's secret
   * when this backend holds it, else from the backend signing key the core
   * hands it (jazz#5553), so every instance of the backend shares them.
   */
  const signingKey = backendSigningKeys({
    appId: accountAppId(appId),
    secret: appSecretOf(store, core),
    fetchShared: async () => {
      const response = await core.handle(
        "GET",
        `/apps/${encodeURIComponent(accountAppId(appId))}/${BACKEND_SIGNING_KEY_ROUTE}`,
        [["x-jazz-admin-secret", core.adminSecret]],
        new Uint8Array(),
        "admin",
      );
      // A core from before the route.
      if (response.status === 404) return null;
      const text = new TextDecoder().decode(response.body);
      if (response.status !== 200) {
        throw Object.assign(
          new Error(`Jazz backend signing key failed (${response.status}): ${text}`),
          { status: response.status, code: text.trim() },
        );
      }
      const { key } = JSON.parse(text) as { key?: unknown };
      const bytes = typeof key === "string" ? Buffer.from(key, "base64url") : undefined;
      if (!bytes || bytes.length !== 32) {
        throw new Error("Jazz backend signing key failed: the core's answer holds no 32-byte key");
      }
      return bytes;
    },
  });

  const identity = (userId: string) => ({ issuer, subject: userId });

  // A user's account never changes once assigned (linking only adds
  // identities to an account), so the core is asked once per user for a
  // while, not on every sign-in, socket and request. Only assignments are
  // cached: a user without an account may get one at any moment.
  const accounts = new Map<string, { account: string; until: number }>();
  const ACCOUNT_CACHE_LIMIT = 10_000;
  function remember(userId: string, account: string): string {
    if (accounts.size >= ACCOUNT_CACHE_LIMIT) {
      accounts.delete(accounts.keys().next().value!);
    }
    accounts.set(userId, {
      account,
      until: Date.now() + (options.sessionTtlSeconds ?? 3600) * 1000,
    });
    return account;
  }

  /**
   * The user's account, or null while they have none. Never creates one:
   * only a client's sign-in (`backend-sign-in`), a guest's link
   * (`backend-link`) and `createAccountFor` do, so a device account can
   * still link to a user the backend has only looked up or acted for (V9).
   */
  async function existingAccountOf(userId: string): Promise<string | null> {
    const cached = accounts.get(userId);
    if (cached && cached.until > Date.now()) return cached.account;
    try {
      const { account } = await adminAccounts("resolve", { identity: identity(userId) });
      return remember(userId, account);
    } catch (error) {
      // Only the core's own "no account for this identity" answer: any other
      // 404 (an unknown app, a missing route) is a server error, not a user
      // without an account.
      const { status, code } = error as { status?: number; code?: string };
      if (status === 404 && code === "identity_not_assigned") return null;
      throw error;
    }
  }

  /** The user's account, created if they have none (a sign-in, or `createAccountFor`). */
  async function accountOf(userId: string): Promise<string> {
    const cached = accounts.get(userId);
    if (cached && cached.until > Date.now()) return cached.account;
    const { account } = await adminAccounts("login-or-register", { identity: identity(userId) });
    return remember(userId, account);
  }

  /** The user's session, on the account they already have. */
  async function sessionFor(user: JazzUser, caller: string): Promise<Session> {
    const account = await existingAccountOf(user.userId);
    if (account === null) throw new NoJazzAccountError(user.userId, caller);
    return {
      account_id: account,
      issuer,
      user_id: user.userId,
      claims: user.claims ?? {},
      authMode: "external",
    };
  }

  async function linkIdentity(link: { from: string; to: string }): Promise<{ account: string }> {
    if (link.from === link.to) throw new Error("linkIdentity: from and to are the same identity");
    const { account } = await adminAccounts("link", {
      from: identity(link.from),
      to: identity(link.to),
    });
    return { account };
  }

  /**
   * The account sign-in a browser makes with only the app's own session: the
   * backend's `authenticate` names the user, and the core resolves (or
   * creates) their account.
   */
  async function backendSignIn(request: Request): Promise<Response> {
    if (request.method !== "POST") return new Response(null, { status: 405 });
    const user = await authenticate(request);
    if (!user) return new Response("signed_out", { status: 401 });
    const account = await accountOf(user.userId);
    const expiresAt = Math.floor(Date.now() / 1000) + (options.sessionTtlSeconds ?? 3600);
    return Response.json(
      { account, identity: identity(user.userId), claims: user.claims ?? {}, expiresAt },
      { headers: { "Cache-Control": "no-store" } },
    );
  }

  /**
   * Who `request`'s user is, without changing anything: the user
   * `authenticate` names, and whether the core already holds an account for
   * them. A browser's session asks this to follow the backend; only a sign-in
   * (`backend-sign-in`) or a link (`backend-link`) assigns an account, so a
   * device account whose user has none yet can still link to them. No one
   * signed in answers 200 `{ user: null }`, not 401.
   */
  async function backendUser(request: Request): Promise<Response> {
    if (request.method !== "POST") return new Response(null, { status: 405 });
    const user = await authenticate(request);
    // No one signed in is an answer, not a refused request: 200, so a
    // signed-out page load logs no red 4xx in devtools. The body has no
    // `identity`, which every client (alpha.60 on) reads as signed out.
    // Clients still read a 401 as signed out too, for older backends.
    if (!user) return Response.json({ user: null }, { headers: { "Cache-Control": "no-store" } });
    let account: string | null;
    try {
      account = await existingAccountOf(user.userId);
    } catch (error) {
      // The core refuses this identity (it was revoked): say so, as the
      // core does, rather than fail as a server error.
      if ((error as { status?: number }).status === 403)
        return new Response("identity_not_authorized", { status: 403 });
      throw error;
    }
    // A browser renewing its open sync session in place (see
    // `session-renewal-wire.ts`) gets a ticket for it, on this answer.
    const renewing = request.headers.get(SESSION_RENEWAL_HEADER);
    let renewal: string | undefined;
    if (renewing && renewing.length <= 128) {
      // Renewal is an extra: without a ticket (the signing key couldn't be
      // had from the core) the session reconnects at its expiry instead.
      renewal = await issueRenewalTicket(user, renewing).catch((error: unknown) => {
        console.error("jazz: couldn't issue a session renewal ticket", error);
        return undefined;
      });
    }
    return Response.json(
      {
        account,
        identity: identity(user.userId),
        claims: user.claims ?? {},
        ...(renewal ? { renewal } : {}),
      },
      { headers: { "Cache-Control": "no-store" } },
    );
  }

  /**
   * Renewal tickets: what lets a sync session be extended over its open
   * socket. The browser's ordinary request (which carried its cookies, maybe
   * refreshed by `refresh`) may reach another instance than the one holding
   * the socket, so the answer travels back through the browser, signed with
   * a key every instance of this app derives from the core's admin secret
   * (or, without one, a key of this instance's own: see below).
   * A ticket names the user, the one session it renews, the claims it was
   * issued with and the new expiry, and is good for a minute.
   */
  // The key is `signingKey`'s (see there): every instance of this backend
  // has it, except behind an older core reached with a backend credential
  // alone, where each instance signs with a key of its own and a ticket
  // renews only a socket the instance that issued it holds. Elsewhere, the
  // session reconnects at its expiry, as without renewal.
  const RENEWAL_TICKET_TTL_SECONDS = 60;
  const renewalKey = () => signingKey("jazz-session-renewal-v1");
  const renewalMac = async (payload: string) =>
    createHmac("sha256", await renewalKey())
      .update(payload)
      .digest("base64url");
  const claimsDigest = async (claims: unknown) =>
    createHmac("sha256", await renewalKey())
      .update(stableJson(claims ?? {}))
      .digest("base64url");

  async function issueRenewalTicket(
    user: JazzUser & { expiresAt: number },
    session: string,
  ): Promise<string> {
    const payload = Buffer.from(
      JSON.stringify({
        v: 1,
        sub: user.userId,
        ses: session,
        cl: await claimsDigest(user.claims),
        until: user.expiresAt,
        exp: Math.floor(Date.now() / 1000) + RENEWAL_TICKET_TTL_SECONDS,
      }),
    ).toString("base64url");
    return `${payload}.${await renewalMac(payload)}`;
  }

  /**
   * The new expiry (Unix seconds) a ticket gives session `session` of
   * `userId` admitted with `claims`, when this backend issued it for that
   * session and it is still fresh; else null.
   */
  async function readRenewalTicket(
    ticket: string,
    session: string,
    userId: string,
    claims: unknown,
  ): Promise<number | null> {
    const [payload, mac, extra] = ticket.split(".");
    if (!payload || !mac || extra !== undefined) return null;
    const expected = Buffer.from(await renewalMac(payload));
    const given = Buffer.from(mac);
    if (expected.length !== given.length || !timingSafeEqual(expected, given)) return null;
    let read: Record<string, unknown>;
    try {
      read = JSON.parse(Buffer.from(payload, "base64url").toString("utf8"));
    } catch {
      return null;
    }
    const now = Date.now() / 1000;
    if (
      read.v !== 1 ||
      read.sub !== userId ||
      read.ses !== session ||
      read.cl !== (await claimsDigest(claims)) ||
      typeof read.exp !== "number" ||
      read.exp <= now ||
      typeof read.until !== "number" ||
      !Number.isFinite(read.until) ||
      read.until <= now
    ) {
      return null;
    }
    return read.until;
  }

  /**
   * Link challenges: a guest links only on a proof made for one challenge,
   * never on its sync token, so a leaked token can't link it to someone
   * else. A challenge names the user it links to and expires quickly; it is
   * signed with a key only this app's backend holds (`signingKey`'s, which
   * every instance of it shares), and its nonce becomes the link's
   * single-use intent id at the core, so a proof works once.
   */
  const LINK_CHALLENGE_TTL_SECONDS = 120;
  const challengeMac = async (payload: string) =>
    createHmac("sha256", await signingKey("jazz-link-challenge-v1"))
      .update(payload)
      .digest("base64url");

  async function issueLinkChallenge(
    userId: string,
  ): Promise<{ challenge: string; expiresAt: number }> {
    const expiresAt = Math.floor(Date.now() / 1000) + LINK_CHALLENGE_TTL_SECONDS;
    const payload = Buffer.from(
      JSON.stringify({ v: 1, sub: userId, nonce: randomUUID(), exp: expiresAt }),
    ).toString("base64url");
    return { challenge: `${payload}.${await challengeMac(payload)}`, expiresAt };
  }

  /** The nonce of a challenge this backend issued for `userId`, still fresh; else null. */
  async function readLinkChallenge(challenge: unknown, userId: string): Promise<string | null> {
    if (typeof challenge !== "string" || challenge.length > 1024) return null;
    const [payload, mac, extra] = challenge.split(".");
    if (!payload || !mac || extra !== undefined) return null;
    const expected = Buffer.from(await challengeMac(payload));
    const given = Buffer.from(mac);
    if (expected.length !== given.length || !timingSafeEqual(expected, given)) return null;
    let claims: { v?: unknown; sub?: unknown; nonce?: unknown; exp?: unknown };
    try {
      claims = JSON.parse(Buffer.from(payload, "base64url").toString("utf8"));
    } catch {
      return null;
    }
    if (
      claims.v !== 1 ||
      claims.sub !== userId ||
      typeof claims.nonce !== "string" ||
      typeof claims.exp !== "number" ||
      claims.exp <= Date.now() / 1000
    ) {
      return null;
    }
    return claims.nonce;
  }

  /** A challenge for the guest to sign before it links to the signed-in user. */
  async function backendLinkChallenge(request: Request): Promise<Response> {
    if (request.method !== "POST") return new Response(null, { status: 405 });
    const user = await authenticate(request);
    if (!user) return new Response("signed_out", { status: 401 });
    return Response.json(await issueLinkChallenge(user.userId), {
      headers: { "Cache-Control": "no-store" },
    });
  }

  /**
   * A guest who just signed up: link their device account's identity to the
   * user `authenticate` now names, so the account and its data carry over.
   * The device account proves itself by signing a challenge issued for this user
   * (see {@link issueLinkChallenge}).
   */
  async function backendLink(request: Request): Promise<Response> {
    if (request.method !== "POST") return new Response(null, { status: 405 });
    const user = await authenticate(request);
    if (!user) return new Response("signed_out", { status: 401 });
    let body: { challenge?: unknown; proof?: unknown; audience?: unknown };
    try {
      body = (await request.json()) as typeof body;
    } catch {
      return new Response("local_first_proof_required", { status: 400 });
    }
    const nonce = await readLinkChallenge(body?.challenge, user.userId);
    if (!nonce) return new Response("invalid_link_challenge", { status: 400 });
    let guest: { issuer: string; subject: string };
    try {
      const proven = verifyChallenge(String(body.proof ?? ""), body.challenge as string);
      guest = { issuer: proven.issuer, subject: proven.subject };
    } catch {
      return new Response("invalid_local_first_proof", { status: 401 });
    }
    // The guest's account follows from its key and the namespace it was
    // founded in: this app's id, or one of this endpoint's URLs for an
    // app-less client. Any other namespace is another app's guest.
    const founding = linkAudience(request, body.audience);
    if (!founding) return new Response("invalid_local_first_proof", { status: 401 });
    const account = localFirstAccountId(founding.endpoint ?? appId, guest.subject);
    const userIs = async (expected: string) =>
      (await adminAccounts("resolve", { identity: identity(user.userId) })).account === expected;
    let guestRevoked = false;
    try {
      try {
        await adminAccounts("found-local-first", {
          identity: guest,
          ...(founding.endpoint !== undefined ? { audience: founding.endpoint } : {}),
        });
      } catch (error) {
        // A guest key an earlier link retired: only that link's own user
        // gets an answer (the retry of a link whose response was lost).
        if (
          (error as { status?: number }).status !== 403 ||
          (error as { code?: string }).code !== IDENTITY_NOT_AUTHORIZED ||
          !(await userIs(account))
        )
          throw error;
        guestRevoked = true;
      }
      if (!guestRevoked) {
        try {
          await adminAccounts("link", { from: guest, to: identity(user.userId), nonce });
        } catch (error) {
          // Linking is idempotent for this guest and this user: when the user
          // already belongs to the guest's account (an earlier link went
          // through, then perhaps its revoke failed, or another tab's link
          // won the race and revoked the key since), this link is done. A
          // used challenge (the core refuses its nonce first) and a user of
          // another account are still refused.
          const { status, code } = error as { status?: number; code?: string };
          const retired = status === 403 && code === IDENTITY_NOT_AUTHORIZED;
          if ((status !== 409 && !retired) || !(await userIs(account))) throw error;
          // Refused for a retired key: the link that won already retired it.
          if (retired) guestRevoked = true;
        }
      }
    } catch (error) {
      const status = (error as { status?: number }).status;
      // A core that admits no local-first accounts refuses every guest, not
      // this user's link: say that, not that the user has another account.
      if ((error as { code?: string }).code === LOCAL_FIRST_AUTH_DISABLED) {
        warnGuestsOffOnCore();
        // A setup problem on the backend's side, not a refusal of this link:
        // 503, so the client tries again later.
        return new Response(LOCAL_FIRST_AUTH_DISABLED, { status: 503 });
      }
      // Only the core's own refusals refuse the link for good: an invalid
      // link intent (400), a retired or foreign identity (403), a user with
      // no account to check (404), an identity of another account (409).
      // Its reason stays on the backend.
      if (status === 400 || status === 403 || status === 404 || status === 409)
        return new Response("link_refused", { status: 409 });
      // Anything else (the core down or failing, its credential check
      // refusing this backend mid-rotation, a proxy's 408 or 429) may pass on
      // a retry, so say so rather than strand the guest.
      console.error("Jazz: linking a guest failed on the core", error);
      return new Response("account_registry_unavailable", { status: 503 });
    }
    if (options.guestKeyAfterLink === "revoke" && !guestRevoked) {
      // The link already stands. If the revoke fails, the guest key stays
      // usable until the browser retries the link, which is idempotent and
      // revokes then: a server error, logged here, not a silent success.
      const revoked = await core.handle(
        "POST",
        `/apps/${encodeURIComponent(accountAppId(appId))}/admin/accounts/revoke`,
        [
          ["x-jazz-admin-secret", core.adminSecret],
          ["content-type", "application/json"],
        ],
        new TextEncoder().encode(
          JSON.stringify({ approver: identity(user.userId), target: guest }),
        ),
        "admin",
      );
      if (revoked.status !== 204) {
        console.error(
          `Jazz: revoking the guest key after a link failed (${revoked.status}): ${new TextDecoder().decode(revoked.body)}`,
        );
        return new Response("guest_key_revoke_failed", { status: 500 });
      }
    }
    const expiresAt = Math.floor(Date.now() / 1000) + (options.sessionTtlSeconds ?? 3600);
    return Response.json(
      { account, identity: identity(user.userId), claims: user.claims ?? {}, expiresAt },
      { headers: { "Cache-Control": "no-store" } },
    );
  }

  /**
   * A browser's sync session. The browser presents no credential: its first
   * message (the auth prelude) names the user it means to act as, and the
   * backend's own `authenticate` decides whether this request is that user.
   * The core then admits the session on the backend's word, with the user's
   * permissions. It ends after `sessionTtlSeconds`, and the client
   * reconnects and is asked again.
   */
  interface ClientSession {
    send(data: Uint8Array): boolean;
    /**
     * `send`, resolving once the core has room for it (or with false once
     * the session ended): a transport that awaits it before reading more
     * from its client holds a fast client back.
     */
    deliver(data: Uint8Array): Promise<boolean>;
    close(): void;
    /** End the session as refused (`jazz.revokeUser`). */
    revoke(reason: string): void;
    /**
     * `jazz.revokeUser(userId)` ran while this session's sign-in was still
     * being admitted: if it admits `userId`, refuse it as revoked instead.
     * Its `authenticate` may have read the user's cookie before the app
     * ended their auth session.
     */
    revokeWhileAdmitting(userId: string): void;
    /** The user the session was admitted as, once it is. */
    readonly userId: string | undefined;
    /** Whether a trusted backend client opened it. */
    readonly trusted: boolean;
  }

  /** The sessions this instance serves, for the Inspector's `sessions`. */
  const liveSessions = new Set<{
    session: ClientSession;
    transport: "socket" | "stream";
    openedAt: number;
  }>();

  /** Thin sessions' transaction clients running now. */
  let thinClients = 0;

  /**
   * The client a thin session's transactions are served by (SPEC 8.14):
   * in memory, linked to the core as the session, for the app's schema.
   * Refused for a thin client built against another version of it, and
   * `null` past the cap.
   */
  function openThinClient(
    schema: Uint8Array,
    link: ThinLink,
  ): ThinTransactionClient | null | { refused: string } {
    if (thinClients >= MAX_THIN_TRANSACTION_CLIENTS) return null;
    // The session's own link: the socket the relay opens for it, with the
    // prelude the backend admitted for it, as the session's own socket is
    // opened (a guest vouched for an endpoint keeps that vouching).
    const webSocket = inProcessWebSocket((_url, onEvent) =>
      withPrelude(core.openSocket(link.headers, onEvent, link.access), link.prelude),
    );
    const client = openThinSessionClient({
      appId,
      schema,
      serverUrl: core.serverUrl,
      prelude: link.prelude,
      trusted: link.trusted,
      webSocket,
      migrations: shippedMigrations(resolveSchemaSource(options.app)),
      // An app that declares encryption: the client holds no keys, as the
      // backend's own does, and refuses encrypted writes itself.
      keyless: keylessBackend(options.app, appId, environment),
    });
    thinClients += 1;
    let closed = false;
    return {
      serve: (request) => client.serve(request),
      async close() {
        if (closed) return;
        closed = true;
        try {
          await client.close();
        } finally {
          thinClients -= 1;
        }
      },
    };
  }

  function openClientSession(
    request: Request,
    onEvent: (error: Error | null, event: JazzCoreSocketEvent) => void,
    transport: "socket" | "stream",
  ): ClientSession {
    // The core socket opens once the prelude is admitted, with the access
    // that admission needs: a vouched user's session is the backend's, and
    // so is the endpoint it vouches for on a guest's behalf; a guest signed
    // for the app itself rides on its own token alone.
    let socket: CoreSocket | undefined;
    let ended = false;
    let userId: string | undefined;
    let trusted = false;
    // A thin client's socket (its Hello asks for thin results): its
    // transactions are served here (SPEC 8.14), the rest relayed.
    let helloSeen = false;
    // What the client's Hello offered, read as it arrives (before the core
    // sees it): a refusal names its reason to a client that reads one
    // (`FEATURE_TYPED_ERROR_REASON`). Undefined until then.
    let clientFeatures: number | undefined;
    let helloArrived!: () => void;
    const hello = new Promise<void>((resolve) => (helloArrived = resolve));
    // A refusal before the Hello waits for it, briefly: a client sends it
    // right behind its prelude, while `authenticate` runs.
    const awaitHello = async () => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        await Promise.race([
          hello,
          new Promise<void>((resolve) => (timer = setTimeout(resolve, HELLO_WAIT_MS))),
        ]);
      } finally {
        clearTimeout(timer);
      }
    };
    let thin: ThinRelay | undefined;
    // The prelude the core admitted the session's socket with: its own
    // client connects with the same.
    let thinLink: ThinLink | undefined;
    // Users `revokeUser` named while this session's admission ran.
    let admitting = true;
    const revokedWhileAdmitting = new Set<string>();
    // A session that never sends its prelude ends too.
    let stopExpiry: (() => void) | undefined = startTimer(() => {
      onEvent(null, { kind: "close", code: 1008, reason: "no sign-in in time" });
      end();
    }, PRELUDE_DEADLINE_MS);
    const end = () => {
      if (ended) return;
      ended = true;
      liveSessions.delete(live);
      stopExpiry?.();
      thin?.end();
      socket?.close();
    };
    // A signed-in browser's session renewed in place (see
    // `session-renewal-wire.ts`): the id its tickets name, and the claims
    // it was admitted with, which a ticket must match.
    let renewal: { session: string; claims: unknown; told: boolean } | undefined;
    // Tell the client when to renew: well before the session must end, so
    // a background tab's throttled timer still makes it.
    const tellRenewal = (at: number) => {
      if (!renewal || ended) return;
      renewal.told = true;
      const left = at - Date.now();
      // Too close to the expiry to renew: the session reconnects then.
      if (left < MIN_RENEWAL_NOTICE_MS) return;
      onEvent(null, {
        kind: "message",
        data: Buffer.from(
          encodeWebSocketFrameBatch([
            encodeRenewSoonFrame(renewal.session, Math.max(left - RENEWAL_LEAD_MS, left / 2)),
          ]),
        ),
      });
    };
    let renewalAt = 0;
    // A ticket the client brings back over the socket: extend the session to
    // the expiry `authenticate` gave on the client's renewal request. A
    // ticket that doesn't hold (or one this backend can't check now: its
    // signing key couldn't be had from the core) changes nothing, and the
    // session ends at its expiry as before.
    const renew = async (ticket: string) => {
      if (!renewal || !userId || ended) return;
      let until: number | null;
      try {
        until = await readRenewalTicket(ticket, renewal.session, userId, renewal.claims);
      } catch (error) {
        console.error("jazz: couldn't check a session renewal ticket", error);
        return;
      }
      if (until === null || !renewal || ended) return;
      const now = Date.now();
      const at = reauthenticateAt(now, sessionDeadline(now, until, options.sessionTtlSeconds));
      if (at === null) return;
      if (at <= renewalAt) {
        // Renewed, but no later than before (the app's `refresh` keeps a
        // token until it nearly expires): ask again, closer to the expiry.
        tellRenewal(renewalAt);
        return;
      }
      renewalAt = at;
      stopExpiry?.();
      stopExpiry = startTimer(reauthenticate, at - now);
      tellRenewal(at);
    };
    // Ask the client to connect again, so the app's auth decides on a new
    // request: a planned reconnect the client doesn't show as an outage.
    const reauthenticate = () => {
      if (ended) return;
      onEvent(null, { kind: "message", data: reauthenticateBatch(clientFeatures) });
      onEvent(null, { kind: "close", code: 1008, reason: "reauthenticate" });
      end();
    };
    const admit = async (prelude: Uint8Array): Promise<boolean> => {
      const admitted = await admitPrelude(request, prelude).finally(() => (admitting = false));
      if (
        admitted &&
        admitted !== UNVERIFIED_CREDENTIAL &&
        admitted.userId !== undefined &&
        revokedWhileAdmitting.has(admitted.userId) &&
        !ended
      ) {
        // Admitted on an answer `authenticate` gave before the app revoked
        // this user: refused as the sessions `revokeUser` ended are.
        clientSession.revoke("revokeUser");
        return false;
      }
      if (!admitted || admitted === UNVERIFIED_CREDENTIAL || ended) {
        // An auth failure, not a dropped link: the client stops retrying and
        // reports `offline: auth`, and its session asks the backend whether
        // anyone is still signed in. A credential that was sent and not
        // accepted is `invalid` to the client; none at all is `missing`.
        if (!ended) await awaitHello();
        if (!ended)
          onEvent(null, {
            kind: "message",
            data:
              admitted === UNVERIFIED_CREDENTIAL
                ? authFailedBatch(
                    "session invalid: this backend did not accept the credential the client sent",
                    "invalid",
                    clientFeatures,
                  )
                : authFailedBatch("session missing: not signed in", "missing", clientFeatures),
          });
        onEvent(null, { kind: "close", code: 1008, reason: "not signed in" });
        end();
        return false;
      }
      userId = admitted.userId;
      trusted = admitted.trusted;
      thinLink = {
        prelude: admitted.prelude,
        access: admitted.access,
        trusted: admitted.trusted,
        headers: headerPairs(request.headers),
      };
      stopExpiry?.();
      const admittedAt = Date.now();
      if (admitted.user) {
        // A signed-in user's session holds until the expiry `authenticate`
        // gave it, and at most `sessionTtlSeconds`. Shortly before, the
        // client is asked to connect again, so `authenticate` decides on its
        // new request with current cookies.
        const at = reauthenticateAt(
          admittedAt,
          sessionDeadline(admittedAt, admitted.user.expiresAt, options.sessionTtlSeconds),
        );
        if (at === null) {
          // `authenticate` named the user with an answer already expired.
          warnExpiredAnswer();
          await awaitHello();
          if (ended) return false;
          onEvent(null, {
            kind: "message",
            data: authFailedBatch(
              "session expired: authenticate returned an expiresAt in the past",
              "expired",
              clientFeatures,
            ),
          });
          onEvent(null, { kind: "close", code: 1008, reason: "session expired" });
          end();
          return false;
        }
        stopExpiry = startTimer(reauthenticate, at - admittedAt);
        renewalAt = at;
        // Told once the core's hello reached the client, which takes no
        // other frame before it.
        if (admitted.renewal)
          renewal = { session: randomUUID(), claims: admitted.user.claims, told: false };
      } else if (admitted.guest) {
        // A guest's key is its credential; the app lets it in anew each
        // `sessionTtlSeconds`, the same way.
        const ttl = (options.sessionTtlSeconds ?? 3600) * 1000;
        stopExpiry = startTimer(reauthenticate, ttl);
      } else {
        // A backend client's session ends with its token, so it reconnects
        // with a fresh one.
        const ttl = Math.min(
          (options.sessionTtlSeconds ?? 3600) * 1000,
          admitted.expiresAt === undefined ? Infinity : admitted.expiresAt * 1000 - admittedAt,
        );
        stopExpiry = startTimer(end, ttl);
      }
      // A guest's session the core refuses because it admits no device
      // accounts at all: the client only goes offline, so say why here.
      // The core refuses in its first message, so only that one is looked at.
      let firstFromCore = admitted.guest === true;
      // A user's session the core ends because `revokeUser` ran, on this
      // instance or another: refused here as `revokeUser` refuses it, and
      // nothing more from the core reaches the client.
      let revokedByCore = false;
      const relay: typeof onEvent = (error, event) => {
        if (revokedByCore) return;
        if (
          admitted.user &&
          event.kind === "message" &&
          event.data &&
          isCoreRevocation(event.data)
        ) {
          revokedByCore = true;
          clientSession.revoke("revokeUser");
          return;
        }
        if (firstFromCore && event.kind === "message" && event.data) {
          firstFromCore = false;
          const { buffer, byteOffset, byteLength } = event.data;
          if (Buffer.from(buffer, byteOffset, byteLength).includes(CORE_REFUSES_GUESTS))
            warnGuestsOffOnCore();
        }
        onEvent(error, event);
        if (thin && event.kind === "message" && event.data) thin.fromCore(event.data);
        if (renewal && !renewal.told && event.kind === "message") tellRenewal(renewalAt);
      };
      socket = core.openSocket(headerPairs(request.headers), relay, admitted.access);
      return socket.send(admitted.prelude);
    };
    // Messages after the prelude wait for its admission, in order.
    let chain: Promise<boolean> | undefined;
    // Bytes handed to `deliver` the core has not taken yet: a host that
    // doesn't wait for it (a socket that can't pause) is cut off past the
    // limit, as the core cuts off a peer that ignores flow control.
    let waitingBytes = 0;
    const deliver = (data: Uint8Array): Promise<boolean> => {
      if (ended) return Promise.resolve(false);
      // The message after the prelude is the client's Hello.
      if (chain && clientFeatures === undefined) {
        clientFeatures = clientHelloFeatures(data) ?? 0;
        helloArrived();
      }
      // A renewal ticket is for this backend, never for the core.
      if (renewal && chain) {
        const ticket = renewalTicketIn(data);
        if (ticket !== null) {
          void renew(ticket);
          return Promise.resolve(true);
        }
      }
      if (waitingBytes + data.byteLength > MAX_WAITING_SESSION_BYTES) {
        // 1013 (try again later): the client may come back and send at the
        // pace this host takes.
        onEvent(null, {
          kind: "close",
          code: 1013,
          reason: "client sent faster than the server takes",
        });
        end();
        return Promise.resolve(false);
      }
      waitingBytes += data.byteLength;
      const taken = (ok: boolean) => {
        waitingBytes -= data.byteLength;
        return ok;
      };
      chain = chain
        ? chain
            .then(async (ok) => {
              if (!ok || ended || !socket) return false;
              const core = socket;
              const toCore = (message: Uint8Array) =>
                core.sendWithRoom ? core.sendWithRoom(message) : core.send(message);
              if (!helloSeen) {
                helloSeen = true;
                if (asksThinResults(data) && thinLink)
                  thin = new ThinRelay({
                    openClient: (schema) => openThinClient(schema, thinLink!),
                    toCore,
                    toClient: (message) => onEvent(null, { kind: "message", data: message }),
                    close: (code, reason) => {
                      onEvent(null, { kind: "close", code, reason });
                      end();
                    },
                  });
              } else if (thin) {
                return thin.fromClient(data);
              }
              return toCore(data);
            })
            .catch(() => {
              // A core that failed to take a message ends the session.
              onEvent(null, { kind: "close", code: 1011, reason: "session failed" });
              end();
              return false;
            })
            .then(taken)
        : admit(data)
            .catch(async (error: unknown) => {
              if (!ended && isRefusal(error)) {
                // The core refused this identity (revoked, local-first auth
                // disabled, invalid): an auth failure the client must not
                // retry, reported as a sign-in refusal is.
                await awaitHello();
                if (ended) return false;
                const code = refusalCode(error);
                onEvent(null, {
                  kind: "message",
                  data: authFailedBatch(
                    `session refused: ${code}`,
                    mapAuthReason(code),
                    clientFeatures,
                  ),
                });
                onEvent(null, { kind: "close", code: 1008, reason: "sign-in refused" });
              } else {
                // The core is unreachable or failed (5xx), or the app's own
                // `authenticate` threw: the client tries again later. An
                // `authenticate` without `expiresAt` fails the same way every
                // time: say why, once.
                if (error instanceof AuthenticateExpiresAtError) warnMissingExpiry(error);
                if (isAuthenticationUnavailableError(error)) console.error(error);
                else if (isThrownByAuthenticate(error)) {
                  console.error(AUTHENTICATE_THREW_MESSAGE, error);
                }
                onEvent(null, { kind: "close", code: 1011, reason: "admission failed" });
              }
              end();
              return false;
            })
            .then(taken);
      return chain;
    };
    const clientSession: ClientSession = {
      send(data) {
        if (ended) return false;
        void deliver(data);
        return true;
      },
      deliver,
      close: end,
      revoke(reason) {
        if (ended) return;
        // A refusal the client doesn't retry: its session asks the backend
        // who is signed in, and signs out if no one is.
        onEvent(null, {
          kind: "message",
          data: authFailedBatch(`session revoked: ${reason}`, "revoked", clientFeatures),
        });
        onEvent(null, { kind: "close", code: 1008, reason: "session revoked" });
        end();
      },
      revokeWhileAdmitting(revoked) {
        if (admitting && !ended) revokedWhileAdmitting.add(revoked);
      },
      get userId() {
        return userId;
      },
      get trusted() {
        return trusted;
      },
    };
    const live = { session: clientSession, transport, openedAt: Date.now() };
    liveSessions.add(live);
    return clientSession;
  }

  /**
   * Turn a browser prelude into one the core admits on this backend's word:
   * the user `authenticate` finds on this request, with their account and
   * claims, vouched for with the backend secret. A device account's
   * prelude passes through: the core verifies its self-signed token. Any
   * other credential, or a prelude naming another user, is refused: with
   * {@link UNVERIFIED_CREDENTIAL} when the client sent a token or backend
   * client credential that doesn't verify here, with `null` when it sent
   * none that names anyone.
   */
  async function admitPrelude(
    request: Request,
    prelude: Uint8Array,
  ): Promise<
    | typeof UNVERIFIED_CREDENTIAL
    | {
        prelude: Uint8Array;
        userId: string | undefined;
        /** The user (with the claims) `authenticate` named for a vouched session, and until when. */
        user?: JazzUser & { expiresAt: number };
        access: BackendAccess;
        trusted: boolean;
        expiresAt?: number;
        /** A device account, let in by `acceptDeviceAccounts`. */
        guest?: true;
        /** The client renews this user's session in place (`session-renewal-wire.ts`). */
        renewal?: true;
      }
    | null
  > {
    let parsed: Record<string, unknown>;
    try {
      parsed = JSON.parse(new TextDecoder().decode(prelude)) as Record<string, unknown>;
    } catch {
      return null;
    }
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
    // Between the client and this backend only: the core never sees it.
    const renewal = parsed[SESSION_RENEWAL_PRELUDE_FIELD] === 1;
    delete parsed[SESSION_RENEWAL_PRELUDE_FIELD];
    // Vouch only for an `auth` that carries exactly one client credential.
    const vouchedAuth = (base: Record<string, unknown>) => {
      const hasToken = base.jwt_token != null;
      const hasSession = base.backend_session != null;
      if (hasToken === hasSession)
        throw new Error("createJazz: a guest prelude must carry exactly one credential");
      return { ...base, backend_secret: core.backendSecret };
    };
    const separateAuth =
      parsed.auth != null && typeof parsed.auth === "object" && !Array.isArray(parsed.auth);
    const auth = (separateAuth ? parsed.auth : parsed) as Record<string, unknown>;
    // Credentials are read from `auth` alone; top-level copies are dropped.
    if (separateAuth) {
      for (const field of PRELUDE_CREDENTIAL_FIELDS) delete parsed[field];
    }
    // The namespace a guest founded its device account under (this app's id),
    // stated beside its token: the backend's word on it, once checked here,
    // is what the core founds by (top-level `local_first_founding`). Never
    // passed on as the client stated it.
    // Read from `auth` alone: a top-level copy is the backend's word, which
    // a client never states (`PRELUDE_CREDENTIAL_FIELDS` drops it).
    const statedFounding = takeStatedFounding(parsed, auth);
    const client = await backendClients.resolve(request);
    if (client === "refused") return UNVERIFIED_CREDENTIAL;
    if (client?.kind === "backend") {
      // A trusted backend client syncs with this backend's authority: it
      // states a backend secret (any stand-in) and, to act for a user, that
      // user's session, as the main backend's own client does (the user's
      // policies then apply to those writes at the core). Never an admin
      // secret or a token of its own.
      for (const key of ["admin_secret", "jwt_token"]) {
        if (parsed[key] != null || auth[key] != null) return null;
      }
      if (parsed.backend_secret == null && auth.backend_secret == null) return null;
      const vouched = { backend_secret: core.backendSecret };
      const rewritten = { ...parsed, ...vouched, auth: { ...auth, ...vouched } };
      return {
        prelude: new TextEncoder().encode(JSON.stringify(rewritten)),
        userId: undefined,
        access: "backend",
        trusted: true,
        expiresAt: client.expiresAt,
      };
    }
    const others = ["backend_secret", "admin_secret", "backend_session"];
    // Browser worker transports send `jwt_token: null` alongside a backend
    // session; only a real token counts as one.
    const token = auth.jwt_token;
    if (token !== undefined && token !== null) {
      const localFirst =
        typeof token === "string" && parseJwtPayload(token)?.iss === LOCAL_FIRST_JWT_ISSUER;
      const alone = others.every((key) => parsed[key] == null && auth[key] == null);
      // A token this backend can't verify (an external JWT, a forged or
      // malformed one), or one sent with other credentials or for another
      // endpoint: a credential that was presented and not accepted.
      if (!localFirst || !alone || parsed.local_first_audience != null)
        return UNVERIFIED_CREDENTIAL;
      // A guest has no user here: its session is bound to its own key.
      if (client) return UNVERIFIED_CREDENTIAL;
      const audience = guestAudience(request, token);
      if (!audience) return UNVERIFIED_CREDENTIAL;
      // Guests are off unless the app's `authenticate` lets this one in.
      if (!(await acceptsGuest(request))) return UNVERIFIED_CREDENTIAL;
      // A founding other than this app's id, or one a core that founds only
      // under the endpoint would ignore (and then refuse the account for):
      // refused here, by a reason the client can read.
      if (statedFounding != null) {
        if (statedFounding !== accountAppId(appId)) return UNVERIFIED_CREDENTIAL;
        const supported = await coreFoundsUnderAppId();
        // Not known yet: a dropped link the client retries, not a refusal.
        if (supported === undefined)
          throw new Error(
            "createJazz: the core can't be asked yet whether it founds device accounts under the app id",
          );
        if (!supported) return UNVERIFIED_CREDENTIAL;
      }
      if (audience.endpoint === undefined) {
        // Its own token decides who it is; the backend's secret only vouches
        // for the bundle this socket is pinned to (see `pinnedSocket`).
        const pinned = { ...parsed, auth: vouchedAuth(auth) };
        return {
          prelude: new TextEncoder().encode(JSON.stringify(pinned)),
          userId: undefined,
          access: "session",
          trusted: false,
          guest: true,
        };
      }
      // Signed for this endpoint, which the core can't know: vouch for it.
      const vouched = {
        ...parsed,
        local_first_audience: audience.endpoint,
        ...(statedFounding != null ? { local_first_founding: statedFounding } : {}),
        auth: vouchedAuth(auth),
      };
      // The backend's word on the endpoint needs backend access; the
      // guest's own token still decides who it is.
      return {
        prelude: new TextEncoder().encode(JSON.stringify(vouched)),
        userId: undefined,
        access: "backend",
        trusted: false,
        guest: true,
      };
    }
    const stated = auth.backend_session as { user_id?: unknown } | undefined;
    if (!stated || typeof stated !== "object") return null;
    for (const credential of ["backend_secret", "admin_secret"]) {
      if (parsed[credential] != null || auth[credential] != null) return null;
    }
    // The core compares this with the user's revocation mark: a
    // `revokeUser` on any instance after this moment ends the session, and
    // one before it refuses the session (see `revokeUser`).
    const authenticatedAt = Date.now();
    const user = await authenticate(request);
    if (!user || user.userId !== stated.user_id) return null;
    // A browser states a user's session only once its sign-in (or link)
    // gave them an account; this never makes one.
    let session: Session;
    try {
      session = await sessionFor(user, "a sync session");
    } catch (error) {
      if (error instanceof NoJazzAccountError) return null;
      throw error;
    }
    const vouched = {
      backend_secret: core.backendSecret,
      backend_session: { ...session, authenticatedAt },
    };
    const rewritten = { ...parsed, ...vouched, auth: { ...auth, ...vouched } };
    return {
      prelude: new TextEncoder().encode(JSON.stringify(rewritten)),
      userId: user.userId,
      user,
      access: "backend",
      trusted: false,
      expiresAt: client?.expiresAt,
      // A scoped backend client's session ends with its token instead.
      ...(renewal && !client ? { renewal: true as const } : {}),
    };
  }

  /** `streamAuthReuseSeconds`, read live so a hot reload's options apply. */
  const streamAuthReuseMs = () =>
    (options.streamAuthReuseSeconds ?? DEFAULT_STREAM_AUTH_REUSE_SECONDS) * 1000;
  // HTTP stream sessions, by id, with the key that proves a request comes
  // from the client that opened them.
  const streams = new Map<
    string,
    {
      session: ClientSession;
      key: Buffer;
      end(code: number, reason: string): void;
      /** The last `authenticate` answer for a send, while it may be reused (see `ownStream`). */
      checked?: { credentials: string; userUntil: number; askedAt: number };
      /** Counts asks of `authenticate` for sends, so only the latest one's answer is kept. */
      authAsks: number;
    }
  >();
  // Sockets accepted for clients, so close() can end them.
  const clientSockets = new Set<WsLikeSocket>();
  // Why stream sessions this process served lately ended, by id: a send that
  // arrives after its session ended (refused at sign-in, say) is told that,
  // not that it reached the wrong instance.
  const endedStreams = new Map<string, { key: Buffer; reason: string }>();
  const ENDED_STREAMS_KEPT = 1000;

  function openStream(request: Request): Response {
    const id = randomUUID();
    // The id goes in URLs (and so in logs); the key only in a header.
    const key = randomBytes(32);
    let controller!: ReadableStreamDefaultController<Uint8Array>;
    let closed = false;
    const end = (code: number, reason: string) => {
      if (closed) return;
      closed = true;
      streams.delete(id);
      endedStreams.set(id, { key, reason: reason || `closed (${code})` });
      if (endedStreams.size > ENDED_STREAMS_KEPT) {
        endedStreams.delete(endedStreams.keys().next().value!);
      }
      try {
        controller.enqueue(encodeStreamClose(code, reason));
        controller.close();
      } catch {
        // The client already went away.
      }
    };
    const body = new ReadableStream<Uint8Array>({
      start(c) {
        controller = c;
      },
      cancel() {
        streams.get(id)?.session.close();
        end(1001, "client went away");
      },
    });
    let socket: ClientSession;
    try {
      socket = openClientSession(
        request,
        (error, event) => {
          if (error) return end(1011, error.message);
          if (event.kind === "message" && event.data) {
            if (!closed) controller.enqueue(encodeStreamRecord(STREAM_RECORD_MESSAGE, event.data));
          } else if (event.kind === "close") {
            end(event.code ?? 1000, event.reason ?? "");
          }
        },
        "stream",
      );
    } catch (error) {
      return new Response(error instanceof Error ? error.message : String(error), { status: 503 });
    }
    streams.set(id, { session: socket, key, end, authAsks: 0 });
    controller.enqueue(
      encodeStreamRecord(
        STREAM_RECORD_SESSION,
        new TextEncoder().encode(JSON.stringify({ id, key: key.toString("base64url") })),
      ),
    );
    return new Response(body, {
      headers: {
        "Content-Type": "application/octet-stream",
        "Cache-Control": "no-store",
        "X-Accel-Buffering": "no",
      },
    });
  }

  function holdsKey(request: Request, key: Buffer): boolean {
    const given = Buffer.from(request.headers.get(STREAM_KEY_HEADER) ?? "", "base64url");
    return given.length === key.length && timingSafeEqual(given, key);
  }

  /**
   * The stream session `id`, when `request` comes from the client that
   * opened it (it carries the session's key) and, once the session is
   * admitted as a user, from that user still: a session id alone (which
   * can end up in logs) doesn't let anyone act in it, before admission or
   * for a guest either.
   */
  async function ownStream(id: string, request: Request): Promise<ClientSession | Response> {
    const entry = streams.get(id);
    if (!entry) {
      const ended = endedStreams.get(id);
      if (ended !== undefined) {
        if (!holdsKey(request, ended.key))
          return new Response("not this stream's client", { status: 403 });
        return new Response(`stream session ended: ${ended.reason}`, { status: 410 });
      }
      // Sessions live in the process that opened them.
      return new Response(
        "unknown stream session: HTTP stream sessions need a single backend instance or sticky routing",
        { status: 404 },
      );
    }
    if (!holdsKey(request, entry.key)) {
      return new Response("not this stream's client", { status: 403 });
    }
    const socket = entry.session;
    if (socket.trusted) {
      const client = await backendClients.resolve(request);
      if (client === null || client === "refused" || client.kind !== "backend") {
        return new Response("not this backend client", { status: 403 });
      }
    } else if (socket.userId !== undefined) {
      // A send carrying the same credentials as one `authenticate` admitted
      // lately is the same user: an app save is several sends in a row, and
      // asking the app's auth (a session lookup) on each was most of their
      // server time. Any change to what `authenticate` may read asks it
      // again; so does an answer past its `expiresAt`, or older than
      // `streamAuthReuseSeconds`, so a sign-out elsewhere that kept this
      // cookie (or a ban) reaches the stream within that long, where before
      // it did on its next send. `revokeUser` ends the session at once.
      const credentials = streamCredentials(request);
      const checked = entry.checked;
      if (
        checked &&
        checked.credentials === credentials &&
        performance.now() - checked.askedAt < streamAuthReuseMs() &&
        Date.now() < checked.userUntil
      ) {
        return socket;
      }
      entry.checked = undefined;
      const ask = ++entry.authAsks;
      const askedAt = performance.now();
      const user = await authenticate(request);
      if (user?.userId !== socket.userId) return new Response("not signed in", { status: 403 });
      // Keep only the latest ask's answer (a slower earlier one must not
      // undo a refusal since), and none once the session ended meanwhile.
      if (streamAuthReuseMs() > 0 && entry.authAsks === ask && streams.get(id) === entry) {
        entry.checked = { credentials, userUntil: user.expiresAt * 1000, askedAt };
      }
    }
    return socket;
  }

  /**
   * A client's DELETE, ending its stream session. The key alone proves the
   * client here, unless the request is signed in as someone else: clients
   * end their sessions as they sign out, once the app's sign-in has gone, so
   * a signed-out request may end the session it holds the key of. A session
   * that already ended is done (204): its client often learns that only
   * from this answer (#5187).
   */
  async function endStream(id: string, request: Request): Promise<Response> {
    const entry = streams.get(id);
    if (!entry) {
      const ended = endedStreams.get(id);
      if (ended && holdsKey(request, ended.key)) return new Response(null, { status: 204 });
      const refused = await ownStream(id, request);
      return refused instanceof Response ? refused : new Response(null, { status: 204 });
    }
    if (!holdsKey(request, entry.key)) {
      return new Response("not this stream's client", { status: 403 });
    }
    const socket = entry.session;
    if (socket.trusted) {
      const client = await backendClients.resolve(request);
      if (client === null || client === "refused" || client.kind !== "backend") {
        return new Response("not this backend client", { status: 403 });
      }
    } else if (socket.userId !== undefined) {
      const user = await authenticate(request);
      if (user && user.userId !== socket.userId) {
        return new Response("signed in as someone else", { status: 403 });
      }
    }
    socket.close();
    return new Response(null, { status: 204 });
  }

  /**
   * Pass a send's records to the session as they arrive, each once the core
   * has room for it: the body is not read ahead of the core, so a client
   * sending faster than the core takes is held back by the request itself.
   */
  async function streamSend(id: string, request: Request): Promise<Response> {
    const socket = await ownStream(id, request);
    if (socket instanceof Response) return socket;
    // A send's records go in whole and in order: one send at a time.
    if (sendingStreams.has(id)) {
      return new Response("a send to this stream is in progress", { status: 409 });
    }
    sendingStreams.add(id);
    try {
      return await passStreamRecords(socket, request);
    } finally {
      sendingStreams.delete(id);
    }
  }

  /** Stream sessions with a send in progress. */
  const sendingStreams = new Set<string>();

  async function passStreamRecords(socket: ClientSession, request: Request): Promise<Response> {
    const refuse = (reason: string) => {
      socket.close();
      return new Response(reason, { status: 400 });
    };
    const records = new StreamRecordReader();
    const body = request.body?.getReader();
    for (;;) {
      const chunk = body ? await body.read() : { done: true as const, value: undefined };
      if (chunk.done) break;
      for (const record of records.push(chunk.value)) {
        if (
          record.kind !== STREAM_RECORD_MESSAGE ||
          record.payload.byteLength > MAX_STREAM_MESSAGE_BYTES
        ) {
          void body?.cancel().catch(() => undefined);
          return refuse("invalid record");
        }
        if (!(await socket.deliver(record.payload))) {
          void body?.cancel().catch(() => undefined);
          return new Response("session ended", { status: 410 });
        }
      }
      // A record no message may be: refused before it is buffered.
      if (records.pending > 5 + MAX_STREAM_MESSAGE_BYTES) {
        void body?.cancel().catch(() => undefined);
        return refuse("invalid record");
      }
    }
    if (records.pending > 0) return refuse("truncated record");
    return new Response(null, { status: 204 });
  }

  /** Close codes a socket may send: 1005/1006/1015 only describe a close. */
  function sendableCloseCode(code: number | undefined): number {
    if (code === undefined || code === 1005) return 1000;
    if (code === 1006 || code === 1015) return 1011;
    return code;
  }

  function acceptSocket(request: Request, ws: WsLikeSocket): void {
    if (!originAllowed(request)) {
      ws.close(1008, "origin not allowed");
      return;
    }
    // A paused socket reads no close handshake: resume it to close.
    const close = (code: number, reason: string) => {
      ws.resume?.();
      ws.close(code, reason);
    };
    let socket: ClientSession;
    try {
      socket = openClientSession(
        request,
        (error, event) => {
          if (error) return close(1011, error.message);
          if (event.kind === "message" && event.data) ws.send(event.data);
          else if (event.kind === "close") {
            close(sendableCloseCode(event.code), event.reason ?? "");
          }
        },
        "socket",
      );
    } catch (error) {
      close(1013, error instanceof Error ? error.message : String(error));
      return;
    }
    clientSockets.add(ws);
    // Messages go to the core in order, each once it has room; the socket
    // is not read while one waits, so a fast client is held back.
    let waiting = 0;
    ws.on("message", (data) => {
      waiting += 1;
      ws.pause?.();
      // `deliver` resolves false, never rejects, when the session fails.
      void socket.deliver(toBytes(data)).then((ok) => {
        waiting -= 1;
        if (!ok) close(1000, "session ended");
        else if (waiting === 0) ws.resume?.();
      });
    });
    ws.on("close", () => {
      clientSockets.delete(ws);
      socket.close();
    });
    ws.on("error", () => socket.close());
  }

  /**
   * Whether a browser on the request's origin may act as its user here.
   * Sign-in and sync ride the app's own session (usually a cookie), which a
   * browser also attaches to requests that other pages start, so a request
   * from another origin is refused: one with no Origin (a non-browser
   * client, which holds no ambient cookie) passes. The backend's own origin
   * is the host the request was sent to, as a proxy forwards it.
   */
  /** This process upgrades sockets for handle() and nodeHandler (set by attach()). */
  let upgradesSockets = options.upgradesSockets ?? false;
  let attached = false;

  function originAllowed(request: Request): boolean {
    const origin = request.headers.get("origin");
    if (origin === null) {
      const site = request.headers.get("sec-fetch-site");
      return site === null || site === "same-origin" || site === "none";
    }
    if (allowedOrigins.has(origin)) return true;
    let parsed: URL;
    try {
      parsed = new URL(origin);
    } catch {
      return false; // "null" (a sandboxed or opaque origin) or garbage
    }
    const requestHost =
      request.headers.get("x-forwarded-host")?.split(",")[0]?.trim() ||
      request.headers.get("host") ||
      new URL(request.url).host;
    if (parsed.host !== requestHost) return false;
    // A page over plain http may not act on a backend reached over https. The
    // other way round is allowed: a proxy that ends TLS may hand us plain http.
    const requestScheme =
      request.headers.get("x-forwarded-proto")?.split(",")[0]?.trim().toLowerCase() ||
      new URL(request.url).protocol.replace(/:$/, "");
    return !(requestScheme === "https" && parsed.protocol === "http:");
  }

  /**
   * A trusted backend client asks to sync as a backend (what a backend's
   * own client asks its core first). Only its token admits it: the core is
   * asked with this backend's secret. Anyone else gets the 404 this route
   * has without backend clients.
   */
  async function admitBackendClient(request: Request): Promise<Response> {
    const client = await backendClients.resolve(request);
    if (client === null) return new Response("Not found", { status: 404 });
    if (client === "refused" || client.kind !== "backend") {
      return new Response("not a trusted backend client", { status: 401 });
    }
    if (request.method !== "POST") return new Response(null, { status: 405 });
    const response = await core.handle(
      "POST",
      `/apps/${encodeURIComponent(accountAppId(appId))}/backend/admit`,
      [["x-jazz-backend-secret", core.backendSecret]],
      new Uint8Array(0),
      "backend",
    );
    if (response.status !== 204) return new Response(null, { status: 502 });
    // The bundle this backend pins the client's socket to (see
    // `pinnedSocket`): a client that evaluates its users' reads against its
    // own permissions checks they are the ones published here (jazz#5808).
    return new Response(null, {
      status: 204,
      headers: pin === undefined ? undefined : { [BUNDLE_HEADER]: pin },
    });
  }

  /**
   * A trusted backend client asks for a user's session, to act for them
   * (`client.forUser`): the account `forReqUser` would act as for a request
   * of theirs. Never creates an account (see `createAccountFor`). Anyone but
   * a trusted machine gets what `admitBackendClient` gives them.
   */
  async function backendClientUserSession(request: Request): Promise<Response> {
    const client = await backendClients.resolve(request);
    if (client === null) return new Response("Not found", { status: 404 });
    if (client === "refused" || client.kind !== "backend") {
      return new Response("not a trusted backend client", { status: 401 });
    }
    if (request.method !== "POST") return new Response(null, { status: 405 });
    let userId: unknown;
    try {
      ({ userId } = (await request.json()) as { userId?: unknown });
    } catch {
      return new Response("expected a JSON body", { status: 400 });
    }
    if (typeof userId !== "string" || userId === "") {
      return new Response("userId must be a non-empty string", { status: 400 });
    }
    let account: string | null;
    try {
      account = await existingAccountOf(userId);
    } catch (error) {
      // The core refuses this identity (it was revoked): say so, as
      // `backendUser` does, rather than fail as a server error.
      if ((error as { status?: number }).status === 403)
        return Response.json({ code: "identity_not_authorized" }, { status: 403 });
      throw error;
    }
    const noStore = { "Cache-Control": "no-store" };
    if (account === null)
      return Response.json({ code: "no_account" }, { status: 404, headers: noStore });
    return Response.json({ account, issuer }, { headers: noStore });
  }

  /**
   * The session `forReqUser` and `withAttribution` act as: the user
   * `authenticate` names (on the account they already have), or, when
   * `authenticate` lets the request in as a device account and the caller
   * takes device accounts, the device account whose proof it carries. Null
   * when neither names anyone.
   */
  async function requestSession(
    request: Request,
    caller: string,
    deviceAccounts: boolean,
  ): Promise<Session | null> {
    const answer = await requestAnswer(request);
    if (answer === null) return null;
    if (answer !== "device-account") return sessionFor(answer, caller);
    if (!deviceAccounts) return null;
    const device = await deviceAccountOf(request);
    return device && deviceAccountSession(device, appId, device.audience);
  }

  /**
   * The device account a plain request proves it is, for a request
   * `authenticate` let in as one: its local-first token as `Authorization:
   * Bearer` (`db.getDeviceAccountProof()`), checked as a socket's is.
   * Its signature, issuer and expiry, and an audience of this app or one of
   * this endpoint's URLs (`guestAudience`, so a proof for another endpoint
   * is refused); then the core admits it (`found-local-first`), which
   * refuses a key a link retired and names the account the key opens. Null
   * for a request with no proof; a proof that doesn't verify or isn't
   * admitted throws a {@link RequestAuthenticationError}.
   */
  async function deviceAccountOf(
    request: Request,
  ): Promise<{ token: string; subject: string; account: string; audience: string } | null> {
    const token = deviceProofOf(request);
    if (token === null) return null;
    const audience = guestAudience(request, token);
    if (!audience) {
      throw new RequestAuthenticationError(
        "the request's device-account proof is invalid, expired or for another endpoint",
        { code: "invalid_device_proof" },
      );
    }
    const { subject } = audience;
    const verifiedFor = audience.endpoint ?? appId;
    let account: string;
    try {
      ({ account } = await adminAccounts("found-local-first", {
        identity: { issuer: LOCAL_FIRST_JWT_ISSUER, subject },
        ...(audience.endpoint !== undefined ? { audience: audience.endpoint } : {}),
      }));
    } catch (error) {
      const { status, code } = error as { status?: number; code?: string };
      if (code === LOCAL_FIRST_AUTH_DISABLED) {
        warnGuestsOffOnCore();
        throw error;
      }
      // The core refuses this key: a link retired it (`guestKeyAfterLink`).
      if (status === 403 && code === IDENTITY_NOT_AUTHORIZED) {
        throw new RequestAuthenticationError("the request's device account key was revoked", {
          code: "device_account_revoked",
        });
      }
      throw error;
    }
    return { token, subject, account, audience: verifiedFor };
  }

  /**
   * The endpoint URLs a browser may have named this backend by, as its client
   * scope (see `clientScope`): the page's origin when it is one this backend
   * serves, and this request's own host, each with `basePath`.
   */
  function endpointAudiences(request: Request): string[] {
    if (publicUrls.length) return publicUrls;
    const audiences = new Set<string>();
    // The page origin when it is this Host or an allowed origin, and this
    // Host. A browser can't forge Host, but a caller reaching this backend
    // directly can, so production backends should set `publicUrl`.
    // X-Forwarded-Host is never read here.
    const url = new URL(request.url);
    const host = request.headers.get("host") || url.host;
    const forwardedProto = request.headers
      .get("x-forwarded-proto")
      ?.split(",")[0]
      ?.trim()
      .toLowerCase();
    const scheme = forwardedProto === "https" || url.protocol === "https:" ? "https" : "http";
    const origin = request.headers.get("origin");
    if (origin) {
      try {
        const parsed = new URL(origin);
        if (allowedOrigins.has(parsed.origin) || parsed.host === host)
          audiences.add(`${parsed.origin}${basePath}`);
      } catch {
        // Not an origin a page has.
      }
    }
    try {
      audiences.add(`${new URL(`${scheme}://${host}`).origin}${basePath}`);
    } catch {
      // A host header no URL takes.
    }
    return [...audiences];
  }

  const warnedAudiences = new Set<string>();
  let warnedHeaderAudience = false;
  /** Say once per audience why a guest's proof was refused, so a proxy mismatch is visible. */
  function warnUnknownAudience(token: string, accepted: string[], isAudience = false) {
    const audience = isAudience ? token : parseJwtPayload(token)?.aud;
    const named = typeof audience === "string" ? audience : JSON.stringify(audience);
    if (warnedAudiences.has(named) || warnedAudiences.size > 100) return;
    warnedAudiences.add(named);
    console.warn(
      `createJazz: refused a device account whose proof is for ${named}; this endpoint accepts ${JSON.stringify([appId, ...accepted])}. If browsers reach Jazz through a proxy that changes the host or path, set publicUrl to the URL they use.`,
    );
  }

  /**
   * What a device account's proof is for: this app (an app whose browser
   * clients still name its id, or carry it as their `scope`), one of this
   * endpoint's URLs, or neither (null).
   */
  function guestAudience(
    request: Request,
    token: string,
  ): { endpoint?: string; subject: string } | null {
    try {
      return { subject: verifyLocalFirstToken(token, appId) };
    } catch {
      // Not this app's id; try the endpoint.
    }
    const endpoints = endpointAudiences(request);
    for (const endpoint of endpoints) {
      try {
        const subject = verifyLocalFirstToken(token, endpoint);
        if (!publicUrls.length && !warnedHeaderAudience && !isLocalEndpoint(endpoint)) {
          warnedHeaderAudience = true;
          console.warn(
            `createJazz: vouched for a device account of ${endpoint}, taken from the request's headers. Set publicUrl to the URL browsers use so a caller can't name another host.`,
          );
        }
        return { endpoint, subject };
      } catch {
        // Not this one.
      }
    }
    warnUnknownAudience(token, endpoints);
    return null;
  }

  /**
   * The namespace a linking guest names for its account: this app (no
   * audience, or the app's id), one of this endpoint's URLs, or neither (null).
   */
  function linkAudience(request: Request, audience: unknown): { endpoint?: string } | null {
    // Tokens name their audience as given or as its app id (a UUID).
    const names = (value: string) => audience === value || audience === accountAppId(value);
    if (audience === undefined || (typeof audience === "string" && names(appId))) return {};
    if (typeof audience !== "string") return null;
    const endpoints = endpointAudiences(request);
    const endpoint = endpoints.find(names);
    if (endpoint !== undefined) return { endpoint };
    warnUnknownAudience(audience, endpoints, true);
    return null;
  }

  /** The path below `basePath`, or null for a request Jazz doesn't serve. */
  function innerPath(request: Request): string | null {
    const { pathname } = new URL(request.url);
    if (pathname === basePath) return "/";
    if (!pathname.startsWith(`${basePath}/`)) return null;
    return pathname.slice(basePath.length);
  }

  /**
   * Answer `request`. `upgrades`: whether the handler it came through
   * upgrades sockets on this host, which decides what a plain request for
   * the socket path is told.
   */
  async function handle(request: Request, upgrades = upgradesSockets): Promise<Response> {
    try {
      return await route(request, upgrades);
    } catch (error) {
      if (error instanceof AuthenticateExpiresAtError) {
        // The app's own setup is wrong, the same way on every request: tell
        // the client by a stable code it explains (naming the fix), and log
        // the detail (what `authenticate` returned) here once. The response
        // carries nothing of the app's answer.
        warnMissingExpiry(error);
        return new Response(AUTHENTICATE_EXPIRES_AT_MISSING, {
          status: 500,
          headers: { "Cache-Control": "no-store" },
        });
      }
      if (isAuthenticationUnavailableError(error)) {
        // The identity provider is down, not the app's code: the client
        // retries and stays signed in. The reason stays in the logs.
        console.error(error);
        return new Response(AUTHENTICATION_UNAVAILABLE, {
          status: 503,
          headers: { "Retry-After": "5", "Cache-Control": "no-store" },
        });
      }
      if (isThrownByAuthenticate(error)) {
        // The reason (it can name the app's internals) stays in the logs.
        console.error(AUTHENTICATE_THREW_MESSAGE, error);
        return new Response(AUTHENTICATE_FAILED, {
          status: 500,
          headers: { "Cache-Control": "no-store" },
        });
      }
      if (!(error instanceof BackendClientsUnavailable)) throw error;
      // The reason stays in the backend's logs.
      console.error(error);
      return new Response("backend client keys unavailable", {
        status: 503,
        headers: { "Retry-After": "5" },
      });
    }
  }

  /**
   * `handle(request)`, through the app's `refresh` middleware when it has
   * one: the one route a browser asks before its sync session expires.
   */
  async function refreshThen(
    request: Request,
    handle: (request: Request) => Promise<Response>,
  ): Promise<Response> {
    if (!options.refresh) return handle(request);
    // Only the browser's own POST, which `route` checked the origin of: a
    // cross-site navigation (a GET) must never rotate the app's session.
    if (request.method !== "POST") return new Response(null, { status: 405 });
    const response = await options.refresh(request, (next) => {
      if (!isRequestLike(next)) {
        throw new TypeError("createJazz: refresh must call next with a Request");
      }
      return handle(next);
    });
    if (!isResponseLike(response)) {
      throw new TypeError("createJazz: refresh must return the Response next gave it (or another)");
    }
    return response;
  }

  async function route(request: Request, upgrades: boolean): Promise<Response> {
    const path = innerPath(request);
    if (path === null) return new Response("Not found", { status: 404 });
    // Read by a page on any origin (a backend on another origin than its
    // app): it carries no cookie, and says nothing that isn't public but to
    // the holder of the key a proof names.
    if (/^\/apps\/[^/]+\/accounts\/founding$/.test(path)) {
      return withFoundingCors(await localFirstFounding(request));
    }
    if (request.method !== "GET" && request.method !== "HEAD" && !originAllowed(request)) {
      return new Response("origin not allowed", { status: 403 });
    }
    if (path === "/inspect" || path.startsWith("/inspect/")) {
      return inspector.handle(request, path);
    }
    if (/^\/apps\/[^/]+\/accounts\/backend-sign-in$/.test(path)) {
      return backendSignIn(request);
    }
    if (/^\/apps\/[^/]+\/accounts\/backend-user$/.test(path)) {
      return refreshThen(request, backendUser);
    }
    if (/^\/apps\/[^/]+\/backend\/admit$/.test(path)) {
      return admitBackendClient(request);
    }
    if (/^\/apps\/[^/]+\/backend\/user-session$/.test(path)) {
      return backendClientUserSession(request);
    }
    if (/^\/apps\/[^/]+\/accounts\/backend-link$/.test(path)) {
      return backendLink(request);
    }
    if (/^\/apps\/[^/]+\/accounts\/backend-link\/challenge$/.test(path)) {
      return backendLinkChallenge(request);
    }
    const stream = /^\/apps\/[^/]+\/stream(?:\/([^/]+))?$/.exec(path);
    if (stream) {
      const id = stream[1] && decodeURIComponent(stream[1]);
      if (!id && request.method === "POST") return openStream(request);
      if (id && request.method === "POST") return streamSend(id, request);
      if (id && request.method === "DELETE") return endStream(id, request);
      return new Response(null, { status: 405 });
    }
    if (path.endsWith("/ws")) {
      // A plain request for the socket path: the browser client asks this
      // after a socket failed before it opened. Where this host upgrades
      // sockets (attach(), or Vercel), that failure was transient (a
      // restart, a draining instance) and the client should retry the
      // socket. Only where it can't does the marker send it to the stream
      // at once; the client also switches after several failed sockets in
      // a row, when something in between doesn't pass upgrades on. It asks
      // with a POST, so a page origin the socket was refused for is refused
      // here too (403, above), and not taken for a proxy's doing.
      if (upgrades) {
        return new Response("Upgrade to a WebSocket", { status: 426 });
      }
      return useHttpStream();
    }
    if (!PUBLIC_APP_ROUTES.test(path)) return new Response("Not found", { status: 404 });
    const url = new URL(request.url);
    const body =
      request.method === "GET" || request.method === "HEAD"
        ? Buffer.alloc(0)
        : Buffer.from(await request.arrayBuffer());
    const headers = headerPairs(request.headers);
    // A browser names the app however its scope does; the core knows it by id.
    const corePath = path.replace(/^\/apps\/[^/]+/, `/apps/${encodeURIComponent(appId)}`);
    return coreResponse(
      await core.handle(
        request.method,
        corePath + url.search,
        store.kind === "remote" || store.kind === "vercel"
          ? headers.filter(([name]) => REMOTE_FORWARDED_HEADERS.includes(name!.toLowerCase()))
          : headers,
        body,
      ),
    );
  }

  async function nextHandler(request: Request): Promise<Response> {
    const path = innerPath(request);
    // On Vercel this handler upgrades sockets (below), once `ws` is
    // installed; elsewhere (next dev) only if attach() runs on the same
    // server. Where it can't, a socket gets the HTTP stream marker, as a
    // plain request for the socket path does.
    const onVercel = onVercelHost();
    const vercelUpgrades = onVercel && (await vercelUpgradesSockets());
    if (
      request.method === "GET" &&
      path?.endsWith("/ws") &&
      request.headers.get("upgrade")?.toLowerCase() === "websocket" &&
      onVercel
    ) {
      if (!originAllowed(request)) return new Response("origin not allowed", { status: 403 });
      if (!vercelUpgrades) return useHttpStream();
      // An optional peer: a literal import inside `try`, so bundlers report
      // a missing one at runtime, not on every route (see importSandboxSdk).
      let vercelFunctions: {
        upgradeWebSocket(
          handler: (ws: WsLikeSocket) => void,
          options?: { maxPayload?: number },
        ): Response;
        getDeadline?(): Date | undefined;
      };
      try {
        vercelFunctions = (await backendNative().importPeer(
          "@vercel/functions",
        )) as unknown as typeof vercelFunctions;
      } catch (error) {
        throw optionalPeerImportError("Jazz on Vercel", "@vercel/functions", error);
      }
      const { upgradeWebSocket } = vercelFunctions;
      // The socket ends with this invocation, at the route's maxDuration:
      // close it just before, so the client reconnects without a stall.
      const deadline = vercelFunctions.getDeadline?.()?.getTime();
      return upgradeWebSocket(
        (ws) =>
          acceptSocket(request, deadline === undefined ? ws : closingBeforeDeadline(ws, deadline)),
        { maxPayload: MAX_STREAM_MESSAGE_BYTES },
      );
    }
    return handle(request, upgradesSockets || vercelUpgrades);
  }

  function nodeRequest(req: IncomingMessage): Request {
    const host = req.headers.host ?? "localhost";
    const headers = new Headers();
    for (const [name, value] of Object.entries(req.headers)) {
      if (value === undefined) continue;
      for (const item of Array.isArray(value) ? value : [value]) headers.append(name, item);
    }
    const hasBody = req.method !== "GET" && req.method !== "HEAD";
    // A body parser mounted before nodeHandler (express.json(), express.raw())
    // has read the stream already: its buffer is the body, or nothing is.
    const parsed = (req as { body?: unknown }).body;
    // No bytes to read: what a parser made of nothing (`{}`) doesn't matter.
    const empty =
      req.headers["content-length"] === "0" ||
      (req.headers["content-length"] === undefined &&
        req.headers["transfer-encoding"] === undefined);
    const json = /^application\/json\b/i.test(req.headers["content-type"] ?? "");
    let body: BodyInit | undefined;
    if (hasBody && req.readableEnded) {
      if (parsed instanceof Uint8Array) {
        body = parsed as BodyInit;
      } else if (empty) {
        body = undefined;
      } else if (json && parsed !== null && typeof parsed === "object") {
        // express.json()'s result: Jazz's JSON routes read it as JSON again
        // (none signs its bytes), so it serves as the body.
        body = JSON.stringify(parsed);
        headers.delete("content-length");
      } else {
        throw new Error(
          "jazz: the request body was already read by another handler; mount jazz.nodeHandler before body parsers such as express.json()",
        );
      }
    } else if (hasBody) {
      body = req as unknown as BodyInit;
    }
    const request = new Request(`http://${host}${req.url ?? "/"}`, {
      method: req.method,
      headers,
      ...(body === undefined ? {} : { body, duplex: "half" }),
    } as RequestInit);
    const address = req.socket?.remoteAddress;
    if (address) remoteAddresses.set(request, address);
    return request;
  }

  function nodeHandler(req: IncomingMessage, res: ServerResponse, next?: () => void): void {
    // Only Jazz's own paths: a request for the app passes on untouched, its
    // body unread, whatever read it before.
    const pathname = requestPathname(req.url);
    if (pathname === null || (pathname !== basePath && !pathname.startsWith(`${basePath}/`))) {
      if (next) return next();
      res.statusCode = 404;
      res.end();
      return;
    }
    let request: Request;
    try {
      request = nodeRequest(req);
    } catch (error) {
      console.error(error instanceof Error ? error.message : error);
      // A code the client reports, so the browser doesn't fail silently.
      res.statusCode = 500;
      res.end("request_body_already_read");
      return;
    }
    void handle(request).then(
      async (response) => {
        res.statusCode = response.status;
        response.headers.forEach((value, name) => res.setHeader(name, value));
        if (!response.body) return void res.end();
        res.flushHeaders();
        const reader = response.body.getReader();
        res.on("close", () => void reader.cancel().catch(() => undefined));
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          res.write(value);
        }
        res.end();
      },
      (error) => {
        // The reason stays in the backend's logs, not in the response.
        console.error("jazz: request failed", error);
        res.statusCode = 500;
        res.end("Internal error");
      },
    );
  }

  function upgrade(wss: SocketUpgrader, req: IncomingMessage, socket: Duplex, head: Buffer): void {
    let request: Request;
    try {
      request = nodeRequest(req);
    } catch {
      // A request no URL can be made of (a bad Host header).
      socket.end(BAD_UPGRADE);
      return;
    }
    const path = innerPath(request);
    if (path === null || !SOCKET_PATH.test(path)) return void socket.end(BAD_UPGRADE);
    if (!originAllowed(request)) {
      socket.end("HTTP/1.1 403 Forbidden\r\nConnection: close\r\n\r\n");
      return;
    }
    wss.handleUpgrade(req, socket, head, (ws) => acceptSocket(request, ws));
  }

  function markAttached(): void {
    upgradesSockets = true;
    attached = true;
  }

  // The Inspector follows `reload`: it reads the current options each time.
  let schemaOf: {
    app: CreateJazzOptions["app"];
    schema: ReturnType<typeof resolveSchemaSource>;
  } | null = null;
  const inspector = createInspector({
    appId,
    browserFounding: async () => ((await coreFoundsUnderAppId()) ? accountAppId(appId) : undefined),
    get basePath() {
      return basePath;
    },
    get publicUrls() {
      return publicUrls;
    },
    schema: () => {
      if (schemaOf?.app !== options.app) {
        schemaOf = { app: options.app, schema: resolveSchemaSource(options.app) };
      }
      return schemaOf.schema;
    },
    get permissions() {
      return compiledPermissionsOf(options);
    },
    db: () => backend.db,
    dbAs: async (user) => backendDbForSession(backend, await sessionFor(user, "inspect `as`")),
    sessions: () =>
      [...liveSessions].map(({ session: live, transport, openedAt }): InspectSessionInfo => ({
        userId: live.userId ?? null,
        kind: live.trusted ? "backend-client" : live.userId === undefined ? "guest" : "user",
        transport,
        openedAt,
      })),
    get hook() {
      return options.inspect;
    },
    get options() {
      return options.inspector ?? NO_INSPECTOR_OPTIONS;
    },
    tokenSecret: async () => {
      const configured = options.inspector?.tokenSecret;
      if (configured !== undefined) return configured;
      if (store.kind === "remote") return store.secret ?? null;
      if (store.kind === "sqlite") return (core as Core).tokenSecret ?? null;
      if (store.kind === "memory") return memoryTokenSecret;
      // A Vercel core's only credential is the function's OIDC token: there
      // is no shared secret to sign with.
      return null;
    },
    remoteAddress: (request) => remoteAddresses.get(request),
    serveUi: createInspectorUi(),
  });

  let closing: Promise<void> | undefined;
  return {
    appId,
    get basePath() {
      return basePath;
    },
    reload,
    handle: (request) => handle(request),
    next: () => ({ GET: nextHandler, POST: nextHandler, DELETE: nextHandler }),
    upgrade,
    markAttached,
    nodeHandler,
    acceptSocket,
    get db() {
      return backend.db;
    },
    linkIdentity,
    async forReqUser(request) {
      const who = await requestSession(request, "forReqUser", true);
      if (!who) throw signedOut("forReqUser");
      return backendDbForSession(backend, who);
    },
    async withAttribution(request, options) {
      const who = await requestSession(
        request,
        "withAttribution",
        options?.deviceAccounts === true,
      );
      if (!who) throw signedOut("withAttribution");
      return backendDbAttributedTo(backend, who);
    },
    async accountFor(request, options) {
      const answer = await requestAnswer(request);
      if (answer === null) return null;
      if (answer === "device-account") {
        if (options?.deviceAccounts !== true) return null;
        const device = await deviceAccountOf(request);
        return device?.account ?? null;
      }
      return existingAccountOf(answer.userId);
    },
    async createAccountFor(userId) {
      if (typeof userId !== "string" || userId === "")
        throw new Error("createAccountFor: pass the user's id, as your authenticate names it");
      return accountOf(userId);
    },
    async revokeUser(userId) {
      if (typeof userId !== "string" || userId === "")
        throw new Error("revokeUser: pass the user's id, as your authenticate names it");
      // Sessions whose `authenticate` started before now end, wherever they
      // are served.
      const revokedBefore = Date.now();
      let ended = 0;
      for (const { session } of [...liveSessions]) {
        if (session.trusted) continue;
        // A session still signing in may turn out to be theirs: its
        // `authenticate` may have read their cookie before the app ended it.
        if (session.userId === undefined) session.revokeWhileAdmitting(userId);
        if (session.userId !== userId) continue;
        session.revoke("revokeUser");
        ended += 1;
      }
      // The core ends the sessions other instances serve (on serverless,
      // usually not this one), and refuses any they admit later on an
      // `authenticate` answer from before now.
      try {
        await adminAccountsCall("revoke-sessions", { identity: identity(userId), revokedBefore });
      } catch (error) {
        // A core without the route: only this instance's sessions end.
        // The route never answers 404 itself (a refused secret is 401/403,
        // a core without a registry 503), so any 404 means it's missing.
        if ((error as { status?: number }).status !== 404) throw error;
        warnNoCoreRevocation();
      }
      return ended;
    },
    close() {
      closing ??= (async () => {
        // Every client connection ends, so the host's own shutdown (which
        // waits for the connections it serves) can finish, and the clients
        // reconnect to whichever instance serves next.
        for (const stream of [...streams.values()]) {
          stream.session.close();
          stream.end(1012, "server shutting down");
        }
        streams.clear();
        for (const ws of [...clientSockets]) {
          ws.resume?.();
          ws.close(1012, "server shutting down");
        }
        clientSockets.clear();
        await Promise.all([...retiring].map((close) => close()));
        // Writes that resolved at the "local" tier may still be on their way
        // to the core. Hand them over before closing it, so a close right
        // after a write never loses it.
        const timer = setTimeout(() => backend.db.abortGracefulShutdown(), CLOSE_SYNC_TIMEOUT_MS);
        await backend
          .shutdown({ waitForSync: true })
          .catch((error: unknown) => {
            console.warn("Jazz backend closed before every write reached the core.", error);
          })
          .finally(() => clearTimeout(timer));
        await session.close();
        await core.close();
      })();
      return closing;
    },
  };
}

/**
 * Run Jazz inside your backend. It applies the schema, migrations and
 * permissions your code declares to its core (in this process, or a remote
 * one), and serves sync on your own origin under `basePath`. There is no
 * separate deploy step: a rollback of your backend rolls Jazz back with it.
 *
 * It opens nothing when called, so a module can export it at its top level:
 * the store opens on first use (a request, a `db` call, `ready()`). A process
 * runs one Jazz per store (a `sqlite()` directory, a `vercel()` core): a
 * later `createJazz` for it (a dev server's hot reload, another module
 * graph) returns that same Jazz with the later
 * call's app, permissions and options. Each `remote()` and `memory()` store
 * is its own: a module that hot reloads keeps that Jazz across reloads
 * itself, or closes it.
 */
export function createJazz(options: CreateJazzOptions): Jazz {
  jazzSettings(options);
  return openFacade(options);
}

/**
 * `createJazz` for a test harness that fronts a test core with `remote()`
 * (`startTestJazz`): its apps may be defined in code with
 * `{ migrations: "none" }`, as a test's are. Not exported to apps.
 */
export function createTestJazz(options: CreateJazzOptions): Jazz {
  jazzSettings(options);
  // A test's app is defined in code: the project's committed files describe
  // another, so there is nothing to compare it with.
  testHarnessOptions.add(options);
  return openFacade(options);
}

/** The options of `createTestJazz` calls, which skip {@link checkRunningBindings}. */
const testHarnessOptions = new WeakSet<CreateJazzOptions>();

/** What the Rust loader made of each options' bindings and permissions file, once checked. */
const compiled = new WeakMap<CreateJazzOptions, LoadedBackendApp>();

/** The checked permissions of options {@link compiledApp} has loaded. */
function compiledPermissionsOf(options: CreateJazzOptions): CompiledPermissionsMap {
  const loaded = compiled.get(options);
  if (!loaded) throw new Error("createJazz: the app's permissions are not loaded yet");
  return loaded.permissions;
}

/**
 * Check the app's bindings and permissions and compile the permissions with
 * Jazz's Rust loader, as `jazz-tools generate` checks them: refused when the
 * bindings were generated from another jazz.app.json than the project's
 * (stale bindings), or when jazz.permissions.json doesn't hold for the
 * app's schema. A deployed backend without jazz.app.json in reach checks
 * only the permissions.
 */
async function compiledApp(options: CreateJazzOptions): Promise<LoadedBackendApp> {
  const cached = compiled.get(options);
  if (cached) return cached;
  const bound = boundAppOf(options.app);
  // Jazz's loader through a static jazz-napi import, so bundlers and file
  // tracers (Next.js, Vercel) ship the addon with the backend.
  provideCodegenNapi(backendNative().codegen);
  if (!testHarnessOptions.has(options) && backendNative().host === "node")
    await checkRunningBindings(bound.source);
  const permissions = options.permissions as unknown;
  // `$schema` names the file's version; a legacy (pre-alpha.66) file has `format`.
  if (
    !isRecord(permissions) ||
    (typeof permissions.$schema !== "string" && typeof permissions.format !== "number")
  ) {
    throw new Error(
      'createJazz: `permissions` must be the app\'s jazz.permissions.json, imported as JSON: `import permissions from "./jazz.permissions.json" with { type: "json" }`.',
    );
  }
  let loaded;
  try {
    loaded = await loadBackendApp(bound, JSON.stringify(permissions));
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    throw new Error(`createJazz: ${message}`, { cause: error });
  }
  // Like the Rust runtime, check the current schema's system tables. They
  // also carry forward into versions that remove their encryption declarations.
  const current = bound.schema.schemas.find(
    ({ hash }) => hash.toLowerCase() === loaded.current,
  )?.schema;
  const tables = isRecord(current) ? current.tables : undefined;
  const hasEncryptionTables = isRecord(tables) && hasSystemTables(tables);
  if (
    hasEncryptionTables &&
    (!declaresEncryption(options.app) ||
      typeof (backendNative().Db as { openMemoryAsBackendKeyless?: unknown })
        .openMemoryAsBackendKeyless !== "function")
  ) {
    throw new Error(
      "createJazz: this backend cannot open the encrypted app with keyless hooks; rebuild the Jazz native artifact",
    );
  }
  for (const warning of loaded.warnings) console.warn(`jazz: ${warning}`);
  compiled.set(options, loaded);
  return loaded;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** What the generated bindings passed to `bindApp`, or a refusal naming where `app` comes from. */
function boundAppOf(app: BackendSchemaInput) {
  let schema;
  try {
    schema = resolveSchemaSource(app);
  } catch (error) {
    // A CommonJS-wrapped bindings module says so itself, with its fix.
    const message = error instanceof Error ? error.message : "";
    throw new Error(
      message.includes("arrived as { default: … }")
        ? `createJazz: ${message}`
        : 'createJazz: `app` must be the app that jazz.generated.ts exports (`import { app } from "./jazz.generated"`).',
      { cause: error },
    );
  }
  const bound = boundApp(schema);
  if (!bound) {
    throw new Error(
      'createJazz: `app` must be the app that jazz.generated.ts exports (`import { app } from "./jazz.generated"`); ' +
        "run `npx jazz-tools generate` to generate it, or see https://jazz.tools/docs/operating/backups-and-upgrades#upgrading-from-alpha70-to-beta0 for an alpha.64 app.",
    );
  }
  return bound;
}

function openFacade(options: CreateJazzOptions): Jazz {
  // Checked at startup, so a missing `ws` is in the logs before the first socket.
  if (onVercelHost()) void vercelUpgradesSockets();
  const store = runningStore(options.store);
  const key = storeKey(store);
  const entries = registry();
  const shared = key === undefined ? undefined : entries.get(key);
  if (shared && !shared.closing) {
    adoptStore(shared, store);
    shared.options = options;
    return shared.jazz;
  }
  // A Jazz for this store still closing: the new one opens once it let go.
  const entry = newEntry(options, store, key, shared?.released);
  if (key !== undefined) entries.set(key, entry);
  return entry.jazz;
}

/** One store's Jazz in this process, shared by every `createJazz` for it. */
interface Entry {
  key: string | undefined;
  store: JazzStore;
  /** The latest call's options: the ones the next use applies. */
  options: CreateJazzOptions;
  opening?: Promise<OpenedJazz>;
  opened?: OpenedJazz;
  /** The options `opened` runs with. */
  applied?: CreateJazzOptions;
  reloading?: Promise<void>;
  /** The last open failed: the next try waits until `retryAt`. */
  failure?: { error: unknown; retryAt: number; delayMs: number };
  /** Set by `close()`: what it resolves with. */
  closing?: Promise<void>;
  /** Resolves once the store is closed, even after a `close()` that gave up waiting. */
  released?: Promise<void>;
  /** A previous Jazz for this store, closing: this one opens once it is released. */
  after?: Promise<void>;
  /** `attach()` ran: the Jazz it opens upgrades sockets. */
  attached?: boolean;
  jazz: Jazz;
}

/** How long a session a reload replaced stays open for the requests still using it. */
const RETIRED_SESSION_GRACE_MS = 60_000;
/** How long `close()` waits for a store still opening before it gives up on it. */
export const CLOSE_WAITS_FOR_OPEN_MS = 30_000;
/** A failed open is tried again after this, doubling up to `MAX_OPEN_RETRY_MS`. */
const FIRST_OPEN_RETRY_MS = 1_000;
const MAX_OPEN_RETRY_MS = 30_000;
/** At most this many sockets wait for the store to open, each holding at most this much. */
export const MAX_HELD_SOCKETS = 1_000;
export const MAX_HELD_SOCKET_BYTES = 4 * 1024 * 1024;

const REGISTRY = Symbol.for("jazz-tools.createJazz.stores");

/**
 * Open stores by key, on `globalThis` so that two copies of this module
 * (a bundler's server and route chunks, a hot reload) share them.
 */
function registry(): Map<string, Entry> {
  const scope = globalThis as { [REGISTRY]?: Map<string, Entry> };
  return (scope[REGISTRY] ??= new Map());
}

/**
 * The store's identity in this process: one Jazz runs per store, so a hot
 * reload finds the one it opened. A `remote()` store has none: two
 * backends (deployments, tests) may each run their own Jazz on one remote
 * app, with their own permissions. Nor has a `memory()` store, a new,
 * empty database each time. A module that hot reloads keeps such a Jazz
 * across reloads itself (on `globalThis`), or closes it.
 */
function storeKey(store: JazzStore): string | undefined {
  if (store.kind === "sqlite") return `sqlite:${resolve(store.path)}`;
  if (store.kind === "vercel") {
    const project = store.options.credentials?.projectId ?? process.env.VERCEL_PROJECT_ID;
    let name: string | undefined;
    try {
      name = project ? coreName(project, store.options.namespace, process.env).name : undefined;
    } catch {
      // No namespace for this deployment: its open reports that, not createJazz.
    }
    // Without a name the core is unknown: its open reports that.
    return name ? `vercel:${name}` : undefined;
  }
  return undefined;
}

/**
 * What a store's settings are. The functions it holds (a credential hook)
 * are not settings: the open store calls the latest call's. A Sandbox SDK
 * is: another one is another setting.
 */
function storeSettings(store: JazzStore): string {
  return JSON.stringify(store, (name, value: unknown) => {
    if (name === "sdk" && value !== undefined) return `sdk#${identity(value as object)}`;
    return typeof value === "function" ? "function" : value;
  });
}

const identities = new WeakMap<object, number>();
let lastIdentity = 0;
function identity(value: object): number {
  let id = identities.get(value);
  if (id === undefined) identities.set(value, (id = ++lastIdentity));
  return id;
}

/**
 * The entry's store, its function settings (a credential hook) calling
 * through to the latest `createJazz` call's, so a reload applies them.
 */
function liveStore(entry: Entry): JazzStore {
  const through = <T extends object>(value: T, current: () => T | undefined): T => {
    const out = { ...value } as Record<string, unknown>;
    for (const [name, field] of Object.entries(value)) {
      if (typeof field !== "function") continue;
      out[name] = (...args: unknown[]) => {
        const latest = (current() as Record<string, unknown> | undefined)?.[name];
        return ((typeof latest === "function" ? latest : field) as (...a: unknown[]) => unknown)(
          ...args,
        );
      };
    }
    return out as T;
  };
  const store = entry.store;
  if (store.kind === "vercel") {
    return {
      ...store,
      options: through(store.options, () =>
        entry.store.kind === "vercel" ? entry.store.options : undefined,
      ),
    };
  }
  return through(store, () => entry.store);
}

/**
 * A later `createJazz` for an entry's store. Before the store opens it takes
 * the new settings; once open, settings that would need another core are
 * refused, so a change never silently goes unapplied.
 */
function adoptStore(entry: Entry, store: JazzStore): void {
  if (!entry.opening && !entry.opened) {
    entry.store = store;
    // A later call (a hot reload after a fix) tries the open again at once.
    entry.failure = undefined;
    return;
  }
  if (storeSettings(store) !== storeSettings(entry.store)) {
    throw new Error(
      `createJazz(): ${entry.key} is already open in this process with other store settings; restart the process to change them`,
    );
  }
  // The same settings: its function settings are the latest call's now.
  entry.store = store;
}

function newEntry(
  options: CreateJazzOptions,
  store: JazzStore,
  key: string | undefined,
  after?: Promise<void>,
): Entry {
  const entry = { key, store, options, after } as Entry;
  entry.jazz = facade(entry);
  return entry;
}

/**
 * The entry's open Jazz, with the latest call's options applied. Once it is
 * closing, only `draining` (the writes made before the close) still gets it.
 */
async function settled(entry: Entry, draining = false): Promise<OpenedJazz> {
  for (;;) {
    if (entry.closing && !draining) throw new Error("createJazz: this Jazz was closed");
    const opened = await (entry.opening ?? openEntry(entry));
    if (entry.closing && !draining) throw new Error("createJazz: this Jazz was closed");
    if (entry.applied === entry.options) return opened;
    await (entry.reloading ??= reloadEntry(entry, opened));
  }
}

/**
 * Open the entry's store. A failed open is not tried again at once: until
 * its backoff has passed, every use fails with the same error, so a store
 * that is down is not asked again on every request.
 */
function openEntry(entry: Entry): Promise<OpenedJazz> {
  const failed = entry.failure;
  if (failed && Date.now() < failed.retryAt) return Promise.reject(failed.error);
  const options = entry.options;
  const opening: Promise<OpenedJazz> = (async () => {
    await entry.after;
    return openJazz(options, liveStore(entry));
  })().then(
    (opened) => {
      entry.failure = undefined;
      if (entry.attached) opened.markAttached();
      entry.opened = opened;
      entry.applied = options;
      drainOnSignal(entry);
      return opened;
    },
    (error: unknown) => {
      const delayMs = failed
        ? Math.min(failed.delayMs * 2, MAX_OPEN_RETRY_MS)
        : FIRST_OPEN_RETRY_MS;
      entry.failure = { error, retryAt: Date.now() + delayMs, delayMs };
      if (entry.opening === opening) entry.opening = undefined;
      throw error;
    },
  );
  entry.opening = opening;
  return opening;
}

/** The signals a host stops a server with (a deploy, a rolling restart, Ctrl-C). */
const SHUTDOWN_SIGNALS = ["SIGTERM", "SIGINT"] as const;
/** Every open Jazz in this process, closed when the process is asked to stop. */
const drained = new Set<Entry>();
const onShutdownSignal = (signal: NodeJS.Signals) => void shutDownOnSignal(signal);

/**
 * Close every open Jazz when the process is asked to stop. A host's own
 * shutdown (`next start`, an Effect runtime, `server.close()`) waits for the
 * connections it serves, and Jazz's sync sockets and streams last until Jazz
 * ends them: without this, the process lingers and keeps its store locked
 * for as long as a browser stays connected. The clients reconnect to
 * whichever instance serves next. With no other handler for the signal the
 * process then stops as it would have; otherwise that handler decides.
 */
function drainOnSignal(entry: Entry): void {
  if (typeof process === "undefined" || typeof process.on !== "function") return;
  if (drained.size === 0) {
    for (const signal of SHUTDOWN_SIGNALS) process.on(signal, onShutdownSignal);
  }
  drained.add(entry);
}

function undrain(entry: Entry): void {
  if (!drained.delete(entry) || drained.size > 0) return;
  for (const signal of SHUTDOWN_SIGNALS) process.off(signal, onShutdownSignal);
}

async function shutDownOnSignal(signal: NodeJS.Signals): Promise<void> {
  for (const each of SHUTDOWN_SIGNALS) process.off(each, onShutdownSignal);
  const open = [...drained];
  drained.clear();
  await Promise.allSettled(open.map((entry) => entry.jazz.close()));
  // Nobody else asked to handle it: stop the way the signal would have.
  if (process.listenerCount(signal) === 0) process.kill(process.pid, signal);
}

/**
 * Close the entry: apply the writes made before the close, then close its
 * store. A store still opening is waited for at most
 * `CLOSE_WAITS_FOR_OPEN_MS`; past that the writes still waiting fail and
 * the store closes once it has opened. Until it has, a new `createJazz` for
 * the store waits for it rather than finding the store held.
 */
async function closeEntry(entry: Entry, early: EarlyDb): Promise<void> {
  let release!: () => void;
  entry.released = new Promise<void>((resolve) => (release = resolve));
  const stopped = (async () => {
    await early.drain();
    const opened = await entry.opening?.catch(() => undefined);
    await entry.reloading?.catch(() => undefined);
    await opened?.close();
  })();
  void stopped
    .catch(() => undefined)
    .finally(() => {
      if (entry.key !== undefined && registry().get(entry.key) === entry) {
        registry().delete(entry.key);
      }
      undrain(entry);
      release();
    });
  let timer: ReturnType<typeof setTimeout> | undefined;
  const gaveUp = new Promise<true>((resolve) => {
    timer = setTimeout(() => resolve(true), CLOSE_WAITS_FOR_OPEN_MS);
  });
  const late = await Promise.race([stopped.then(() => false), gaveUp]);
  clearTimeout(timer);
  if (!late) return;
  early.abandon(new Error("createJazz: closed before its store opened"));
  console.warn(
    `jazz: close() gave up after ${CLOSE_WAITS_FOR_OPEN_MS / 1000}s waiting for ${entry.key ?? "its store"} to open; it closes once it has`,
  );
}

async function reloadEntry(entry: Entry, opened: OpenedJazz): Promise<void> {
  const options = entry.options;
  try {
    await opened.reload(options);
    entry.applied = options;
  } finally {
    entry.reloading = undefined;
  }
}

/** The entry's open Jazz when nothing is left to apply, without waiting. */
function settledNow(entry: Entry): OpenedJazz | undefined {
  return !entry.closing && entry.applied === entry.options ? entry.opened : undefined;
}

/**
 * A socket handed over before the store opened: it keeps what arrives until
 * the session takes it over, so no message is lost while it waits. Past
 * `MAX_HELD_SOCKET_BYTES` held, it is closed (1013, try again later).
 */
function heldSocket(ws: WsLikeSocket): { socket: WsLikeSocket; refuse(reason: string): void } {
  type Event = ["message", unknown, boolean | undefined] | ["close"] | ["error", unknown];
  const held: Event[] = [];
  let heldBytes = 0;
  let listeners: {
    message?: (data: unknown, isBinary?: boolean) => void;
    close?: () => void;
    error?: (error: unknown) => void;
  } | null = null;
  const deliver = (event: Event) => {
    if (!listeners) {
      if (event[0] === "message") {
        heldBytes += byteLength(event[1]);
        if (heldBytes > MAX_HELD_SOCKET_BYTES) {
          held.length = 0;
          ws.close(1013, "store still opening");
          return;
        }
      }
      return void held.push(event);
    }
    if (event[0] === "message") listeners.message?.(event[1], event[2]);
    else if (event[0] === "close") listeners.close?.();
    else listeners.error?.(event[1]);
  };
  ws.on("message", (data, isBinary) => deliver(["message", data, isBinary]));
  ws.on("close", () => deliver(["close"]));
  ws.on("error", (error) => deliver(["error", error]));
  const socket: WsLikeSocket = {
    send: (data) => ws.send(data),
    close: (code, reason) => ws.close(code, reason),
    pause: () => ws.pause?.(),
    resume: () => ws.resume?.(),
    on(event: "message" | "close" | "error", listener: (...args: never[]) => void) {
      const first = listeners === null;
      listeners ??= {};
      (listeners as Record<string, unknown>)[event] = listener;
      // The session adds its listeners in one go: replay once it has.
      if (first) {
        queueMicrotask(() => {
          for (const event of held.splice(0)) deliver(event);
        });
      }
      return socket;
    },
  } as WsLikeSocket;
  return { socket, refuse: (reason) => ws.close(1011, reason) };
}

function byteLength(data: unknown): number {
  if (typeof data === "string") return data.length * 3;
  if (Array.isArray(data)) return data.reduce((sum: number, part) => sum + byteLength(part), 0);
  const sized = data as { byteLength?: unknown } | null;
  return typeof sized?.byteLength === "number" ? sized.byteLength : 0;
}

/**
 * A remote core that could not be reached, named, instead of the bare
 * `fetch failed` the request saw. The next use of this Jazz tries again.
 */
function unreachableCore(url: string, error: unknown): unknown {
  const cause = (error as { cause?: { code?: unknown; message?: unknown } } | null)?.cause;
  if (!(error instanceof TypeError) || !cause) return error;
  const why = typeof cause.code === "string" ? cause.code : String(cause.message ?? error.message);
  return new Error(
    `createJazz: could not reach the Jazz core at ${url} (${why}); this Jazz tries again on its next use`,
    { cause: error },
  );
}

/** What `attach()` hands an upgrade to: the `ws` package's server, without one of its own. */
interface SocketUpgrader {
  handleUpgrade(
    req: IncomingMessage,
    socket: Duplex,
    head: Buffer,
    callback: (ws: WsLikeSocket) => void,
  ): void;
  close(): void;
}

async function socketUpgrader(): Promise<SocketUpgrader> {
  const { WebSocketServer } = await importWs("attach()");
  return new WebSocketServer({
    noServer: true,
    maxPayload: MAX_STREAM_MESSAGE_BYTES,
  }) as SocketUpgrader;
}

/** A sync socket's path below `basePath`. */
const SOCKET_PATH = /^\/apps\/[^/]+\/ws$/;

/** Whether an upgrade's URL is a sync socket of this Jazz (`<basePath>/apps/<app>/ws`). */
function isSocketUpgrade(url: string | undefined, basePath: string): boolean {
  const pathname = requestPathname(url);
  return (
    pathname !== null &&
    pathname.startsWith(`${basePath}/`) &&
    SOCKET_PATH.test(pathname.slice(basePath.length))
  );
}

/** A Node request's path, or null for one no URL can be made of: not Jazz's. */
function requestPathname(url: string | undefined): string | null {
  try {
    return new URL(url ?? "/", "http://localhost").pathname;
  } catch {
    return null;
  }
}

/**
 * Whether `server` is an HTTP/2 server that can't serve HTTP/1: one without
 * upgrades (h2c, or TLS without `allowHTTP1`). Node keeps the options under
 * a symbol; a server that hides them is taken as able.
 */
function http2Only(server: object): boolean {
  const name = server.constructor?.name;
  if (name === "Http2Server") return true;
  if (name !== "Http2SecureServer") return false;
  const key = Object.getOwnPropertySymbols(server).find(
    (symbol) => symbol.description === "options",
  );
  const options = key
    ? (server as Record<symbol, { allowHTTP1?: boolean } | undefined>)[key]
    : undefined;
  return options !== undefined && options.allowHTTP1 !== true;
}

/**
 * What a 503 tells the client to wait: until the store is tried again. The
 * reason stays in the backend's logs; it can name internal hosts.
 */
function retryAfterSeconds(entry: Entry): number {
  const at = entry.failure?.retryAt;
  return at === undefined ? 1 : Math.max(1, Math.ceil((at - Date.now()) / 1000));
}

const UNAVAILABLE_BODY = "Jazz is unavailable; try again shortly";

/**
 * The 503 a Jazz route answers while its store can't open, or after it
 * closed. After a close it also closes the connection: a host shutting down
 * (`next start` on SIGTERM) waits for its keep-alive connections, and a
 * client re-opening its sync stream over one would keep it, and the
 * process, alive. (A Fetch response can't tell an HTTP/2 host, which drops
 * the header with a warning; nodeHandler leaves it off there.)
 */
function storeUnavailable(retryAfter: number, closed: boolean, error?: unknown): Response {
  const why = devStoreError(closed ? undefined : error);
  return new Response(why ? `${UNAVAILABLE_BODY}: ${why}` : UNAVAILABLE_BODY, {
    status: 503,
    headers: {
      "content-type": "text/plain",
      "retry-after": String(retryAfter),
      ...(why ? { [STORE_ERROR_HEADER]: "1" } : {}),
      ...(closed ? { connection: "close" } : {}),
    },
  });
}

/**
 * Header on a 503 whose body says why the store did not open. Only in
 * development (NODE_ENV "development"): there the reason (a deploy the store
 * refused, say) otherwise shows only in the server log, while the browser
 * sees a generic refusal and retries (#5053). The client's socket probe
 * reads it and logs it in the browser console.
 */
const STORE_ERROR_HEADER = "x-jazz-store-error";

/** Why the store did not open, for a 503's body in development; else undefined. */
function devStoreError(error: unknown): string | undefined {
  if (error === undefined || typeof process === "undefined") return undefined;
  if (process.env.NODE_ENV !== "development") return undefined;
  const message = error instanceof Error ? error.message : String(error);
  return `the store did not open: ${message}`;
}

const storeUnavailableUpgrade = (retryAfter: number) =>
  `HTTP/1.1 503 Service Unavailable\r\nRetry-After: ${retryAfter}\r\nConnection: close\r\n\r\n`;

const BAD_UPGRADE = "HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n";

/** The `Jazz` every `createJazz` for one store returns. */
function facade(entry: Entry): Jazz {
  const use = () => settled(entry);
  const basePath = () => jazzSettings(entry.options).basePath;
  // After close() its routes answer 503 as the host shuts down: no news.
  const logUnavailable = (error: unknown) => {
    if (!entry.closing) console.error("jazz: the store did not open", error);
  };
  /** The open Jazz, or the 503 a Jazz route answers while its store can't open. */
  const useOr503 = async (): Promise<OpenedJazz | Response> => {
    try {
      return await use();
    } catch (error) {
      logUnavailable(error);
      return storeUnavailable(retryAfterSeconds(entry), entry.closing !== undefined, error);
    }
  };
  const handle = async (request: Request) => {
    const opened = await useOr503();
    return opened instanceof Response ? opened : opened.handle(request);
  };
  const nextHandler = async (request: Request) => {
    const opened = await useOr503();
    return opened instanceof Response ? opened : opened.next().GET(request);
  };
  // The writes made before a close still apply as it drains them.
  const early = earlyDb(
    async () => (await settled(entry, true)).db,
    () => settledNow(entry)?.db,
  );
  const db = early.db;
  let heldSockets = 0;
  /** The servers `attach()` took the upgrades of: a second call changes nothing. */
  const attachedTo = new WeakSet<object>();
  const jazz = {
    get basePath() {
      return basePath();
    },
    handle,
    next: () => ({ GET: nextHandler, POST: nextHandler, DELETE: nextHandler }),
    async attach(server) {
      // An HTTP/2 server without HTTP/1 never sees a WebSocket upgrade.
      if (http2Only(server)) {
        throw new Error(
          "attach(): an HTTP/2 server has no WebSocket upgrades; pass an HTTP/1 server (or an HTTPS one with allowHTTP1), or serve Jazz with handle() alone, over its HTTP stream",
        );
      }
      if (attachedTo.has(server)) return;
      attachedTo.add(server);
      const wss = await socketUpgrader();
      // Upgrades work from now on, opened or not: the store opens on the
      // first socket (or request), and one that can't open is refused with
      // a 503 the client retries, instead of failing the host's startup.
      entry.attached = true;
      entry.opened?.markAttached();
      const take = (opened: OpenedJazz, req: IncomingMessage, socket: Duplex, head: Buffer) => {
        try {
          opened.upgrade(wss, req, socket, head);
        } catch (error) {
          console.error("jazz: a socket upgrade failed", error);
          socket.destroy();
        }
      };
      const upgradeJazz = (req: IncomingMessage, socket: Duplex, head: Buffer) => {
        const now = settledNow(entry);
        if (now) return take(now, req, socket, head);
        use().then(
          (opened) => take(opened, req, socket, head),
          (error: unknown) => {
            logUnavailable(error);
            socket.end(storeUnavailableUpgrade(retryAfterSeconds(entry)));
          },
        );
      };
      const events = server as unknown as NodeJS.EventEmitter;
      // Jazz's own sync sockets go to Jazz alone: another upgrade listener
      // on the server (a custom Next.js server adds one on its first
      // request) would take the same socket too, and close it. The listener
      // is there because Node only emits upgrades to a server that has one.
      events.on("upgrade", () => undefined);
      const emit = events.emit;
      events.emit = function (
        this: NodeJS.EventEmitter,
        event: string | symbol,
        ...args: unknown[]
      ) {
        if (event === "upgrade" && isSocketUpgrade((args[0] as IncomingMessage).url, basePath())) {
          upgradeJazz(...(args as [IncomingMessage, Duplex, Buffer]));
          return true;
        }
        return emit.call(this, event, ...args);
      } as typeof events.emit;
      events.on("close", () => wss.close());
    },
    nodeHandler(req, res, next) {
      const now = settledNow(entry);
      if (now) return now.nodeHandler(req, res, next);
      const prefix = basePath();
      const pathname = requestPathname(req.url);
      // Requests Jazz doesn't serve pass on without opening the store.
      if (pathname === null || (pathname !== prefix && !pathname.startsWith(`${prefix}/`))) {
        if (next) return next();
        res.statusCode = 404;
        res.end();
        return;
      }
      use().then(
        (opened) => opened.nodeHandler(req, res, next),
        (error: unknown) => {
          logUnavailable(error);
          res.statusCode = 503;
          res.setHeader("retry-after", String(retryAfterSeconds(entry)));
          // HTTP/2 has no Connection header (Node warns and drops it).
          if (entry.closing && req.httpVersionMajor < 2) res.setHeader("connection", "close");
          res.setHeader("content-type", "text/plain");
          const why = devStoreError(entry.closing ? undefined : error);
          if (why) res.setHeader(STORE_ERROR_HEADER, "1");
          res.end(why ? `${UNAVAILABLE_BODY}: ${why}` : UNAVAILABLE_BODY);
        },
      );
    },
    acceptSocket(request, ws) {
      const now = settledNow(entry);
      if (now) return now.acceptSocket(request, ws);
      if (heldSockets >= MAX_HELD_SOCKETS) return ws.close(1013, "store still opening");
      heldSockets++;
      const { socket, refuse } = heldSocket(ws);
      use()
        .then(
          (opened) => opened.acceptSocket(request, socket),
          (error: unknown) => {
            logUnavailable(error);
            refuse("store unavailable");
          },
        )
        .finally(() => heldSockets--);
    },
    db,
    forReqUser: async (request) => (await use()).forReqUser(request),
    withAttribution: async (request, options) => (await use()).withAttribution(request, options),
    accountFor: async (request, options) => (await use()).accountFor(request, options),
    createAccountFor: async (userId) => (await use()).createAccountFor(userId),
    revokeUser: async (userId) => (await use()).revokeUser(userId),
    linkIdentity: async (link) => (await use()).linkIdentity(link),
    async ready() {
      await use();
      return jazz;
    },
    close() {
      return (entry.closing ??= closeEntry(entry, early));
    },
  } as Omit<Jazz, "appId"> as Jazz;
  // Not enumerable, so printing or comparing a Jazz before it opens reads it not.
  Object.defineProperty(jazz, "appId", {
    get() {
      const opened = entry.opened;
      if (!opened) {
        throw new Error(
          "jazz.appId is known once the store has opened: `await jazz.ready()` first",
        );
      }
      return opened.appId;
    },
  });
  return jazz;
}

/** An account request the core answered with a 4xx: a refusal, not an outage. */
function isRefusal(error: unknown): boolean {
  const status = (error as { status?: unknown } | null)?.status;
  // Timeouts and throttling are 4xx too, but pass.
  if (status === 408 || status === 425 || status === 429) return false;
  return typeof status === "number" && status >= 400 && status < 500;
}

function refusalCode(error: unknown): string {
  const message = error instanceof Error ? error.message : "";
  const code = /: ([a-z_]{1,80})$/.exec(message)?.[1];
  return code ?? "refused";
}

/** How long before a sync session must end its client is asked to renew it, at most. */
const RENEWAL_LEAD_MS = 60_000;
/** The least time before a session must end that a renewal is still asked for. */
const MIN_RENEWAL_NOTICE_MS = 2_000;

/**
 * The ticket in `batch` when it is a client's lone renew frame (see
 * `session-renewal-wire.ts`), else null. Looks at a few bytes before
 * decoding anything, so sync traffic passes untouched.
 */
function renewalTicketIn(batch: Uint8Array): string | null {
  if (batch.byteLength > 4096 || batch[0] !== 1) return null;
  let offset = 1;
  while (offset < batch.byteLength && (batch[offset]! & 0x80) !== 0) offset += 1;
  if (batch[offset + 1] !== WIRE_FRAME_RENEW) return null;
  try {
    const frames = decodeWebSocketFrameBatch(batch);
    return frames.length === 1 ? decodeRenewFrame(frames[0]!) : null;
  } catch {
    return null;
  }
}

/** JSON with object keys sorted, so equal claims always digest alike. */
function stableJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(stableJson).join(",")}]`;
  if (value && typeof value === "object") {
    const entries = Object.entries(value as Record<string, unknown>)
      .filter(([, item]) => item !== undefined)
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    return `{${entries.map(([key, item]) => `${JSON.stringify(key)}:${stableJson(item)}`).join(",")}}`;
  }
  return JSON.stringify(value) ?? "null";
}

/** A fetch `Request`, also from another realm or framework (Next's `NextRequest`). */
function isRequestLike(value: unknown): value is Request {
  return (
    !!value &&
    typeof value === "object" &&
    typeof (value as Request).url === "string" &&
    typeof (value as Request).headers?.get === "function"
  );
}

/** A fetch `Response`, also from another realm or framework (Next's `NextResponse`). */
function isResponseLike(value: unknown): value is Response {
  return (
    !!value &&
    typeof value === "object" &&
    typeof (value as Response).status === "number" &&
    typeof (value as Response).headers?.get === "function"
  );
}

/** A WireFrame::Error batch with code AuthFailed and retry Never. */
/**
 * The error a session sends its client when the expiry its app's auth gave
 * it is near: `auth_failed` with `after_resume` retry, which a client takes
 * as "connect again now" (`isReauthenticateWireError`). A client that
 * doesn't know it takes it as a refused credential and asks its backend.
 */
function reauthenticateBatch(clientFeatures: number | undefined): Buffer {
  return Buffer.from(
    encodeAuthFailedBatch(
      "after_resume",
      `${REAUTHENTICATE_WIRE_MESSAGE_PREFIX} the session reached the expiry authenticate gave it`,
      "reauthenticate",
      clientFeatures,
    ),
  );
}

/** How long a refusal before the client's Hello waits for it (see `awaitHello`). */
const HELLO_WAIT_MS = 1_000;

/**
 * What `admitPrelude` answers for a credential the client sent that doesn't
 * verify on this backend: the client reports it as `invalid`, not `missing`.
 */
const UNVERIFIED_CREDENTIAL = "unverified-credential";

/** The longest device-key proof the founding route's lookup reads. */
const MAX_FOUNDING_PROOF_BYTES = 4096;

/** The founding route's answer, readable by a page on any origin (it sends no cookie). */
function withFoundingCors(response: Response): Response {
  const headers = new Headers(response.headers);
  headers.set("Access-Control-Allow-Origin", "*");
  return new Response(response.body, { status: response.status, headers });
}

/**
 * Prelude slots that carry a credential. When the client sends a distinct
 * `auth` object, `admitPrelude` reads these from `auth` alone and drops any
 * top-level copy, so a credential it checks is exactly the one forwarded to
 * the core (`local_first_audience` and `local_first_founding` are the
 * backend's own word on a guest's endpoint and founding, never the client's).
 */
const PRELUDE_CREDENTIAL_FIELDS = [
  "jwt_token",
  "backend_secret",
  "admin_secret",
  "backend_session",
  "local_first_audience",
  "local_first_founding",
] as const;

/**
 * What a Jazz route answers (500) when the app's `authenticate` threw. The
 * error goes to the backend's log; the response carries only this code.
 */
const AUTHENTICATE_FAILED = "authenticate_failed";

/**
 * What a Jazz route answers (503, with Retry-After) when the app's
 * `authenticate` could not check a credential because its identity
 * provider is unreachable (`fromJWT`'s JWKS).
 */
const AUTHENTICATION_UNAVAILABLE = "authentication_unavailable";

/** What the backend logs, before the error, when the app's `authenticate` threw. */
const AUTHENTICATE_THREW_MESSAGE =
  "createJazz: your authenticate threw, so Jazz answered this request with a 500. Fix the error below (a missing secret or environment variable is a common cause); authenticate should return null for a request with no signed-in user.";

/** Errors the app's `authenticate` threw (or rejected with), as they reach a route. */
const thrownByAuthenticate = new WeakSet<object>();

function isThrownByAuthenticate(error: unknown): boolean {
  return isObject(error) && thrownByAuthenticate.has(error);
}

function isObject(value: unknown): value is object {
  return (typeof value === "object" && value !== null) || typeof value === "function";
}

/**
 * A refused credential (`auth_failed`, retry `never`), naming `reason` to a
 * client whose Hello offered `FEATURE_TYPED_ERROR_REASON`. The message keeps
 * its reason word first, for clients that read it from there.
 */
function authFailedBatch(
  message: string,
  reason: WireErrorReasonName,
  clientFeatures: number | undefined,
): Buffer {
  return Buffer.from(encodeAuthFailedBatch("never", message, reason, clientFeatures));
}

/** A development endpoint on this machine, where header-derived audiences are fine. */
function isLocalEndpoint(endpoint: string): boolean {
  try {
    const host = new URL(endpoint).hostname;
    return (
      host === "localhost" ||
      host.endsWith(".localhost") ||
      host === "127.0.0.1" ||
      host === "[::1]"
    );
  } catch {
    return false;
  }
}

/** Thin sessions with transactions a backend serves at once, each with a client of its own. */
const MAX_THIN_TRANSACTION_CLIENTS = 256;

/** How a thin session's own client links to the core: as its socket was admitted. */
interface ThinLink {
  /** The prelude the backend admitted the socket with. */
  prelude: Uint8Array;
  access: BackendAccess;
  /** A trusted backend client's socket, which names no session. */
  trusted: boolean;
  headers: string[][];
}

/** `socket`, sending `prelude` in place of the first message a client sends. */
function withPrelude(socket: CoreSocket, prelude: Uint8Array): CoreSocket {
  let first = true;
  const replace = (data: Uint8Array) => {
    if (!first) return data;
    first = false;
    return prelude;
  };
  return {
    send: (data) => socket.send(replace(data)),
    async sendWithRoom(data) {
      const sent = replace(data);
      return socket.sendWithRoom ? socket.sendWithRoom(sent) : socket.send(sent);
    },
    close: () => socket.close(),
    ...(socket.opened ? { opened: socket.opened } : {}),
  };
}

/**
 * Application context for Jazz client connections.
 */

import type { StorageDriver, WasmSchema } from "../drivers/types.js";

/**
 * Runtime source overrides for Jazz WASM and worker startup.
 *
 * These are primarily used by browser and edge-style runtimes.
 */
export interface RuntimeSourcesConfig {
  /**
   * Base URL for Jazz runtime files.
   *
   * When set, Jazz derives `jazz_wasm_bg.wasm` and the browser broker worker.
   */
  baseUrl?: string;

  /** Explicit URL for the WASM binary. Overrides `baseUrl`. */
  wasmUrl?: string;

  /**
   * Explicit URL for the browser broker SharedWorker entry script, started as
   * a module script. Overrides `baseUrl`. Leave it unset on Expo web, where
   * the worker is the classic-script chunk Metro builds through `withJazz`.
   */
  brokerWorkerUrl?: string;

  /**
   * Immutable version for browser runtime URL overrides.
   *
   * When browser worker assets are configured with `baseUrl`, `wasmUrl`, or
   * `brokerWorkerUrl`, this value is added to their URLs and must change with
   * the deployed WASM/worker build. This prevents a long-lived SharedWorker
   * from silently reusing bytes from an older deployment at the same URL.
   */
  wasmVersion?: string;

  /** Explicit in-memory WASM source bytes. Overrides URL-based resolution. */
  wasmSource?: BufferSource;

  /** Explicit compiled WASM module. Highest-precedence bootstrap input. */
  wasmModule?: WebAssembly.Module;

  /** @internal Stable identity for an in-memory WASM input sent to a worker. */
  workerWasmAssetIdentity?: string;

  /**
   * @internal The WASM build a page's broker worker loads: `"plain"` (no
   * end-to-end encryption) for an app that declares none, unset for the full
   * build. Part of the worker realm's name, so a realm hosts one build.
   */
  wasmVariant?: "plain";

  /** @internal Pre-attached worker peer used by the same-origin inspector. */
  browserWorkerPort?: MessagePort;

  /**
   * @internal Exact auth-scoped browser root published by a same-origin
   * inspector host. This is display/selection metadata only; worker admission
   * still derives and verifies its own namespace from the attached session.
   */
  inspectorHostPhysicalDbName?: string;
  /** @internal Worker-verified diagnostic attachment scope; never public account admission. */
  inspectorBinding?: import("./native-runtime/browser-worker-protocol.js").InspectorAttachmentBinding;

  /**
   * @internal Verified identity forwarded by the same-origin inspector host.
   *
   * This is only admitted together with `browserWorkerPort`; the native runtime
   * still verifies reserved-issuer JWT proofs before opening the local peer.
   */
  browserWorkerSession?: Session;
}

/**
 * Mirrors the Rust `AuthMode` enum in `crates/jazz-tools/src/public_schema.rs`.
 */
export type AuthMode = "external" | "device-account" | "anonymous";

/**
 * Session context for policy evaluation.
 */
export interface Session {
  /** Account admitted by the registry; never inferred from provider claims. */
  account_id?: string;
  /** Validated JWT issuer (`iss`). */
  issuer: string;
  /** User identifier */
  user_id: string;
  /** User-defined claims (roles, teams, etc.) */
  claims: Record<string, unknown>;
  /** Auth mode — derived from the JWT's `iss` claim. */
  authMode: AuthMode;
}

/**
 * A session that Jazz has admitted for use by a client binding.
 *
 * `user` is the account, shared by every identity linked to it, as policies
 * see `session.user`. `identity` is the exact login (JWT issuer and subject)
 * used to act. Provider claims never supply account IDs. Intern handles are
 * process-local Rust details and are never exposed here.
 */
export interface PublicSession {
  /** The account; anonymous/internal readers may have none, row authors always do. */
  readonly user: string | null;
  /** The exact login, as `session.identity` in policies. */
  readonly identity: import("../magic-columns.js").RowAuthor["identity"];
  readonly claims: Readonly<Record<string, unknown>>;
  readonly authMode: AuthMode;
}

/**
 * Configuration for connecting to Jazz.
 */
export interface AppContext {
  /** @internal Registry-admitted account supplied by an account handle. */
  accountId?: string;
  /** @internal The app id a device account was founded under (see `DbConfig.localFirstFounding`). */
  localFirstFounding?: string;
  /** Application identifier (used for isolation) */
  appId: string;

  /** Schema definition */
  schema: WasmSchema;

  /** Optional server URL for sync */
  serverUrl?: string;

  /** Storage driver mode (defaults to persistent). */
  driver?: StorageDriver;

  /** Environment (e.g., "dev", "prod") */
  env?: string;

  // Authentication fields

  /**
   * JWT token for frontend authentication.
   * Sent as `Authorization: Bearer <token>`.
   */
  jwtToken?: string;

  /**
   * Mirrored session used for local permission evaluation when auth rides on
   * an HttpOnly cookie instead of a JS-readable bearer token.
   */
  cookieSession?: Session;

  /**
   * Backend secret for session impersonation.
   * Enables backend session-scoped operations as any user.
   */
  backendSecret?: string;

  /**
   * Admin secret for privileged sync and `/admin/*` catalogue endpoints.
   * On `/ws`, a valid admin secret authenticates this client as the backend.
   */
  adminSecret?: string;

  /**
   * Slow-query log: queries whose runs take at least this many milliseconds
   * are reported with `console.warn`, one line per query shape with its plan
   * and the index that would likely make it fast (default 50; 0 turns the
   * log off).
   */
  slowQueryThresholdMs?: number;

  /**
   * How many changed rows a subscription's undelivered deltas may hold before
   * they are coalesced into one update of its current result, marked
   * `reason: "backlog"` (default 10000; at least 1, it cannot be turned off).
   */
  subscriptionBacklogRows?: number;

  /**
   * @internal How long a local-first read's first load waits for the server
   * when the read doesn't say (`firstLoadRemoteWaitMs`), on the `Db`s a
   * backend opens for its users. Unset: it doesn't wait.
   */
  localFirstWaitsMs?: number;
}

import { clientScope } from "./client-scope.js";
import {
  browserRuntimeModuleUrl,
  bundledBrowserWorkerUrl,
  bundledWasmUrl,
} from "./browser-worker-assets.js";
import type { RuntimeSourcesConfig } from "./context.js";
import type { DbConfig } from "./db.js";
import { resolveClientInternalSessionSync } from "./client-session.js";
import { getTrustedReservedSession } from "./db-internal-session.js";
import { canonicalAuthorSubject } from "./author-id.js";
import {
  resolveConfiguredUrl,
  resolveRuntimeConfigBrokerWorkerUrl,
  resolveRuntimeConfigWasmUrl,
  versionRuntimeAssetUrl,
} from "./runtime-config.js";

import { normalizeOtlpEndpoint } from "./sync-telemetry.js";

const SHARED_RUNTIME_PROTOCOL_VERSION = "jazz-shared-runtime-v3";
// Coupled to IndexedDbPageStore's durable epoch. Keeping it in the database
// scope prevents an old worker from opening incompatible root metadata.
const BROWSER_STORAGE_FORMAT_VERSION = "idbtree-v1";
const inMemoryWasmAssetIds = new WeakMap<object, string>();

/** Resolve the exact script URL that identifies the origin-wide SharedWorker. */
export function resolveBrowserWorkerUrl(runtimeSources?: RuntimeSourcesConfig): string {
  if (runtimeSources?.brokerWorkerUrl || runtimeSources?.baseUrl) {
    return resolveRuntimeConfigBrokerWorkerUrl(
      browserRuntimeModuleUrl(),
      typeof location !== "undefined" ? location.href : undefined,
      runtimeSources,
    );
  }
  const prebundledUrl = vitePrebundledBrokerWorkerUrl(browserRuntimeModuleUrl());
  if (prebundledUrl) {
    // Appended as text: re-serializing the query would turn Vite's exact
    // `worker_file&type=module` marker into `worker_file=&type=module`.
    return runtimeSources?.wasmVersion
      ? `${prebundledUrl}&jazz-runtime-version=${encodeURIComponent(runtimeSources.wasmVersion)}`
      : prebundledUrl;
  }
  // The published worker's URL, versioned: part of the realm's identity.
  const bundledUrl = bundledBrowserWorkerUrl();
  return versionRuntimeAssetUrl(
    resolveConfiguredUrl(bundledUrl, typeof location !== "undefined" ? location.href : undefined),
    runtimeSources,
  );
}

/**
 * The path of a module the Vite dev server pre-bundled: `<base>node_modules/.vite/deps/<chunk>.js`.
 * The cache directory may nest the deps (`.vite/vitest/<hash>/deps`) or suffix
 * them per environment (`deps_ssr`); anything else is not Vite's pre-bundle.
 */
const VITE_PREBUNDLED_MODULE_PATH =
  /^(.*?\/)node_modules\/\.vite\/(?:.*\/)?deps(?:_[^/]*)?\/[^/]+$/;

/** Vite's marker for a module worker entry, exactly as Vite writes it. */
const VITE_WORKER_ENTRY_QUERY = "worker_file&type=module";

/** The package export the Vite dev server resolves to the broker worker entry. */
export const BROKER_WORKER_EXPORT = "jazz-tools/_worker/broker";

/**
 * Where the Vite dev server serves the broker worker when Jazz runs from its
 * dependency pre-bundle, or undefined anywhere else.
 *
 * Pre-bundling moves Jazz's code into one chunk under `.vite/deps`, so the
 * worker literal `new URL("../../worker/jazz-broker-worker.js", import.meta.url)`
 * no longer sits next to the worker file. Vite 6 and 7 resolve it against the
 * chunk, to a path that doesn't exist (the dev server answers it with
 * index.html); only Vite 8 rewrites it. The dev server itself can resolve the
 * package, wherever the package manager put it: `<base>@id/<bare id>` asks it
 * to, through jazz-tools' own `exports`. This covers every Vite version, and
 * nothing outside the dev server's pre-bundle takes this path.
 *
 * The URL carries Vite's own worker-entry query, `worker_file&type=module`, as
 * every worker URL Vite generates does. Without it the dev server treats the
 * bare id as one more dependency and pre-bundles the worker into `.vite/deps`
 * too, which moves the worker's own `new URL("jazz_wasm_bg.wasm",
 * import.meta.url)` there: the worker starts, and then loads index.html as its
 * WASM. With it, the dev server serves the worker from the package's files.
 */
export function vitePrebundledBrokerWorkerUrl(moduleUrl: string): string | undefined {
  let url: URL;
  try {
    url = new URL(moduleUrl);
  } catch {
    return undefined;
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") return undefined;
  const match = VITE_PREBUNDLED_MODULE_PATH.exec(url.pathname);
  return match
    ? `${url.origin}${match[1]}@id/${BROKER_WORKER_EXPORT}?${VITE_WORKER_ENTRY_QUERY}`
    : undefined;
}

/**
 * Resolve page-owned asset configuration before it crosses into a SharedWorker.
 *
 * A relative `wasmUrl` or `baseUrl` belongs to the page which selected it, not
 * to the worker script.  Those can legitimately have different origins during
 * Vite development, a rolling deployment, or a test server restart.  Sending
 * the relative form lets a long-lived worker reinterpret it relative to its
 * own (possibly stale) script URL and fetch an HTML fallback as WASM.
 */
export function resolveBrowserWorkerRuntimeSources(
  runtimeSources?: RuntimeSourcesConfig,
): RuntimeSourcesConfig | undefined {
  if (!runtimeSources) return withBundledWasmUrl(runtimeSources);

  if (
    (runtimeSources.baseUrl ||
      (runtimeSources.wasmUrl && !isBundledWasmUrl(runtimeSources)) ||
      runtimeSources.brokerWorkerUrl) &&
    !runtimeSources.wasmVersion
  ) {
    throw new Error(
      "Configured browser runtime assets require runtimeSources.wasmVersion. Use an immutable build version that changes whenever the WASM or worker bytes change.",
    );
  }

  const workerWasmAssetIdentity = inMemoryWasmAssetIdentity(runtimeSources);
  if (workerWasmAssetIdentity) {
    return { ...runtimeSources, workerWasmAssetIdentity };
  }

  const wasmUrl = resolveRuntimeConfigWasmUrl(
    browserRuntimeModuleUrl(),
    typeof location !== "undefined" ? location.href : undefined,
    runtimeSources,
  );
  if (!wasmUrl) return withBundledWasmUrl(runtimeSources);
  return { ...runtimeSources, wasmUrl };
}

/**
 * Hand the worker the bundler's URL for the binary when the bundler has one
 * (Metro). The worker is a separate chunk that cannot name the asset itself.
 * The bundler owns this URL and changes it with the bytes, so it carries no
 * `wasmVersion`.
 */
function withBundledWasmUrl(
  runtimeSources: RuntimeSourcesConfig | undefined,
): RuntimeSourcesConfig | undefined {
  const wasmUrl = bundledWasmUrl(runtimeSources?.wasmVariant ?? "full");
  return wasmUrl ? { ...runtimeSources, wasmUrl } : runtimeSources;
}

function isBundledWasmUrl(runtimeSources: RuntimeSourcesConfig): boolean {
  return runtimeSources.wasmUrl === bundledWasmUrl(runtimeSources.wasmVariant ?? "full");
}

/**
 * Name SharedWorker realms by the code/asset pair they can safely host.
 *
 * A worker module owns one wasm-bindgen initialization for its entire process
 * lifetime.  Keeping this scope out of the database name allows an old Vite
 * origin or an earlier deployment to keep serving a new tab with its stale
 * asset URL. The complete canonical identity is intentionally kept instead
 * of a short hash: a collision must not let incompatible WASM bytes share a
 * process-global wasm-bindgen module.
 */
export function createBrowserWorkerAssetScope(runtimeSources?: RuntimeSourcesConfig): string {
  const resolvedSources = resolveBrowserWorkerRuntimeSources(runtimeSources);
  return JSON.stringify({
    protocolVersion: SHARED_RUNTIME_PROTOCOL_VERSION,
    workerUrl: resolveBrowserWorkerUrl(resolvedSources),
    wasmAsset: workerWasmAssetIdentity(resolvedSources),
    // The plain build (no end-to-end encryption) gets realms of its own: a
    // realm loads one build for life. Full-build realms keep their names.
    ...(resolvedSources?.wasmVariant === "plain" ? { wasmVariant: "plain" } : {}),
  });
}

function inMemoryWasmAssetIdentity(runtimeSources: RuntimeSourcesConfig): string | undefined {
  const [value, kind] = runtimeSources.wasmModule
    ? [runtimeSources.wasmModule, "module"]
    : runtimeSources.wasmSource
      ? [runtimeSources.wasmSource, "source"]
      : [];
  if (!value || !kind) return undefined;
  let identity = inMemoryWasmAssetIds.get(value);
  if (!identity) {
    identity = `${kind}:${crypto.randomUUID()}`;
    inMemoryWasmAssetIds.set(value, identity);
  }
  return identity;
}

function workerWasmAssetIdentity(runtimeSources?: RuntimeSourcesConfig): string {
  if (runtimeSources?.wasmModule) {
    return `module:${runtimeSources.workerWasmAssetIdentity ?? "unscoped"}`;
  }
  if (runtimeSources?.wasmSource) {
    return `source:${runtimeSources.workerWasmAssetIdentity ?? "unscoped"}`;
  }
  return `url:${runtimeSources?.wasmUrl ?? "worker-local"}`;
}

export function createBrowserWorkerFingerprint(
  config: DbConfig,
  dbName: string,
  schemaHash: string,
): string {
  const collectorUrl = config.telemetryCollectorUrl?.trim() || undefined;
  return JSON.stringify({
    protocolVersion: SHARED_RUNTIME_PROTOCOL_VERSION,
    storageFormatVersion: BROWSER_STORAGE_FORMAT_VERSION,
    appId: clientScope(config),
    dbName,
    env: config.env ?? "dev",
    schemaHash,
    authClass: resolveAuthClass(config),
    workerUrl: resolveBrowserWorkerUrl(config.runtimeSources),
    workerAssetScope: createBrowserWorkerAssetScope(config.runtimeSources),
    telemetryCollector: collectorUrl
      ? {
          traceUrl: normalizeOtlpEndpoint(collectorUrl, "traces"),
          logUrl: normalizeOtlpEndpoint(collectorUrl, "logs"),
        }
      : undefined,
    wasmLogLevel: config.logLevel ?? "warn",
  });
}

/**
 * Exact, non-secret authentication scope carried by browser worker and
 * durable-owner metadata.
 *
 * This deliberately names the authenticated principal rather than hashing it:
 * the identifier is already the canonical public encoding of
 * `session.identity` (`[issuer, subject]`), and a collision here could give two accounts the same
 * worker or physical store. Tokens, secrets, claims, expiry and other
 * credentials are never included. Anonymous callers intentionally share their
 * app/environment scope; a browser persistent worker never admits a backend,
 * but `system` keeps this representation total for defensive callers.
 */
type BrowserAuthScope =
  | { kind: "anonymous" }
  | { kind: "system" }
  | {
      kind: "principal";
      authMode: "external" | "local-first";
      user: string;
    };

function browserAuthScope(config: DbConfig): BrowserAuthScope {
  if (config.adminSecret) return { kind: "system" };

  const session = resolveClientInternalSessionSync({
    appId: clientScope(config),
    accountId: config.accountId,
    jwtToken: config.jwtToken,
    cookieSession: config.cookieSession,
    trustedReservedSession: getTrustedReservedSession(config),
  });
  if (!session || session.authMode === "anonymous") return { kind: "anonymous" };

  return {
    kind: "principal",
    authMode: storageAuthMode(session.authMode),
    // Reuse the public/session and row-authorship identity codec. JSON array
    // encoding preserves exact issuer + subject boundaries and spelling.
    user: canonicalAuthorSubject(session.issuer, session.user_id, session.account_id),
  };
}

/**
 * The auth mode as browser storage names it. Device accounts were called
 * local-first before 2026-11, and that spelling is part of every existing
 * IndexedDB name and owner marker: changing it would open an empty store
 * beside the device's data. Keep it until a storage migration moves them.
 */
function storageAuthMode(authMode: "external" | "device-account"): "external" | "local-first" {
  return authMode === "device-account" ? "local-first" : authMode;
}

function browserStorageScope(
  config: DbConfig,
): BrowserAuthScope | { kind: "account"; account: string; registry: string } {
  if (config.accountId && !config.adminSecret) {
    return {
      kind: "account",
      account: config.accountId,
      registry: accountRegistryAuthority(config),
    };
  }
  return browserAuthScope(config);
}

function accountRegistryAuthority(config: DbConfig): string {
  if (!config.accountRegistryAuthority)
    throw new Error("Account storage requires its registry authority");
  return config.accountRegistryAuthority;
}

/** Stable, non-secret exact namespace for one browser authentication scope. */
export function createBrowserAuthSessionKey(config: DbConfig): string {
  // Authentication scopes are also app/environment-scoped. Two apps may use
  // the same external provider subject without sharing a relay lifecycle.
  return JSON.stringify({
    version: 1,
    appId: clientScope(config),
    env: config.env ?? "dev",
    auth: browserAuthScope(config),
    ...(config.accountId ? { registry: accountRegistryAuthority(config) } : {}),
  });
}

/**
 * Stable, non-secret owner identity for a physical browser persistence root.
 * This is intentionally separate from the IDB name (physical location) and
 * from the foreground replica/node identity. An explicitly supplied name is
 * therefore still safe: it is permanently bound to one app/environment/auth
 * scope until the caller explicitly destroys that database.
 */
export function createBrowserStorageOwner(config: DbConfig): string {
  // This is the exact durable value stored under
  // INDEXEDDB_BROWSER_RUNTIME_OWNER_KEY. Keep it canonical JSON: changing its
  // shape is a deliberate browser-owner-marker schema migration, not a hash
  // implementation detail. The marker contains only app/environment and the
  // auth scope above, never a credential or arbitrary claims.
  return JSON.stringify({
    version: 1,
    appId: clientScope(config),
    env: config.env ?? "dev",
    auth: browserStorageScope(config),
  });
}

/**
 * A persistent browser root is durably bound to its opening principal. Token
 * refresh for that principal is safe; changing principal in a live runtime is
 * not. Callers must shut down and reopen (or explicitly reset) instead of
 * briefly exposing the old root under the new session.
 */
export function assertBrowserStorageOwnerUnchanged(current: DbConfig, next: DbConfig): void {
  if (
    createBrowserStorageOwner(current) !== createBrowserStorageOwner(next) ||
    createBrowserAuthSessionKey(current) !== createBrowserAuthSessionKey(next)
  ) {
    throw new Error(
      "Cannot change the authenticated user of a live persistent browser Db; shut it down and reopen for the new user, or explicitly reset its storage",
    );
  }
}

/**
 * Derive the physical IndexedDB/SharedWorker namespace from a caller-selected
 * logical base and its complete, non-secret browser storage scope.
 *
 * `driver.dbName` and `config.dbName` are deliberately bases, not physical
 * roots. This lets a shared device retain caches for Alice and Bob under the
 * same application-selected base while routing each open back to the right
 * account. The durable owner marker remains an independent backstop if a
 * caller or future derivation ever reaches the wrong physical root.
 */
export function createBrowserPhysicalDatabaseName(config: DbConfig, baseName: string): string {
  const scope = JSON.stringify({
    version: 1,
    appId: clientScope(config),
    env: config.env ?? "dev",
    auth: browserStorageScope(config),
  });
  return `${baseName}::jazz-browser-v1::${encodeURIComponent(scope)}`;
}

function resolveAuthClass(config: DbConfig): string {
  if (config.adminSecret) return "admin";
  const session = resolveClientInternalSessionSync({
    appId: clientScope(config),
    accountId: config.accountId,
    jwtToken: config.jwtToken,
    cookieSession: config.cookieSession,
    trustedReservedSession: getTrustedReservedSession(config),
  });
  if (!session?.user_id || session.authMode === "anonymous") return "anonymous";
  return `${storageAuthMode(session.authMode)}:${canonicalAuthorSubject(session.issuer, session.user_id, session.account_id)}`;
}

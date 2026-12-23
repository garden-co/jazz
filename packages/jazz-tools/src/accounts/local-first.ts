import { sha1 } from "@noble/hashes/legacy.js";
import { parseAuthSecret } from "../runtime/auth-secret-codec.js";
import { generateAuthSecret } from "../runtime/auth-secret-store.js";
import { parseJwtPayload } from "../runtime/client-session.js";
import type { LocalFirstAccountFactory } from "./enrollment.js";
import { formatUuidAt, parseUuidBytes } from "../runtime/hex.js";

const encoder = new TextEncoder();
const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const DNS_NAMESPACE = "6ba7b810-9dad-11d1-80b4-00c04fd430c8";
function uuidV5(namespace: string, name: string): string {
  if (!UUID_PATTERN.test(namespace)) throw new Error("Invalid account namespace");
  const ns = parseUuidBytes(namespace)!;
  const text = encoder.encode(name);
  const bytes = new Uint8Array(16 + text.length);
  bytes.set(ns);
  bytes.set(text, 16);
  const digest = sha1(bytes).slice(0, 16);
  digest[6] = (digest[6]! & 0x0f) | 0x50;
  digest[8] = (digest[8]! & 0x3f) | 0x80;
  return formatUuidAt(digest, 0);
}
/** Same namespace normalization as Rust AppId and local-first JWT admission. */
export function accountAppId(appId: string): string {
  return UUID_PATTERN.test(appId) ? appId.toLowerCase() : uuidV5(DNS_NAMESPACE, appId);
}
/** Deterministic identifier only; not proof of control of the supplied subject. */
export function localFirstAccountId(appId: string, subject: string): string {
  return uuidV5(accountAppId(appId), `jazz-account-founder-v1\0${subject}`);
}

/**
 * Hosts provide the existing Rust-backed synchronous token minting function.
 *
 * `appId` is what the account's tokens are for (their audience: a browser's
 * endpoint scope, or an app id). `founding`, where given, names the app id
 * a root's account is founded under instead of `appId` (see
 * `localFirstFoundingOf`): `of` the one a root was founded under (undefined:
 * `appId`), and `create` the one a new root founds under, which it records.
 */
export function localFirstFactory(options: {
  appId: string;
  /** `fresh`: sign a new token, even where a cached one would do. */
  mintToken(secret: string, audience: string, request?: { fresh?: boolean }): string;
  // (`getToken({ audience })` signs for another audience, uncached.)
  retainSecret(secret: string): void | Promise<void>;
  generateSecret?(): string;
  isSecretRetained?(secret: string): Promise<boolean>;
  /**
   * Publish the secret's post-quantum key before it signs in (see
   * `publishBeforeSignIn`), where this host signs in with it.
   */
  publish?(secret: string): Promise<void>;
  founding?: {
    of(secret: string): string | undefined;
    create(secret: string): string | undefined;
  };
}): LocalFirstAccountFactory {
  const restore = (secret: string, founding = options.founding?.of(secret)) => {
    parseAuthSecret(secret);
    const token = options.mintToken(secret, options.appId);
    const payload = parseJwtPayload(token);
    if (payload?.iss !== "urn:jazz:local-first" || typeof payload.sub !== "string") {
      throw new Error("Native runtime returned an invalid device account identity");
    }
    const retained = Promise.resolve(options.retainSecret(secret));
    // A synchronous handle may exist before asynchronous platform persistence
    // finishes, but no context can use its key before durable retention.
    // Observe rejection immediately even if the app never opens a context.
    void retained.catch(() => {});
    const getToken = async (request?: { fresh?: boolean; audience?: string }) => {
      await retained.catch(async (failure) => {
        // An explicit host persistence retry may have retained this exact root.
        // Checking durability never changes selection or invents another handle.
        if (!(await options.isSecretRetained?.(secret))) throw failure;
      });
      await options.publish?.(secret);
      return options.mintToken(secret, request?.audience ?? options.appId, request);
    };
    return {
      secret,
      accountId: localFirstAccountId(founding ?? options.appId, payload.sub),
      identity: { issuer: payload.iss, subject: payload.sub },
      auth: { getToken },
      ...(founding !== undefined ? { founding } : {}),
    };
  };
  return {
    create: () => {
      const secret = (options.generateSecret ?? generateAuthSecret)();
      return restore(secret, options.founding?.create(secret));
    },
    restore: (secret) => restore(secret),
  };
}

/**
 * The `db.encryption` of a thin `Db` of an app that declares encryption.
 * The thin client holds no keys, so the real handle exists only on the
 * local-first client. This stands in for it: an async call waits for that
 * client (starting the load), then runs on the real handle. A handle the app
 * took while thin keeps working after the upgrade.
 *
 * Type imports only: it ships in the thin first load.
 */
import type { Encryption } from "./index.js";

export interface PendingEncryptionHost {
  /** The real handle, once the local-first client holds it; rejects when that can't happen. */
  resolve(timeoutMs?: number): Promise<Encryption>;
  /**
   * The real handle once this Db handed over to the local-first client;
   * undefined while it is still thin. Throws the Db's own closed or replaced
   * error once it shut down without handing over.
   */
  live(): Encryption | undefined;
  /** What a synchronous call throws: it can't wait. Starts the load. */
  refuseSync(operation: string): Error;
  /**
   * Runs `attach` with the real handle once the local-first client is there,
   * for whatever reason; never starts the load. Returns how to cancel.
   */
  whenLocalFirst(attach: (real: Encryption) => void): () => void;
}

const LISTENERS = new Set(["onReport", "onUnreadable", "onChallenge"]);
/**
 * The real handle's members, by path: a name not here is not a member, so the
 * stand-in answers `undefined` for it (`toJSON`, `then`, `inspect` and the
 * like) instead of inventing a call that would start the load.
 */
const MEMBERS: { [name: string]: readonly string[] | true } = {
  deviceId: true,
  resetAccount: true,
  mergeResolutionMetrics: true,
  ready: true,
  readable: true,
  start: true,
  stop: true,
  authRefused: true,
  authRestored: true,
  onReport: true,
  onUnreadable: true,
  onChallenge: true,
  devices: ["list", "challenge", "answer", "remove", "requestRemoval", "completeRemovals"],
  recovery: ["create", "enable", "restoreFromPasskey", "register", "restore", "list", "retire"],
  keys: ["deliver", "rotate", "recoverRotation", "compact"],
  members: ["row", "where", "add", "list", "remove"],
  waitingWrites: ["list", "discard"],
};
/** For the test that keeps the table in step with the real class. */
export const PENDING_HANDLE_MEMBERS: Readonly<Record<string, readonly string[] | true>> = MEMBERS;

const isMember = (path: readonly string[]): boolean => {
  const top = Object.hasOwn(MEMBERS, path[0]!) ? MEMBERS[path[0]!]! : undefined;
  if (top === undefined) return false;
  if (path.length === 1) return true;
  return path.length === 2 && top !== true && top.includes(path[1]!);
};

/** Calls that return a value at once, not a promise. */
const SYNCHRONOUS = new Set(["recovery.create", "members.add"]);
/**
 * The runtime's own lifecycle, and what its link reports of the server's
 * refusals: nothing to wait for on a thin client, whose real handle (once
 * there) hears of them from its own runtime.
 */
const LIFECYCLE = new Set(["start", "stop", "authRefused", "authRestored"]);

export function pendingEncryption(host: PendingEncryptionHost): Encryption {
  const at = (path: readonly string[]): unknown =>
    new Proxy(function () {} as unknown as object, {
      get(_target, key) {
        if (typeof key !== "string") return undefined;
        const next = [...path, key];
        return isMember(next) ? at(next) : undefined;
      },
      apply(_target, _this, args: unknown[]) {
        const name = path.join(".");
        const lifecycle = LIFECYCLE.has(name);
        const synchronous = SYNCHRONOUS.has(name);
        let real: Encryption | undefined;
        try {
          real = host.live();
        } catch (error) {
          // A shut-down Db has nothing to stop; a call that needs it gets its error.
          if (lifecycle) return undefined;
          if (synchronous) throw error;
          return Promise.reject(error);
        }
        if (real) return call(real, path, args);
        if (lifecycle) return undefined;
        if (synchronous) throw host.refuseSync(name);
        if (path.length === 1 && LISTENERS.has(path[0]!)) return listen(path[0]!, args[0]);
        if (name === "ready") return ready(args[0] as Parameters<Encryption["ready"]>[0]);
        return host.resolve().then((next) => call(next, path, args));
      },
    });

  /**
   * `ready()` before the upgrade. The local-first client verifies the account
   * as it opens, and `resolve` waits for that verification to end. This call
   * was made before it, so it joins it at the handover, as concurrent calls on
   * the real handle share theirs, rather than verifying again once it has
   * ended. A joined verification that failed is followed by a call of its
   * own, as before; `resolve` still decides when the wait ends and how it
   * fails.
   */
  const ready = (options: Parameters<Encryption["ready"]>[0]): Promise<unknown> => {
    const timeoutMs = options?.timeoutMs ?? 30_000;
    const started = Date.now();
    const left = () => Math.max(0, timeoutMs - (Date.now() - started));
    let joined: { on: Encryption; status: Promise<unknown> } | undefined;
    const detach = host.whenLocalFirst((real) => {
      const status = real.ready({ timeoutMs: left() });
      status.catch(() => undefined);
      joined = { on: real, status };
    });
    return host
      .resolve(timeoutMs)
      .then((next) =>
        joined?.on === next
          ? joined.status.catch(() => next.ready({ timeoutMs: left() }))
          : next.ready({ timeoutMs: left() }),
      )
      .finally(detach);
  };

  const call = (real: Encryption, path: readonly string[], args: unknown[]): unknown => {
    let owner: unknown = real;
    let member: unknown = real;
    for (const key of path) {
      owner = member;
      member = (member as Record<string, unknown>)[key];
    }
    return (member as (...a: unknown[]) => unknown).apply(owner, args);
  };

  /** Attaches once the local-first client arrives, by any other cause; starts nothing. */
  const listen = (name: string, listener: unknown): (() => void) => {
    let detach: (() => void) | undefined;
    const cancel = host.whenLocalFirst((real) => {
      detach = (real as unknown as Record<string, (l: unknown) => () => void>)[name]!(listener);
    });
    return () => {
      cancel();
      detach?.();
      detach = undefined;
    };
  };

  return at([]) as Encryption;
}

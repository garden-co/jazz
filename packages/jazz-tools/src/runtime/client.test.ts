import { describe, it, expect, vi } from "vitest";
import {
  JazzClient,
  SerializableWriteHandle,
  WriteResult,
  WriteHandle,
  setWriteWaitReadiness,
  ReadTier,
  resolveEffectiveQueryExecutionOptions,
  DEFAULT_CLIENT_FIRST_LOAD_REMOTE_WAIT_MS,
  publicQueryExecutionOptions,
  type Runtime,
  type TxId,
  type MutationErrorEvent,
  type OpenTransactionId,
  type WriteReceipt,
  type QueryExecutionOptions,
} from "./client.js";
import type { QueryOptions } from "./db.js";
import type { AppContext } from "./context.js";
import type { RuntimeSubscriptionDelta, WasmSchema } from "../drivers/types.js";

function makeFakeRuntime() {
  let mutationErrorCallback: ((event: MutationErrorEvent) => void) | null = null;
  let nextTransactionNumber = 0;

  function openTransactionIdFromWriteContext(
    writeContextJson?: string | null,
  ): OpenTransactionId | undefined {
    if (!writeContextJson) {
      return undefined;
    }
    const writeContext = JSON.parse(writeContextJson) as { transaction_id?: unknown };
    return typeof writeContext.transaction_id === "string"
      ? (writeContext.transaction_id as OpenTransactionId)
      : undefined;
  }

  const receipt = (writeContextJson: string | null | undefined, id: string): WriteReceipt => {
    const openTransactionId = openTransactionIdFromWriteContext(writeContextJson);
    return openTransactionId
      ? { kind: "staged", openTransactionId }
      : { kind: "committed", txId: id as TxId };
  };

  const runtime = {
    updateAuth: vi.fn<(auth_json: string) => void>(),
    onAuthFailure: vi.fn<(callback: (reason: string) => void) => void>(),
    // Runtime interface stubs
    insert: vi.fn(
      (table: string, values: any, writeContextJson?: string | null, objectId?: string | null) => {
        return {
          id: objectId ?? "todo-transaction-query",
          values: [],
          ...receipt(writeContextJson, "transaction-query"),
        };
      },
    ),
    restore: vi.fn(
      (table: string, objectId: string, values: any, writeContextJson?: string | null) => {
        return {
          id: objectId,
          values: [],
          ...receipt(writeContextJson, "transaction-query"),
        };
      },
    ),
    update: vi.fn(
      (_table: string, _objectId: string, _values: any, writeContextJson?: string | null) =>
        receipt(writeContextJson, "transaction-update"),
    ),
    upsert: vi.fn(
      (table: string, objectId: string, values: any, writeContextJson?: string | null) =>
        receipt(writeContextJson, "transaction-upsert"),
    ),
    delete: vi.fn((_table: string, _objectId: string, writeContextJson?: string | null) =>
      receipt(writeContextJson, "transaction-delete"),
    ),
    query:
      vi.fn<
        (
          query_json: string,
          session_json?: string | null,
          tier?: string | null,
          options_json?: string | null,
        ) => Promise<any>
      >(),
    createSubscription:
      vi.fn<
        (
          query_json: string,
          session_json?: string | null,
          tier?: string | null,
          options_json?: string | null,
        ) => number
      >(),
    executeSubscription: vi.fn<(handle: number, on_update: Function) => void>(),
    unsubscribe: vi.fn<(handle: number) => void>(),
    onMutationError: vi.fn<Runtime["onMutationError"]>((callback) => {
      mutationErrorCallback = callback;
    }),
    beginTransaction: vi.fn<Runtime["beginTransaction"]>((_kind, id) => {
      nextTransactionNumber += 1;
      return id;
    }),
    connect: vi.fn<Runtime["connect"]>(),
    disconnect: vi.fn<Runtime["disconnect"]>(),
    commitTransaction: vi.fn<Runtime["commitTransaction"]>(
      () => `committed-${nextTransactionNumber}` as TxId,
    ),
    waitForTransaction: vi.fn<Runtime["waitForTransaction"]>(async () => undefined),
    rollbackTransaction: vi.fn<Runtime["rollbackTransaction"]>(async () => false),
    close: vi.fn(),
  } satisfies Runtime;

  return Object.assign(runtime, {
    emitMutationError(event: MutationErrorEvent) {
      mutationErrorCallback?.(event);
    },
  });
}

function makeContext(): AppContext {
  return {
    appId: "test-app",
    schema: {},
    serverUrl: "https://example.test",
    jwtToken: "initial.jwt.token",
  };
}
function makeSyntheticJwt(version: string): string {
  const header = Buffer.from(JSON.stringify({ alg: "none", typ: "JWT" }), "utf8").toString(
    "base64url",
  );
  const payload = Buffer.from(
    JSON.stringify({ iss: "https://issuer.example", sub: "alice", version }),
    "utf8",
  ).toString("base64url");
  return `${header}.${payload}.signature`;
}

interface AuthTransportRuntime {
  updateAuth: { mock: { calls: unknown[][] } };
}

function transportSnapshot(runtime: AuthTransportRuntime) {
  const authJson = runtime.updateAuth.mock.calls.at(-1)?.[0];
  if (typeof authJson !== "string") {
    return { hasJwt: false, hasBackendSession: false, jwtVersion: undefined };
  }
  const payload = JSON.parse(authJson) as {
    jwt_token?: unknown;
    backend_session?: unknown;
  };
  const jwtToken = payload.jwt_token;
  let jwtVersion: unknown;
  if (typeof jwtToken === "string") {
    const encodedPayload = jwtToken.split(".")[1];
    if (encodedPayload) {
      jwtVersion = JSON.parse(Buffer.from(encodedPayload, "base64url").toString("utf8")).version;
    }
  }
  return {
    hasJwt: typeof jwtToken === "string",
    hasBackendSession: "backend_session" in payload,
    jwtVersion,
  };
}

describe("JazzClient onAuthFailure wiring", () => {
  it("registers runtimeOptions.onAuthFailure with runtime.onAuthFailure on construction", () => {
    const runtime = makeFakeRuntime();
    const onAuthFailure = vi.fn();

    JazzClient.connectWithRuntime(runtime as any, makeContext(), { onAuthFailure });

    expect(runtime.onAuthFailure).toHaveBeenCalledTimes(1);

    // Invoke whatever callback was registered:
    const registered = runtime.onAuthFailure.mock.calls[0][0];
    registered("token expired");
    expect(onAuthFailure).toHaveBeenCalledWith("expired");
  });

  it("still observes refusals when runtimeOptions.onAuthFailure is omitted", () => {
    // A refusal nothing renews ends the client's Global waits (#3923).
    const runtime = makeFakeRuntime();
    JazzClient.connectWithRuntime(runtime as any, makeContext(), {});
    expect(runtime.onAuthFailure).toHaveBeenCalledTimes(1);
    expect(() => runtime.onAuthFailure.mock.calls[0][0]("token expired")).not.toThrow();
  });
});

describe("JazzClient subscription ownership", () => {
  it("releases a created handle when synchronous callback installation throws", () => {
    const runtime = makeFakeRuntime();
    const failure = new Error("executeSubscription failed after callback");
    runtime.createSubscription.mockReturnValue(41);
    runtime.executeSubscription.mockImplementation((_handle, onUpdate) => {
      onUpdate({ added: [], updated: [], removed: [] });
      throw failure;
    });
    const client = JazzClient.connectWithRuntime(runtime as any, makeContext());
    const callback = vi.fn();

    expect(() => client.subscribe('{"table":"todos"}', callback)).toThrow(failure);

    expect(callback).toHaveBeenCalledOnce();
    expect(runtime.unsubscribe).toHaveBeenCalledOnce();
    expect(runtime.unsubscribe).toHaveBeenCalledWith(41);
  });
  it("delivers established runtime failures through the subscription error callback", () => {
    const runtime = makeFakeRuntime();
    const failure = new Error("subscription stream failed");
    runtime.createSubscription.mockReturnValue(42);
    let emit!: (result: RuntimeSubscriptionDelta | Error) => void;
    runtime.executeSubscription.mockImplementation((_handle, onUpdate) => {
      emit = onUpdate as typeof emit;
    });
    const client = JazzClient.connectWithRuntime(runtime as unknown as Runtime, makeContext());
    const callback = vi.fn();
    const onError = vi.fn();

    expect(() =>
      client.subscribe('{"table":"todos"}', { onUpdate: callback, onError }),
    ).not.toThrow();
    emit(failure);
    emit(new Error("late duplicate failure"));

    expect(callback).not.toHaveBeenCalled();
    expect(onError).toHaveBeenCalledOnce();
    expect(onError).toHaveBeenCalledWith(failure);
    expect(runtime.unsubscribe).toHaveBeenCalledOnce();
    expect(runtime.unsubscribe).toHaveBeenCalledWith(42);
  });

  it("contains terminal error callback failures after releasing the native handle", () => {
    const runtime = makeFakeRuntime();
    const failure = new Error("subscription stream failed");
    const callbackFailure = new Error("terminal callback failed");
    let emit!: (result: RuntimeSubscriptionDelta | Error) => void;
    runtime.createSubscription.mockReturnValue(45);
    runtime.executeSubscription.mockImplementation((_handle, onUpdate) => {
      emit = onUpdate as typeof emit;
    });
    const consoleError = vi.spyOn(console, "error").mockImplementation(() => {});
    const client = JazzClient.connectWithRuntime(runtime as unknown as Runtime, makeContext());

    client.subscribe('{"table":"todos"}', {
      onUpdate: vi.fn(),
      onError: () => {
        throw callbackFailure;
      },
    });
    expect(() => emit(failure)).not.toThrow();

    expect(runtime.unsubscribe).toHaveBeenCalledOnce();
    expect(runtime.unsubscribe).toHaveBeenCalledWith(45);
    expect(consoleError).toHaveBeenCalledWith(
      "Jazz subscription error callback failed",
      callbackFailure,
    );
    consoleError.mockRestore();
  });

  it("releases a terminal subscription exactly once when onError reentrantly unsubscribes", () => {
    const runtime = makeFakeRuntime();
    const failure = new Error("subscription stream failed");
    let emit!: (result: RuntimeSubscriptionDelta | Error) => void;
    runtime.createSubscription.mockReturnValue(46);
    runtime.executeSubscription.mockImplementation((_handle, onUpdate) => {
      emit = onUpdate as typeof emit;
    });
    const client = JazzClient.connectWithRuntime(runtime as unknown as Runtime, makeContext());
    const id = client.subscribe('{"table":"todos"}', {
      onUpdate: vi.fn(),
      onError: () => client.unsubscribe(id),
    });

    emit(failure);
    emit({ added: [], updated: [], removed: [] });

    expect(runtime.unsubscribe).toHaveBeenCalledOnce();
    expect(runtime.unsubscribe).toHaveBeenCalledWith(46);
  });

  it("fences a queued terminal frame after public unsubscribe without releasing twice", () => {
    const runtime = makeFakeRuntime();
    let emit!: (result: RuntimeSubscriptionDelta | Error) => void;
    runtime.createSubscription.mockReturnValue(47);
    runtime.executeSubscription.mockImplementation((_handle, onUpdate) => {
      emit = onUpdate as typeof emit;
    });
    const client = JazzClient.connectWithRuntime(runtime as unknown as Runtime, makeContext());
    const onError = vi.fn();
    const id = client.subscribe('{"table":"todos"}', { onUpdate: vi.fn(), onError });

    client.unsubscribe(id);
    emit(new Error("queued terminal failure"));
    client.unsubscribe(id);

    expect(onError).not.toHaveBeenCalled();
    expect(runtime.unsubscribe).toHaveBeenCalledOnce();
    expect(runtime.unsubscribe).toHaveBeenCalledWith(47);
  });

  it("terminalizes only the affected subscription and keeps siblings live", () => {
    const runtime = makeFakeRuntime();
    const callbacks = new Map<number, (result: RuntimeSubscriptionDelta | Error) => void>();
    runtime.createSubscription.mockReturnValueOnce(51).mockReturnValueOnce(52);
    runtime.executeSubscription.mockImplementation((handle, onUpdate) => {
      callbacks.set(handle, onUpdate as (result: RuntimeSubscriptionDelta | Error) => void);
    });
    const client = JazzClient.connectWithRuntime(runtime as unknown as Runtime, makeContext());
    const affectedUpdate = vi.fn();
    const affectedError = vi.fn();
    const siblingUpdate = vi.fn();
    const siblingError = vi.fn();

    client.subscribe('{"table":"affected"}', { onUpdate: affectedUpdate, onError: affectedError });
    client.subscribe('{"table":"sibling"}', { onUpdate: siblingUpdate, onError: siblingError });

    const failure = new Error("affected subscription failed");
    callbacks.get(51)!(failure);
    callbacks.get(51)!({ added: [], updated: [], removed: [] });
    callbacks.get(52)!({ added: [], updated: [], removed: [] });

    expect(affectedError).toHaveBeenCalledTimes(1);
    expect(affectedError).toHaveBeenCalledWith(failure);
    expect(affectedUpdate).not.toHaveBeenCalled();
    expect(siblingError).not.toHaveBeenCalled();
    expect(siblingUpdate).toHaveBeenCalledTimes(1);
  });

  it("reports a legacy function-form terminal error and fences later updates", () => {
    const runtime = makeFakeRuntime();
    const failure = new Error("legacy subscription failed");
    let emit!: (result: RuntimeSubscriptionDelta | Error) => void;
    runtime.createSubscription.mockReturnValue(43);
    runtime.executeSubscription.mockImplementation((_handle, onUpdate) => {
      emit = onUpdate as typeof emit;
    });
    const consoleError = vi.spyOn(console, "error").mockImplementation(() => {});
    const client = JazzClient.connectWithRuntime(runtime as unknown as Runtime, makeContext());
    const onUpdate = vi.fn();

    client.subscribe('{"table":"todos"}', onUpdate);
    emit(failure);
    emit({ added: [], updated: [], removed: [] });
    emit(new Error("duplicate failure"));

    expect(consoleError).toHaveBeenCalledOnce();
    expect(consoleError).toHaveBeenCalledWith("Unhandled Jazz subscription error", failure);
    expect(onUpdate).not.toHaveBeenCalled();
  });

  it("routes update callback failures through onError and contains onError exceptions", () => {
    const runtime = makeFakeRuntime();
    const callbackFailure = new Error("subscription callback failed");
    const errorCallbackFailure = new Error("subscription error callback failed");
    let emit!: (result: RuntimeSubscriptionDelta | Error) => void;
    runtime.createSubscription.mockReturnValue(44);
    runtime.executeSubscription.mockImplementation((_handle, onUpdate) => {
      emit = onUpdate as typeof emit;
    });
    const consoleError = vi.spyOn(console, "error").mockImplementation(() => {});
    const client = JazzClient.connectWithRuntime(runtime as unknown as Runtime, makeContext());
    const onUpdate = vi.fn(() => {
      throw callbackFailure;
    });
    const onError = vi.fn(() => {
      throw errorCallbackFailure;
    });

    client.subscribe('{"table":"todos"}', { onUpdate, onError });
    expect(() => emit({ added: [], updated: [], removed: [] })).not.toThrow();
    emit({ added: [], updated: [], removed: [] });

    expect(onUpdate).toHaveBeenCalledOnce();
    expect(onError).toHaveBeenCalledOnce();
    expect(onError).toHaveBeenCalledWith(callbackFailure);
    expect(runtime.unsubscribe).toHaveBeenCalledOnce();
    expect(runtime.unsubscribe).toHaveBeenCalledWith(44);
    expect(consoleError).toHaveBeenCalledWith(
      "Jazz subscription error callback failed",
      errorCallbackFailure,
    );
  });
});

describe("JazzClient native session boundary", () => {
  it("keeps public author out of serialized query sessions", async () => {
    const runtime = makeFakeRuntime();
    runtime.query.mockResolvedValue([]);
    const client = JazzClient.connectWithRuntime(runtime as any, makeContext());
    const session = {
      issuer: "https://issuer.example",
      user_id: "alice",
      claims: { role: "reader" },
      authMode: "external",
    } as const;

    await client.query('{"table":"todos"}', undefined, session);

    const serialized = JSON.parse(runtime.query.mock.calls[0][1] ?? "null");
    expect(serialized).toEqual({
      issuer: "https://issuer.example",
      user_id: "alice",
      claims: { role: "reader" },
      authMode: "external",
    });
    expect(serialized).not.toHaveProperty("author");
  });
});

describe("JazzClient.updateAuthToken", () => {
  it("forwards refreshed JWT to the Rust runtime via runtime.updateAuth", () => {
    const runtime = makeFakeRuntime();
    const client = JazzClient.connectWithRuntime(runtime as any, makeContext());

    client.updateAuthToken("new.jwt.token");

    expect(runtime.updateAuth).toHaveBeenCalledTimes(1);
    const arg = runtime.updateAuth.mock.calls[0][0] as string;
    expect(JSON.parse(arg)).toMatchObject({ jwt_token: "new.jwt.token" });
  });

  it("forwards undefined JWT (clear) as null jwt_token", () => {
    const runtime = makeFakeRuntime();
    const client = JazzClient.connectWithRuntime(runtime as any, makeContext());

    client.updateAuthToken(undefined);

    expect(runtime.updateAuth).toHaveBeenCalledTimes(1);
    const arg = runtime.updateAuth.mock.calls[0][0] as string;
    expect(JSON.parse(arg)).toMatchObject({ jwt_token: null });
  });

  it("preserves admin_secret from context across token refresh", () => {
    const runtime = makeFakeRuntime();
    const client = JazzClient.connectWithRuntime(runtime as any, {
      ...makeContext(),
      adminSecret: "admin-xyz",
    });

    client.updateAuthToken("new.jwt.token");

    const arg = runtime.updateAuth.mock.calls[0][0] as string;
    expect(JSON.parse(arg)).toMatchObject({
      jwt_token: "new.jwt.token",
      admin_secret: "admin-xyz",
    });
  });

  it("preserves backend_secret from context across token refresh", () => {
    const runtime = makeFakeRuntime();
    const client = JazzClient.connectWithRuntime(runtime as any, {
      ...makeContext(),
      backendSecret: "backend-abc",
    });

    client.updateAuthToken("new.jwt.token");

    const arg = runtime.updateAuth.mock.calls[0][0] as string;
    expect(JSON.parse(arg)).toMatchObject({
      jwt_token: null,
      backend_secret: "backend-abc",
    });
  });

  it("does not mix an admin credential into a backend transport refresh", () => {
    const runtime = makeFakeRuntime();
    const client = JazzClient.connectWithRuntime(runtime as any, {
      ...makeContext(),
      adminSecret: "admin-xyz",
      backendSecret: "backend-abc",
    });

    client.updateAuthToken("new.jwt.token");

    const arg = runtime.updateAuth.mock.calls[0][0] as string;
    expect(JSON.parse(arg)).toEqual({
      jwt_token: null,
      backend_secret: "backend-abc",
    });
  });
});

describe("JazzClient.updateCookieSession", () => {
  it("refreshes transport auth without inventing backend session auth", () => {
    const runtime = makeFakeRuntime();
    const client = JazzClient.connectWithRuntime(runtime as any, {
      appId: "cookie-app",
      schema: {},
      serverUrl: "https://example.test",
      cookieSession: {
        user_id: "alice",
        claims: {
          role: "reader",
          auth_mode: "external",
          subject: "alice-subject",
          issuer: "https://issuer.example",
        },
        issuer: "https://issuer.example",
        authMode: "external",
      },
    });

    client.updateCookieSession({
      user_id: "alice",
      claims: {
        role: "writer",
        auth_mode: "external",
        subject: "alice-subject",
        issuer: "https://issuer.example",
      },
      issuer: "https://issuer.example",
      authMode: "external",
    });

    expect(runtime.updateAuth).toHaveBeenCalledTimes(1);
    const arg = runtime.updateAuth.mock.calls[0][0] as string;
    expect(JSON.parse(arg)).toMatchObject({ jwt_token: null });
    expect(JSON.parse(arg)).not.toHaveProperty("backend_session");
  });

  it("forwards cookie session as backend_session when backend auth is configured", () => {
    const runtime = makeFakeRuntime();
    const client = JazzClient.connectWithRuntime(runtime as any, {
      ...makeContext(),
      backendSecret: "backend-secret",
      cookieSession: {
        user_id: "00000000-0000-0000-0000-000000000001",
        claims: { role: "reader" },
        issuer: "https://issuer.example",
        authMode: "external",
      },
    });

    const refreshed = {
      issuer: "https://issuer.example",
      user_id: "00000000-0000-0000-0000-000000000001",
      claims: { role: "writer" },
      authMode: "external" as const,
    };
    client.updateCookieSession(refreshed);

    const arg = runtime.updateAuth.mock.calls[0][0] as string;
    expect(JSON.parse(arg)).toMatchObject({
      jwt_token: null,
      backend_secret: "backend-secret",
      backend_session: refreshed,
    });
  });
  it("clears backend session credentials when switching from cookie to bearer auth", () => {
    const runtime = makeFakeRuntime();
    const client = JazzClient.connectWithRuntime(runtime as unknown as Runtime, {
      ...makeContext(),
      backendSecret: "backend-secret",
      cookieSession: {
        user_id: "alice",
        claims: { role: "reader" },
        issuer: "https://issuer.example",
        authMode: "external",
      },
    });
    client.updateAuthToken(makeSyntheticJwt("bearer"));
    const payload = JSON.parse(runtime.updateAuth.mock.calls.at(-1)![0] as string);
    expect(payload).not.toHaveProperty("backend_session");
    expect(payload.backend_secret).toBe("backend-secret");
  });

  it("keeps client transport credentials mode-exclusive across auth transitions", () => {
    const runtime = makeFakeRuntime();
    const client = JazzClient.connectWithRuntime(runtime as unknown as Runtime, makeContext());
    const cookieB = {
      user_id: "alice",
      claims: {
        version: "B",
        auth_mode: "external",
        subject: "alice",
        issuer: "https://issuer.example",
      },
      issuer: "https://issuer.example",
      authMode: "external" as const,
    };
    const cookieD = { ...cookieB, claims: { ...cookieB.claims, version: "D" } };

    client.updateAuthToken(makeSyntheticJwt("A"));
    const snapshots = [transportSnapshot(runtime)];
    client.updateCookieSession(cookieB);
    snapshots.push(transportSnapshot(runtime));
    client.updateAuthToken(makeSyntheticJwt("C"));
    snapshots.push(transportSnapshot(runtime));
    client.updateCookieSession(cookieD);
    snapshots.push(transportSnapshot(runtime));

    expect(snapshots).toEqual([
      { hasJwt: true, hasBackendSession: false, jwtVersion: "A" },
      { hasJwt: false, hasBackendSession: false, jwtVersion: undefined },
      { hasJwt: true, hasBackendSession: false, jwtVersion: "C" },
      { hasJwt: false, hasBackendSession: false, jwtVersion: undefined },
    ]);
  });
});

describe("default read tier", () => {
  it("uses local-first without a server", () => {
    expect(resolveEffectiveQueryExecutionOptions({}).tier).toBe(ReadTier.LocalFirst);
  });

  it("uses remote with a server outside client platforms", () => {
    expect(resolveEffectiveQueryExecutionOptions({ serverUrl: "https://example.test" }).tier).toBe(
      ReadTier.Remote,
    );
  });

  it.each([
    { window: {}, document: {}, navigator: undefined },
    { window: undefined, document: undefined, navigator: { product: "ReactNative" } },
  ])("uses local-first on client platforms", (globals) => {
    try {
      for (const [name, value] of Object.entries(globals)) vi.stubGlobal(name, value);
      const context = { serverUrl: "https://example.test" };
      expect(resolveEffectiveQueryExecutionOptions(context).tier).toBe(ReadTier.LocalFirst);
      expect(resolveEffectiveQueryExecutionOptions(context, { tier: ReadTier.Remote }).tier).toBe(
        ReadTier.Remote,
      );
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it.each([
    { window: {}, document: {}, navigator: undefined },
    { window: undefined, document: undefined, navigator: { product: "ReactNative" } },
  ])("waits briefly for the server on a client's default first load", (globals) => {
    try {
      for (const [name, value] of Object.entries(globals)) vi.stubGlobal(name, value);
      const context = { serverUrl: "https://example.test" };
      expect(resolveEffectiveQueryExecutionOptions(context)).toMatchObject({
        tier: ReadTier.LocalFirst,
        firstLoadRemoteWaitMs: DEFAULT_CLIENT_FIRST_LOAD_REMOTE_WAIT_MS,
      });
      expect(
        resolveEffectiveQueryExecutionOptions(context, { firstLoadRemoteWaitMs: 250 }),
      ).toMatchObject({ tier: ReadTier.LocalFirst, firstLoadRemoteWaitMs: 250 });
      // An explicit zero, an explicit local-first tier, and a remote read opt out.
      for (const options of [
        { firstLoadRemoteWaitMs: 0 },
        { tier: ReadTier.LocalFirst },
        { tier: ReadTier.Remote },
      ] as const) {
        expect(resolveEffectiveQueryExecutionOptions(context, options)).not.toHaveProperty(
          "firstLoadRemoteWaitMs",
        );
      }
      // Without a server nothing could answer, so nothing waits.
      expect(resolveEffectiveQueryExecutionOptions({})).not.toHaveProperty("firstLoadRemoteWaitMs");
    } finally {
      vi.unstubAllGlobals();
    }
  });

  it("does not wait by default outside client platforms", () => {
    expect(
      resolveEffectiveQueryExecutionOptions(
        { serverUrl: "https://example.test" },
        { tier: ReadTier.LocalFirst },
      ),
    ).not.toHaveProperty("firstLoadRemoteWaitMs");
  });
});

describe("public read tiers", () => {
  it.each(["remote-if-possible", "local-first-unless-empty", "local", "global", "core", "edge"])(
    "rejects the removed %s read tier with a migration message",
    (name) => {
      const removed = name as never;
      expect(() => publicQueryExecutionOptions({ tier: removed })).toThrow(
        `The "${name}" ${name === "local" || name === "global" || name === "core" ? "read " : ""}tier was removed`,
      );
    },
  );

  it.each(["fast"])("rejects unknown read tier %s", (name) => {
    expect(() => publicQueryExecutionOptions({ tier: name as never })).toThrow(
      `Unknown read tier "${name}"; expected "local-first" or "remote".`,
    );
  });

  it("types a first-load wait as local-first only", () => {
    const local: QueryExecutionOptions = { tier: ReadTier.LocalFirst, firstLoadRemoteWaitMs: 500 };
    const defaultTier: QueryOptions = { firstLoadRemoteWaitMs: 500 };
    const remote: QueryOptions = { tier: ReadTier.Remote };
    // @ts-expect-error Only local-first reads wait for the server on their first load.
    const remoteWait: QueryExecutionOptions = { tier: ReadTier.Remote, firstLoadRemoteWaitMs: 500 };
    // @ts-expect-error The Db read options discriminate on the tier too.
    const dbRemoteWait: QueryOptions = { tier: "remote", firstLoadRemoteWaitMs: 500 };
    expect([local, defaultTier, remote, remoteWait, dbRemoteWait]).toHaveLength(5);
  });

  it("passes a local-first server wait to the runtime and ignores it elsewhere", async () => {
    const runtime = makeFakeRuntime();
    runtime.query.mockResolvedValue([]);
    const client = JazzClient.connectWithRuntime(runtime as any, makeContext());
    const reads = [
      [
        { tier: ReadTier.LocalFirst, firstLoadRemoteWaitMs: 500 },
        "local-first",
        '{"first_load_remote_wait_ms":500}',
      ],
      [
        { tier: "local-first", firstLoadRemoteWaitMs: 250.9 },
        "local-first",
        '{"first_load_remote_wait_ms":250}',
      ],
      [{ tier: ReadTier.LocalFirst, firstLoadRemoteWaitMs: 0 }, "local-first", undefined],
      [{ tier: ReadTier.Remote, firstLoadRemoteWaitMs: 500 }, "remote", undefined],
    ] as const;
    for (const [options, nativeTier, optionsJson] of reads) {
      runtime.query.mockClear();
      // The Remote case is a JavaScript caller: the types reject its wait.
      await client.query('{"relation_ir":{"table":"todos"}}', options as QueryExecutionOptions);
      expect(runtime.query.mock.calls[0]?.[2]).toBe(nativeTier);
      expect(runtime.query.mock.calls[0]?.[3]).toBe(optionsJson);
    }
    expect(publicQueryExecutionOptions({ firstLoadRemoteWaitMs: 300 })).toEqual({
      firstLoadRemoteWaitMs: 300,
    });
    expect(() => publicQueryExecutionOptions({ firstLoadRemoteWaitMs: -1 })).toThrow(
      "firstLoadRemoteWaitMs must be a non-negative number of milliseconds",
    );
  });

  it("defaults connected non-browser reads to the remote tier", () => {
    expect(
      resolveEffectiveQueryExecutionOptions({ serverUrl: "http://localhost:1" }),
    ).toMatchObject({ tier: "remote" });
  });

  it.each([
    [ReadTier.LocalFirst, "local-first", undefined],
    [ReadTier.Remote, "remote", undefined],
  ] as const)(
    "keeps public %s reads full and derives their own-write policy",
    async (tier, nativeTier, expectedOptionsJson) => {
      const runtime = makeFakeRuntime();
      runtime.query.mockResolvedValue([]);
      runtime.createSubscription.mockReturnValue(7);
      const client = JazzClient.connectWithRuntime(runtime as any, makeContext());
      const injected = {
        tier,
        propagation: "local-only",
        localUpdates: "immediate",
        openTransactionId: "forged-open-transaction",
      } as any;

      await client.query('{"relation_ir":{"table":"todos"}}', injected);
      const subscription = client.subscribe(
        '{"relation_ir":{"table":"todos"}}',
        () => {},
        injected,
      );

      expect(runtime.query.mock.calls[0]?.[2]).toBe(nativeTier);
      expect(runtime.query.mock.calls[0]?.[3]).toBe(expectedOptionsJson);
      expect(runtime.createSubscription.mock.calls[0]?.[2]).toBe(nativeTier);
      expect(runtime.createSubscription.mock.calls[0]?.[3]).toBe(expectedOptionsJson);
      client.unsubscribe(subscription);
    },
  );
  it.each([
    ["local-first", "deferred", undefined],
    ["remote", "immediate", undefined],
  ] as const)(
    "derives internal %s visibility despite an injected override",
    async (tier, injected, expected) => {
      const runtime = makeFakeRuntime();
      runtime.query.mockResolvedValue([]);
      runtime.createSubscription.mockReturnValue(7);
      const client = JazzClient.connectWithRuntime(runtime as any, makeContext());
      const options = { tier, localUpdates: injected } as any;
      await client.queryInternal('{"relation_ir":{"table":"todos"}}', options);
      const subscription = client.subscribeInternal(
        '{"relation_ir":{"table":"todos"}}',
        () => {},
        options,
      );
      expect(runtime.query.mock.calls[0]?.[3]).toBe(expected);
      expect(runtime.createSubscription.mock.calls[0]?.[3]).toBe(expected);
      client.unsubscribe(subscription);
    },
  );
});

describe("internal read tiers", () => {
  it("preserves the internal local-only read tier", () => {
    expect(resolveEffectiveQueryExecutionOptions({}, { tier: "local-only" })).toMatchObject({
      tier: "local-only",
    });
  });
});

describe("JazzClient schema access", () => {
  it("returns the schema from the client context", () => {
    const schema: WasmSchema = {
      todos: {
        columns: [{ name: "title", column_type: { type: "Text" }, nullable: false }],
      },
    };
    const runtime = makeFakeRuntime();
    const client = JazzClient.connectWithRuntime(runtime as any, {
      appId: "schema-context-app",
      schema,
    });

    expect(client.getSchema()).toBe(schema);
    expect(client.getSchema()).toBe(schema);
  });
});

describe("JazzClient transaction query plumbing", () => {
  it("encodes exact and head-over-base branch mutation targets", () => {
    const runtime = makeFakeRuntime();
    const client = JazzClient.connectWithRuntime(runtime as any, makeContext());
    const head = { values: { workspace: { type: "Integer", value: 7 } as const } };
    const base = { values: { workspace: { type: "Integer", value: 1 } as const } };

    client.insert("todos", {}, { branch: head });
    client.update(
      "todos",
      "00000000-0000-0000-0000-000000000001",
      {},
      {
        branch: { head, base: { kind: "current", branch: base } },
      },
    );
    client.upsert(
      "todos",
      "00000000-0000-0000-0000-000000000002",
      {},
      {
        branch: { head, base: { kind: "current", branch: base } },
      },
    );

    expect(JSON.parse(runtime.insert.mock.calls[0][2] as string)).toMatchObject({
      branch_view: { head: { values: { workspace: [1, 4, 7, 0, 0, 0] } } },
    });
    expect(JSON.parse(runtime.update.mock.calls[0][3] as string)).toMatchObject({
      branch_view: {
        head: { values: { workspace: [1, 4, 7, 0, 0, 0] } },
        base: { Current: { values: { workspace: [1, 4, 1, 0, 0, 0] } } },
      },
    });
    expect(JSON.parse(runtime.upsert.mock.calls[0][3] as string)).toMatchObject({
      branch_view: {
        head: { values: { workspace: [1, 4, 7, 0, 0, 0] } },
        base: { Current: { values: { workspace: [1, 4, 1, 0, 0, 0] } } },
      },
    });
  });

  it("encodes ergonomic branch selectors into the native read view", async () => {
    const runtime = makeFakeRuntime();
    runtime.query.mockResolvedValue([]);
    const client = JazzClient.connectWithRuntime(runtime as any, makeContext());

    await client.query(JSON.stringify({ relation_ir: { table: "todos" } }), {
      branch: {
        head: { values: { workspace: { type: "Integer", value: 7 } } },
        base: {
          kind: "current",
          branch: {
            values: {
              workspace: { type: "Integer", value: 1 },
              tenant: { type: "Uuid", value: "42424242-4242-4242-4242-424242424242" },
            },
          },
        },
      },
    });

    const optionsJson = runtime.query.mock.calls[0][3];
    expect(JSON.parse(optionsJson as string)).toMatchObject({
      read_view: {
        source: {
          BranchView: {
            head: { values: { workspace: [1, 4, 7, 0, 0, 0] } },
            base: {
              Current: {
                values: {
                  workspace: [1, 4, 1, 0, 0, 0],
                  tenant: [1, 7, ...Array(16).fill(0x42)],
                },
              },
            },
          },
        },
      },
    });
  });

  it("canonically encodes string branch values", async () => {
    const runtime = makeFakeRuntime();
    runtime.query.mockResolvedValue([]);
    const client = JazzClient.connectWithRuntime(runtime as any, makeContext());

    await client.query(JSON.stringify({ relation_ir: { table: "todos" } }), {
      branch: {
        head: { values: { branch: { type: "Text", value: "draft" } } },
      },
    });

    const optionsJson = runtime.query.mock.calls[0][3];
    expect(JSON.parse(optionsJson as string)).toMatchObject({
      read_view: {
        source: {
          BranchView: {
            head: { values: { branch: [1, 6, 0, 100, 114, 97, 102, 116] } },
          },
        },
      },
    });
  });

  it.each([
    { type: "Integer", value: 0x80000000 },
    { type: "Integer", value: 1.5 },
    { type: "BigInt", value: Number.MAX_SAFE_INTEGER + 1 },
    { type: "BigInt", value: 1n << 63n },
  ] as const)("rejects invalid branch column value $type:$value", async (value) => {
    const runtime = makeFakeRuntime();
    runtime.query.mockResolvedValue([]);
    const client = JazzClient.connectWithRuntime(runtime as any, makeContext());

    await expect(
      client.query(JSON.stringify({ relation_ir: { table: "todos" } }), {
        branch: { head: { values: { workspace: value } } },
      }),
    ).rejects.toThrow(/branch (Integer|BigInt) values/);
    expect(runtime.query).not.toHaveBeenCalled();
  });

  it("supports raw reads scoped to the open transaction", async () => {
    const runtime = makeFakeRuntime();
    runtime.query.mockResolvedValue([{ id: "todo-transaction-query", values: [] }]);
    const client = JazzClient.connectWithRuntime(runtime as any, makeContext());
    const transactionId = client.beginTransaction("mergeable");

    client.insertInternal("todos", {}, undefined, undefined, undefined, transactionId);

    await expect(
      client.queryInternal(JSON.stringify({ relation_ir: { table: "todos" } }), {
        openTransactionId: transactionId,
      }),
    ).resolves.toEqual([{ id: "todo-transaction-query", values: [] }]);

    expect(runtime.query).toHaveBeenCalledTimes(1);
    const optionsJson = runtime.query.mock.calls[0][3];
    expect(JSON.parse(optionsJson as string)).toMatchObject({
      transaction_id: transactionId,
    });
  });
});

describe("JazzClient runtime transaction waits", () => {
  it.each(["handle", "result"])(
    "rejects edge waits before reaching the runtime (%s)",
    async (kind) => {
      const runtime = makeFakeRuntime();
      const client = JazzClient.connectWithRuntime(runtime as any, makeContext());
      const handle =
        kind === "handle"
          ? new WriteHandle("removed-edge" as TxId, client)
          : new WriteResult("value", "removed-edge" as TxId, client);
      const ready = vi.fn(async () => {});
      setWriteWaitReadiness(handle, ready);
      const options = { tier: "edge" } as unknown as { tier: "global" };
      await expect(handle.wait(options)).rejects.toThrow(TypeError);
      await expect(handle.wait(options)).rejects.toThrow('The "edge" write tier was removed');
      await expect(handle.wait(options)).rejects.toThrow(
        "The write was already applied: do not retry it.",
      );
      expect(ready).not.toHaveBeenCalled();
      expect(runtime.waitForTransaction).not.toHaveBeenCalled();
    },
  );

  it.each([false, true])(
    "registers a wait before readiness but gates completion (mapped=%s)",
    async (mapped) => {
      const runtime = makeFakeRuntime();
      const client = JazzClient.connectWithRuntime(runtime as any, makeContext());
      let becomeReady!: () => void;
      const ready = new Promise<void>((resolve) => {
        becomeReady = resolve;
      });
      const original = setWriteWaitReadiness(
        new WriteResult("result", "transaction-readiness" as TxId, client),
        () => ready,
      );
      const handle = mapped ? original.mapValue((value) => value.toUpperCase()) : original;
      const completed = vi.fn();
      const waiting = handle.wait({ tier: "global" }).then(completed);
      expect(runtime.waitForTransaction).toHaveBeenCalledWith(handle.txId, "global", {
        ready,
        signal: expect.any(AbortSignal),
      });
      await Promise.resolve();
      await Promise.resolve();
      expect(completed).not.toHaveBeenCalled();
      becomeReady();
      await waiting;
      expect(completed).toHaveBeenCalledWith(mapped ? "RESULT" : "result");
    },
  );

  it("preserves readiness failures after registering the wait", async () => {
    const runtime = makeFakeRuntime();
    const client = JazzClient.connectWithRuntime(runtime as any, makeContext());
    let failReadiness!: (error: Error) => void;
    const ready = new Promise<void>((_resolve, reject) => {
      failReadiness = reject;
    });
    const handle = setWriteWaitReadiness(
      new WriteResult("result", "transaction-readiness-failure" as TxId, client),
      () => ready,
    );
    const waiting = handle.wait({ tier: "global" });
    expect(runtime.waitForTransaction).toHaveBeenCalledOnce();
    const error = new Error("connection readiness failed");
    failReadiness(error);
    await expect(waiting).rejects.toBe(error);
  });

  it("delegates unsettled waits to the runtime", async () => {
    const runtime = makeFakeRuntime();
    runtime.waitForTransaction = vi.fn(async () => undefined);
    const client = JazzClient.connectWithRuntime(runtime as any, makeContext());

    await expect(
      client.waitForTransaction("transaction-runtime" as TxId, "global"),
    ).resolves.toBeUndefined();

    expect(runtime.waitForTransaction).toHaveBeenCalledWith("transaction-runtime", "global", {
      signal: expect.any(AbortSignal),
    });
  });

  it("waits for connected serializable transactions at the global tier", async () => {
    const runtime = makeFakeRuntime();
    const client = JazzClient.connectWithRuntime(runtime as any, makeContext());
    const handle = new SerializableWriteHandle("transaction-serializable" as TxId, client);

    await expect(handle.wait()).resolves.toBeUndefined();

    // The runtime receives the pending ID, so the wait's timeout also covers the commit.
    expect(runtime.waitForTransaction).toHaveBeenCalledWith(expect.any(Promise), "global", {
      signal: expect.any(AbortSignal),
    });
    await expect(runtime.waitForTransaction.mock.calls[0]![0]).resolves.toBe(
      "transaction-serializable",
    );
  });

  it("waits for local-only serializable transactions at the local tier", async () => {
    const runtime = makeFakeRuntime();
    const client = JazzClient.connectWithRuntime(runtime as any, {
      ...makeContext(),
      serverUrl: undefined,
    });
    const handle = new SerializableWriteHandle("transaction-serializable" as TxId, client);

    await expect(handle.wait()).resolves.toBeUndefined();

    // The runtime receives the pending ID, so the wait's timeout also covers the commit.
    expect(runtime.waitForTransaction).toHaveBeenCalledWith(expect.any(Promise), "local", {
      signal: expect.any(AbortSignal),
    });
    await expect(runtime.waitForTransaction.mock.calls[0]![0]).resolves.toBe(
      "transaction-serializable",
    );
  });

  it("surfaces runtime wait rejection as PersistedWriteRejectedError", async () => {
    const runtime = makeFakeRuntime();
    const txId = "transaction-runtime-rejected" as TxId;
    let rejectWait!: (error: unknown) => void;
    runtime.waitForTransaction = vi.fn(
      () =>
        new Promise<void>((_resolve, reject) => {
          rejectWait = reject;
        }),
    );
    const client = JazzClient.connectWithRuntime(runtime as any, makeContext());

    const waitPromise = client.waitForTransaction(txId, "global");
    await Promise.resolve();

    rejectWait({
      kind: "rejected",
      transactionId: txId,
      code: "permission_denied",
      reason: "write rejected by policy",
    });

    await expect(waitPromise).rejects.toMatchObject({
      name: "PersistedWriteRejectedError",
      transactionId: txId,
      message: `Persisted transaction ${txId} was rejected (permission_denied): write rejected by policy`,
    });
  });
});

describe("JazzClient mutation error handling", () => {
  function makeRejectedTransactionRecord(transactionId: TxId) {
    return {
      transactionId,
      kind: "mergeable" as const,
      sealed: true,
      latestSettlement: {
        kind: "rejected" as const,
        transactionId,
        code: "permission_denied",
        reason: "write rejected by policy",
      },
    };
  }

  it("forwards pushed runtime mutation errors to the registered listener", () => {
    const runtime = makeFakeRuntime();
    const client = JazzClient.connectWithRuntime(runtime as any, makeContext());
    const listener = vi.fn();
    client.onMutationError(listener);
    const txId = "batch-rejected" as TxId;
    const event: MutationErrorEvent = {
      code: "permission_denied",
      reason: "write rejected by policy",
      transaction: makeRejectedTransactionRecord(txId),
    };

    runtime.emitMutationError(event);

    expect(listener).toHaveBeenCalledWith(event);
  });

  it("logs pushed mutation errors when no application listener replaces the fallback", () => {
    const runtime = makeFakeRuntime();
    const consoleError = vi.spyOn(console, "error").mockImplementation(() => {});
    JazzClient.connectWithRuntime(runtime as any, makeContext());
    const txId = "batch-unhandled" as TxId;
    const event: MutationErrorEvent = {
      code: "permission_denied",
      reason: "write rejected by policy",
      transaction: makeRejectedTransactionRecord(txId),
    };

    runtime.emitMutationError(event);

    expect(consoleError).toHaveBeenCalledWith("Unhandled Jazz mutation error", event);
  });
});

it("rejects the removed edge read tier instead of silently choosing a local read", () => {
  const legacy = "edge" as never;
  expect(() => resolveEffectiveQueryExecutionOptions({}, { tier: legacy })).toThrow(
    'The "edge" tier was removed',
  );
  expect(() => publicQueryExecutionOptions({ tier: legacy })).toThrow(
    'The "edge" tier was removed',
  );
});

describe("JazzClient server demand (needsServer / onServerDemand)", () => {
  it("counts a remote read until it ends, once, and announces it as it starts", () => {
    const client = JazzClient.connectWithRuntime(makeFakeRuntime() as any, makeContext());
    const demanded = vi.fn();
    client.onServerDemand(demanded);
    expect(client.needsServer()).toBe(false);

    const first = client.readingFromServer();
    expect(demanded).toHaveBeenCalledOnce();
    const second = client.readingFromServer();
    expect(client.needsServer()).toBe(true);

    first();
    first(); // ending twice changes nothing
    expect(client.needsServer()).toBe(true);
    second();
    expect(client.needsServer()).toBe(false);
  });

  it("counts a live subscription until it is released", () => {
    const runtime = makeFakeRuntime();
    runtime.createSubscription.mockReturnValue(7);
    const client = JazzClient.connectWithRuntime(runtime as any, makeContext());
    const demanded = vi.fn();
    client.onServerDemand(demanded);

    const id = client.subscribe('{"table":"todos"}', () => undefined);
    expect(demanded).toHaveBeenCalled();
    expect(client.needsServer()).toBe(true);

    client.unsubscribe(id);
    expect(client.needsServer()).toBe(false);
  });

  it("counts writes the runtime says the server hasn't decided yet", () => {
    const runtime = makeFakeRuntime() as ReturnType<typeof makeFakeRuntime> & {
      uploadStatus?: () => { pending: number };
    };
    let pending = 1;
    runtime.uploadStatus = () => ({ pending });
    const client = JazzClient.connectWithRuntime(runtime as any, makeContext());
    expect(client.needsServer()).toBe(true);
    pending = 0;
    expect(client.needsServer()).toBe(false);
  });

  it("keeps announcing to other listeners when one throws, and stops after unsubscribe", () => {
    const client = JazzClient.connectWithRuntime(makeFakeRuntime() as any, makeContext());
    const consoleError = vi.spyOn(console, "error").mockImplementation(() => {});
    const failing = vi.fn(() => {
      throw new Error("listener failed");
    });
    const other = vi.fn();
    const stopFailing = client.onServerDemand(failing);
    client.onServerDemand(other);

    client.readingFromServer()();
    expect(other).toHaveBeenCalledOnce();
    expect(consoleError).toHaveBeenCalledOnce();

    stopFailing();
    client.readingFromServer()();
    expect(failing).toHaveBeenCalledOnce();
    expect(other).toHaveBeenCalledTimes(2);
    consoleError.mockRestore();
  });
});

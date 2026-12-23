declare module "jazz-wasm" {
  export default function init(input?: unknown): Promise<void>;
  export function initSync(input?: unknown): void;
  export function validateSchema(schema: Uint8Array): void;
  export function nativeArtifactFingerprint(): string;
  export function setJsonSchemaValidator(
    compile: (schemaJson: string) => (instanceJson: string) => string | undefined,
  ): void;
  export function setTraceEntryCollectionEnabled(enabled: boolean): void;
  export function drainTraceEntries(): unknown[];
  export function subscribeTraceEntries(callback: () => void): () => void;
  export function generateId(): string;
  export function captureTextAnchor(
    text: string,
    version: number | undefined,
    position: number,
    side: unknown,
  ): unknown;
  export function resolveTextAnchor(anchor: unknown, text: string, version?: number): unknown;
  export function captureTextRange(
    text: string,
    version: number | undefined,
    start: number,
    end: number,
  ): unknown;
  export function resolveTextRange(range: unknown, text: string, version?: number): unknown;
  export function currentTimestamp(): bigint;
  export function deriveUserId(seedB64: string): string;
  export function mintLocalFirstToken(
    seedB64: string,
    audience: string,
    ttlSeconds: number,
    nowSeconds: bigint,
  ): string;
  export function mintAnonymousToken(
    seedB64: string,
    audience: string,
    ttlSeconds: number,
    nowSeconds: bigint,
  ): string;

  type PendingNativeOperation<T> = {
    poll(): T | undefined;
    cancel(): void;
    setWake(callback: () => void): void;
  };
  /** The end-to-end encryption runtime of an app, over the page's private store. */
  export class EncryptionRuntime {
    static fromBindings(
      bindings: string,
      appId: string,
      environment: string,
      accountId: string,
      deviceAccountSecret?: string | null,
    ): EncryptionRuntime;
    setAddCreatorAsMember(enabled: boolean): void;
    ready(): Promise<string>;
    setStoreWake(callback: ((wake: string) => void) | null): void;
    takeStoreRequests(): string[];
    replyStore(id: string, ok: boolean, payload: string): boolean;
    takeStoreRequestsWithBytes(): (string | Uint8Array | null)[];
    replyStoreWithBytes(id: string, ok: boolean, payload: string, bytes: Uint8Array[]): boolean;
  }

  export class PendingNativeRead {
    poll(): Uint8Array | null;
    cancel(): void;
  }
  /** The core's upstream link machine, stepped with JSON documents. */
  export class UpstreamLink {
    constructor(seed: number);
    handle(nowMs: number, input: string): string;
  }
  export class WasmPermissionAdviceRequest {
    readonly promise: Promise<"allowed" | "denied" | "unknown">;
    cancel(): void;
  }

  export class WasmWrite {
    readonly txId: string;
    readonly payload: Uint8Array;
    readonly rowId: Uint8Array;
    writeState(): unknown;
    wait(tier: string, observeOnly?: boolean): Promise<void>;
    close(): boolean;
  }

  export class StreamingMutation {
    push(chunk: Uint8Array): Promise<void>;
    finish(): Promise<WasmWrite>;
    abort(): Promise<boolean>;
  }

  export class WasmTransport {
    sendWireFrame(frame: Uint8Array): void;
    recvWireFrames(): Uint8Array[];
    routeAuxiliaryWireFrame(frame: Uint8Array): Promise<Uint8Array | undefined>;
    recvAuxiliaryWireFrames(maxFrames?: number, maxBytes?: number): Uint8Array[];
    auxiliaryReceiveTimeoutMs(): number | undefined;
    expireAuxiliaryReceive(): void;
    auxiliaryOutboundReady(): Promise<void>;
    tick(): Promise<number>;
    updateAuthenticatedClaims(claims: Record<string, unknown>): Promise<void>;
    /** Why the core dropped this upstream link on its own, or `null`. */
    upstreamRefusal(): (Error & { code: string }) | null;
    close(): boolean;
  }

  export type WriteOptions = {
    author?: Uint8Array;
    attribution?: Uint8Array;
    updatedAtMs?: number;
  };

  export type InsertOptions = WriteOptions & {
    rowId?: Uint8Array;
    branch?: unknown;
    addCreatorAsMember?: boolean;
  };

  export type UpdateOptions = WriteOptions & {
    head?: unknown;
    base?: unknown;
  };

  export type UpsertOptions = UpdateOptions;

  export type DeleteOptions = UpdateOptions;
  export type RestoreOptions = WriteOptions & {
    branch?: unknown;
  };

  export class WasmDb {
    static openMemory(schema: Uint8Array, config: Uint8Array): WasmDb;
    /** Explicit trusted-backend ABI; raw open config cannot select SYSTEM. */
    static openMemoryAsBackend(schema: Uint8Array, config: Uint8Array): WasmDb;
    static openMemoryWithSelfSignedProof(
      schema: Uint8Array,
      config: Uint8Array,
      token: string,
      appId: string,
      claimedAuthor: string,
      founding?: string,
      /** The account's published composite key, for a composite token. */
      publishedKey?: Uint8Array,
    ): WasmDb;
    /**
     * Host-only relay open; `database` is the physical database name admitted by broker
     * ownership admission. `pageStore` may carry `{ backend?: "indexeddb", path?: string }`
     * to name the IndexedDB-backed SQLite file (named after `database` by default).
     */
    static openBrowser(
      pageStore: unknown,
      schema: Uint8Array,
      config: Uint8Array,
      database: string,
    ): Promise<WasmDb>;
    static openBrowserWithSelfSignedProof(
      pageStore: unknown,
      schema: Uint8Array,
      config: Uint8Array,
      token: string,
      appId: string,
      claimedAuthor: string,
      database: string,
      founding?: string,
    ): Promise<WasmDb>;
    /**
     * Host-only relay open for an app that declares encryption: the worker holds and relays
     * sealed rows with keyless hooks built from the app's compiled bindings, and holds no keys.
     */
    static openBrowserKeyless(
      pageStore: unknown,
      schema: Uint8Array,
      config: Uint8Array,
      database: string,
      bindings: string,
      appId: string,
      environment: string,
      proof?: { token: string; claimedAuthor: string; appId: string; founding?: string } | null,
    ): Promise<WasmDb>;
    /** An encrypted app's in-memory database with its runtime installed. */
    static openMemoryEncrypted(
      schema: Uint8Array,
      config: Uint8Array,
      runtime: EncryptionRuntime,
      proof?: { token: string; claimedAuthor: string; appId?: string; founding?: string } | null,
    ): WasmDb;
    encryptionCall(op: string, args?: unknown): Promise<string>;
    takeEncryptionReports(): string[];
    encryptionState(): string;
    encryptionUseSpace(table: string, id: string, open: boolean): void;
    encryptionSpaces(): string;
    encryptionSetOnline(online: boolean): void;
    setLargeValueStagingPolicy(
      incomingBytesPerWindow: number,
      windowMs: number,
      maxAgeMs?: number | null,
    ): void;
    evictExpiredStagedLargeValues(): Promise<number>;
    beginStreamingMutation(
      table: string,
      rowId: Uint8Array,
      cells: Uint8Array,
      column: string,
      mutation?: "insert" | "update" | "upsert",
      author?: Uint8Array,
      attribution?: Uint8Array,
      updatedAtMs?: number,
      head?: unknown,
      base?: unknown,
      transaction?: string,
      addCreatorAsMember?: boolean,
    ): StreamingMutation;
    /** Delete a durable browser store; no database may have it open. */
    static destroyBrowserStorage(storage: unknown, database: string): Promise<void>;
    /** Resolves once every commit so far is in the browser store's backing storage. */
    flush(): Promise<void>;

    registerSchema(schema: Uint8Array, migrations?: Uint8Array): WasmDb;
    /** Admit another build of the app that differs only in indexes into this open store. */
    admitSiblingBuild(schema: Uint8Array, migrations?: Uint8Array | null): void;
    captureSnapshot(): Uint8Array | PendingNativeRead;
    beginTransaction(
      openTransactionId: string,
      kind: string,
      author?: Uint8Array | null,
      attribution?: Uint8Array | null,
    ): void;
    commitTransaction(openTransactionId: string, kind?: string | null): WasmWrite;
    rollbackTransaction(openTransactionId: string): void;

    all(
      query: Uint8Array,
      opts: unknown,
      openTransactionId?: string,
      author?: Uint8Array,
      claims?: Record<string, unknown>,
    ): Uint8Array | PendingNativeRead;
    subscribe(
      query: Uint8Array,
      opts: unknown,
      author?: Uint8Array,
      claims?: Record<string, unknown>,
    ): ReadableStream<unknown> | PendingNativeOperation<ReadableStream<unknown>>;

    insert(table: string, cells: Uint8Array, options?: InsertOptions): WasmWrite;
    insertInTransaction(
      openTransactionId: string,
      table: string,
      cells: Uint8Array,
      options?: InsertOptions,
    ): Uint8Array;
    canInsert(table: string, cells: Uint8Array): "allowed" | "denied" | "unknown";
    requestInsertPermissionAdvice(table: string, cells: Uint8Array): WasmPermissionAdviceRequest;
    requestReadPermissionAdvice(table: string, rowId: Uint8Array): WasmPermissionAdviceRequest;
    update(table: string, rowId: Uint8Array, patch: Uint8Array, options?: UpdateOptions): WasmWrite;
    updateInTransaction(
      openTransactionId: string,
      table: string,
      rowId: Uint8Array,
      patch: Uint8Array,
      options?: UpdateOptions,
    ): void;
    updateLargeValues(
      table: string,
      rowId: Uint8Array,
      patch: Uint8Array,
      descriptors: unknown,
      updatedAtMs?: number | null,
    ): WasmWrite;
    updateLargeValuesInTransaction(
      openTransactionId: string,
      table: string,
      rowId: Uint8Array,
      patch: Uint8Array,
      descriptors: unknown,
      updatedAtMs?: number | null,
    ): void;
    updateLargeValuesWithOptions(
      table: string,
      rowId: Uint8Array,
      patch: Uint8Array,
      descriptors: unknown,
      options?: { head?: unknown; base?: unknown; updatedAtMs?: number },
    ): WasmWrite;
    updateLargeValuesInTransactionWithOptions(
      openTransactionId: string,
      table: string,
      rowId: Uint8Array,
      patch: Uint8Array,
      descriptors: unknown,
      options?: { head?: unknown; base?: unknown; updatedAtMs?: number },
    ): void;
    requestUpdatePermissionAdvice(
      table: string,
      rowId: Uint8Array,
      patch: Uint8Array,
    ): WasmPermissionAdviceRequest;
    requestDeletePermissionAdvice(table: string, rowId: Uint8Array): WasmPermissionAdviceRequest;
    upsert(table: string, rowId: Uint8Array, cells: Uint8Array, options?: UpsertOptions): WasmWrite;
    upsertInTransaction(
      openTransactionId: string,
      table: string,
      rowId: Uint8Array,
      cells: Uint8Array,
      options?: UpsertOptions,
    ): void;
    delete(table: string, rowId: Uint8Array, options?: DeleteOptions): WasmWrite;
    deleteInTransaction(
      openTransactionId: string,
      table: string,
      rowId: Uint8Array,
      options?: DeleteOptions,
    ): void;
    restore(
      table: string,
      rowId: Uint8Array,
      cells: Uint8Array,
      options?: RestoreOptions,
    ): WasmWrite;
    restoreInTransaction(
      openTransactionId: string,
      table: string,
      rowId: Uint8Array,
      cells: Uint8Array,
      options?: RestoreOptions,
    ): void;
    setTickScheduler(
      callback: (urgency: "immediate" | "deferred" | `after:${number}`) => void,
    ): void;
    onMutationError(callback: (event: any) => void): void;
    onStorageFailure(callback: (message: string | null) => void): void;
    tick(): Promise<void>;
    setNonDurableClient(): void;
    /** This store's uploads; see `UploadStatus` in runtime/sync-status.ts. */
    uploadStatus(): import("../runtime/sync-status.js").UploadStatus;
    pendingUploadRows(table: string): string[];
    /** @internal See `NativeDb.writeNeedsRow`. */
    writeNeedsRow(
      openTransactionId: string | undefined,
      kind: string,
      table: string,
      rowId: Uint8Array,
      columns: string[],
      options?: DeleteOptions,
    ): boolean;
    /** @internal Foreground node-lease handoff only. */
    foregroundTxTimeHighWater(): Promise<bigint>;
    /** @internal Foreground node-lease bootstrap only. */
    seedForegroundTxTimeHighWater(highWater: bigint): void;
    /** Exact wire features compiled into this WASM artifact. */
    wireFeatures(): number;
    createUpstreamLink(seed: number): UpstreamLink;
    close(): Promise<boolean>;
    setSessionClaims(claims: Record<string, unknown> | null): void | Promise<void>;
    /** `features`: what the carrier negotiated, when it has no session context to pass. */
    connectUpstream(features?: number): Promise<WasmTransport>;
    connectUpstreamWithSession(
      protocolVersion: number,
      features: number,
      remoteNode: Uint8Array,
      remoteEpoch: bigint,
      localNode: Uint8Array,
      localEpoch: bigint,
    ): Promise<WasmTransport>;
    acceptSubscriber(
      identity: Uint8Array,
      claims: Record<string, unknown>,
      localEpoch?: bigint,
    ): Promise<WasmTransport>;
    acceptSubscriberWithSelfSignedProof(
      claims: Record<string, unknown>,
      token: string,
      appId: string,
      claimedAuthor: string,
      localEpoch?: bigint,
      founding?: string,
    ): Promise<WasmTransport>;
  }
}

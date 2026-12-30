// Everything `jazz-tools/backend` exports, on whichever engine its entry
// installed: index.ts (Node, jazz-napi) or workerd.ts (Cloudflare, jazz-wasm).
export {
  createJazzClient,
  type BackendClientCloseOptions,
  type BackendClientSession,
  type JazzClientConfig,
  type HostedClientConfig,
  type JazzClient,
  type UserContext,
} from "./create-jazz-session.js";
export {
  type BackendQuerySchemaSource,
  type BackendSchemaInput,
  type BackendSchemaSource,
} from "./create-jazz-context.js";
export { isRequestAuthenticationError, RequestAuthenticationError } from "./request-auth.js";
export { isNoJazzAccountError, NoJazzAccountError } from "./no-account-error.js";
export {
  isUserConnectionLimitError,
  UserConnectionLimitError,
  type UserConnectionOptions,
} from "./user-connections.js";
export { CoreRedirectError } from "./core-transport.js";
export type { WasmSchema } from "../drivers/types.js";
export type { PublicSession } from "../runtime/context.js";
export { Db, type QueryBuilder, type QueryOptions, type TableProxy } from "../runtime/db.js";
export {
  type SnapshotRef,
  parseSnapshotRef,
  serializeSnapshotRef,
  SnapshotRefFormatError,
  UnsupportedSnapshotError,
} from "../runtime/snapshot-ref.js";
export { trustWorkload, type BackendClientTrust } from "./backend-clients.js";
export { fromJWT, type FromJWTOptions } from "./from-jwt.js";
export {
  createJazz,
  type CreateJazzOptions,
  type Jazz,
  type JazzUser,
  type DeviceAccountsAnswer,
  type DeviceAccountsOption,
  type HistoryTruncation,
  type RowErasure,
  acceptDeviceAccounts,
  type WsLikeSocket,
  type InspectEvent,
  type InspectGrant,
  type InspectHook,
  type InspectorOptions,
  type ClassicalKeys,
  type DeviceAccountKeyCounts,
  type EncryptionKeyCounts,
} from "./create-jazz.js";
export { memory, sqlite } from "./native-provider.js";
export type { ReadWorkers } from "./read-workers.js";
export { remote, type BackendCredential } from "./remote-provider.js";
export { files, s3, type BlobStore, type S3BlobStore } from "./blobs.js";
export type {
  JazzProvider,
  JazzWebSocketUpgrade,
  JazzCore,
  JazzCoreTransport,
  JazzCoreOpenContext,
  JazzStore,
  CoreSocket,
  BackendAccess,
} from "./core-provider.js";
export type { CoreTransport } from "./core-transport.js";

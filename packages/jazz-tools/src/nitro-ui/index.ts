/**
 * Jazz for NitroUI apps (native iOS and Android with React on Hermes).
 *
 * The same API as `jazz-tools/expo`: `<JazzProvider>`, `useAll`/`useOne` with
 * durability tiers and Suspense, and `db` for writes. Data lives in Jazz's
 * native relay, installed by the `jazz-nitro-ui` module.
 */
export * from "../accounts/exports.js";

export { createJazzClient, startJazzClient, type JazzClientConfig } from "./create-jazz-session.js";
export type {
  JazzSession,
  JazzSessionSnapshot,
  JazzSessionErrorViewProps,
  JazzSessionOperation,
  JazzUser,
} from "../session/jazz-session.js";
export {
  useJazzSession,
  type UseJazzSessionResult,
  type JazzSessionViewProps,
} from "../react-core/session.js";

export {
  JazzProvider,
  type JazzProviderProps,
  JazzClientProvider,
  type JazzClientProviderProps,
  useDb,
  useJazzClient,
} from "./provider.js";
export type { JazzClient } from "./create-jazz-client.js";
export { NativeRelayVersionMismatchError } from "../react-native/errors.js";
export {
  useAll,
  useAllSuspense,
  type UseAllResult,
  type UseAllSuspenseResult,
} from "../react-core/use-all.js";
export {
  useOne,
  useOneSuspense,
  type UseOneResult,
  type UseOneSuspenseResult,
} from "../react-core/use-one.js";
export {
  unreadableRows,
  type UnreadableCode,
  type UnreadableRow,
} from "../encryption/unreadable.js";
export { useSyncStatus } from "../react-core/use-sync-status.js";
export type { LinkStatus, SyncStatus } from "../runtime/sync-status.js";
export type { QueryOptions } from "../runtime/index.js";
export {
  UnsupportedStorageCodecsError,
  isUnsupportedStorageCodecsError,
} from "../runtime/unsupported-storage-codecs-error.js";

export {
  memoryPrivateStore,
  PrivateStoreConflictError,
  PrivateStoreWipedError,
  EncryptionError,
  KeyDeliveryPendingError,
  EncryptionNotDeclaredError,
  EncryptionStoreRequiredError,
} from "../encryption/index.js";
export type {
  DeliveryOutcome,
  PendingKeyDelivery,
  Encryption,
  EncryptionReport,
  MergeResolutionMetrics,
  WaitingWrite,
  PrivateStore,
  StoredDocument,
} from "../encryption/index.js";

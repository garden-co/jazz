export {
  SECRET_PREFIX,
  SecretFormatError,
  formatSecret,
  generateSecret,
  parseSecret,
  secretStorageKey,
} from "./secret.js";
export {
  LOCAL_FIRST_ISSUER,
  LocalFirstTokenError,
  identityOf,
  normalizeAudience,
  signChallenge,
  signToken,
  verifyChallenge,
  verifyToken,
} from "./identity.js";
export type { LocalFirstIdentity, SignTokenOptions, VerifyTokenOptions } from "./identity.js";
export { createSecretStore } from "./store.js";
export type { SecretState, SecretStorage, SecretStore, SecretStoreOptions } from "./store.js";
export {
  COMPOSITE_MECHANISM,
  COMPOSITE_MECHANISM_VERSION,
  COMPOSITE_PROOF_MECHANISM,
  compositePublicKeyOf,
  signCompositeChallenge,
  signCompositeToken,
  signKeyPublication,
  tokenMechanism,
  verifyCompositeChallenge,
  verifyCompositeToken,
} from "./composite.js";
export type { DeviceAccountKeyPublication, SignCompositeTokenOptions } from "./composite.js";

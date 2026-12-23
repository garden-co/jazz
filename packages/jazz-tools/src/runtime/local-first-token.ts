import { SECRET_PREFIX, verifyToken } from "../local-first-auth/index.js";
import { mintSignInToken } from "./local-first-sign-in.js";
import {
  COMPOSITE_PROOF_MECHANISM,
  tokenMechanism,
  verifyCompositeToken,
} from "../local-first-auth/composite.js";

/**
 * Local-first tokens for Jazz, minted and verified by
 * the self-contained `src/local-first-auth` module instead of the native runtimes. The audience is
 * the raw app ID; the package normalizes it exactly as the Rust core does (any
 * UUID form parsed, other names as a UUIDv5), so these tokens are
 * byte-identical to the ones the native runtimes used to mint.
 */
export function mintLocalFirstTokenFromSeed(
  seed: string,
  appId: string,
  ttlSeconds: number,
  nowSeconds?: number,
): string {
  // The composite kind once the identity published its key (see `local-first-sign-in`).
  return mintSignInToken(`${SECRET_PREFIX}${seed}`, {
    audience: appId,
    ttlSeconds,
    ...(nowSeconds === undefined ? {} : { now: nowSeconds }),
  });
}

/**
 * The subject proven by a local-first token for `appId`; throws if it proves
 * none. A composite token is checked against `publishedKey`, the key its
 * account published; without one it is refused (`unknown key`), never read
 * as Ed25519.
 */
export function verifyLocalFirstToken(
  token: string,
  appId: string,
  publishedKey?: Uint8Array | null,
): string {
  if (tokenMechanism(token) === COMPOSITE_PROOF_MECHANISM)
    return verifyCompositeToken(token, publishedKey ?? null, { audience: appId }).subject;
  return verifyToken(token, { audience: appId }).subject;
}

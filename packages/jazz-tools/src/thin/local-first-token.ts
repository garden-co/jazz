import { mintSignInToken, signsInWithComposite } from "../runtime/local-first-sign-in.js";
import { AUTH_SECRET_PREFIX } from "../runtime/auth-secret-codec.js";
import {
  LOCAL_FIRST_ISSUER,
  mintSelfSignedToken,
  type SelfSignedTokenOptions,
} from "./self-signed-token.js";

/**
 * A thin client's device-account token: Ed25519 from the small JS minter,
 * or the composite kind once the identity published its key.
 */
export function mintThinLocalFirstToken(options: SelfSignedTokenOptions): string {
  const secret = `${AUTH_SECRET_PREFIX}${options.secret}`;
  if (!signsInWithComposite(secret, options.audience))
    return mintSelfSignedToken(LOCAL_FIRST_ISSUER, options);
  return mintSignInToken(secret, {
    audience: options.audience,
    ttlSeconds: options.ttlSeconds,
    now: Number(options.nowSeconds),
  });
}

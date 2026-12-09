// The self-signed proof a device-account or anonymous client presents when it
// opens. On its own, outside default-runtime-source, because the Node backend
// (backend/create-jazz-session) needs it too: importing it from there pulled
// the browser runtime (the wasm loader and the SharedWorker bundle, with both
// wasm builds) into every server function that imports `jazz-tools/backend`.
import { canonicalAuthorSubject } from "./author-id.js";
import { clientScope } from "./client-scope.js";
import {
  ANONYMOUS_JWT_ISSUER,
  LOCAL_FIRST_JWT_ISSUER,
  type resolveClientInternalSessionSync,
} from "./client-session.js";
import type { DbConfig } from "./db.js";
import type { NativeSelfSignedClientProof } from "./native-runtime/native-codec.js";
import { authorTokenFor } from "./local-first-sign-in.js";

export function selfSignedClientProofFromConfig(
  config: DbConfig,
  session: ReturnType<typeof resolveClientInternalSessionSync>,
): NativeSelfSignedClientProof | undefined {
  if (
    !session ||
    !config.jwtToken ||
    (session.issuer !== LOCAL_FIRST_JWT_ISSUER && session.issuer !== ANONYMOUS_JWT_ISSUER)
  ) {
    return undefined;
  }
  return {
    // Always Ed25519: this runtime has no registry to find a published key in.
    token: authorTokenFor(config.jwtToken),
    appId: clientScope(config),
    claimedAuthor: canonicalAuthorSubject(session.issuer, session.user_id, session.account_id),
    ...(config.localFirstFounding ? { founding: config.localFirstFounding } : {}),
  };
}

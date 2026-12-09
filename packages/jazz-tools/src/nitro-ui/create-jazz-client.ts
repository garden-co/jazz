import { clientScope } from "../runtime/client-scope.js";
import { trackPromise } from "../subscriptions-orchestrator.js";
import { createObservedJazzClient, type JazzClient } from "../observed-jazz-client.js";
import { createDb, type DbConfig } from "./create-db.js";

export type { JazzClient };
export type OpenJazzClientConfig = DbConfig;

async function createJazzClientInternal(config: OpenJazzClientConfig): Promise<JazzClient> {
  return createObservedJazzClient(await createDb(config), clientScope(config));
}

export function openJazzClient(config: OpenJazzClientConfig): Promise<JazzClient> {
  return trackPromise(createJazzClientInternal(config));
}

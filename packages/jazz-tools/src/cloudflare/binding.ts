import { workerdTransport, type CoreFetch, type CoreTransport } from "../backend/core-transport.js";

/** A Durable Object namespace binding, or a stub/service binding (anything with `fetch`). */
export type CoreBinding =
  | { idFromName(name: string): unknown; get(id: unknown): CoreStub }
  | CoreStub;

/** The app's core object through its binding: `fetch`, and its RPC methods when it has them. */
type CoreStub = { fetch: CoreFetch; coreCredential?(): Promise<string> };

/** The name `routeJazzRequest` (jazz-wasm's Durable Object host) gives the app's one object. */
const CORE_OBJECT_NAME = "jazz";

/** The origin requests through a binding carry; the object serves its one app whatever it is. */
export const BINDING_ORIGIN = "https://jazz-core.internal";

/** A core in a Durable Object of this Worker, through its binding. */
function coreStub(binding: CoreBinding): CoreStub {
  return "idFromName" in binding ? binding.get(binding.idFromName(CORE_OBJECT_NAME)) : binding;
}

/**
 * The core's secret, from the object itself (`JazzCore.coreCredential`, an
 * RPC method only a binding reaches): `JAZZ_CORE_SECRET`, or the one it made
 * on its first start.
 */
export async function bindingCredential(binding: CoreBinding): Promise<string> {
  const stub = coreStub(binding);
  const missing =
    "durableObjects(): the binding's object hands out no core secret (a service binding, or a JazzCore from an older jazz-tools): pass secret: env.JAZZ_CORE_SECRET";
  // A Durable Object stub answers every method name; one the class lacks
  // rejects when called.
  if (typeof stub.coreCredential !== "function") throw new Error(missing);
  let secret: unknown;
  try {
    secret = await stub.coreCredential();
  } catch (error) {
    throw new Error(missing, { cause: error });
  }
  if (typeof secret !== "string" || secret.length < 32) {
    throw new Error("durableObjects(): the core object handed out no core secret");
  }
  return secret;
}

export function bindingTransport(binding: CoreBinding): CoreTransport {
  // A stub per call: in a Worker, every request is its own, and a stub one
  // request got must not carry another's I/O.
  return workerdTransport((input, init) => coreStub(binding).fetch(input, init));
}

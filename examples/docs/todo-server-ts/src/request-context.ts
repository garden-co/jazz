import type { BackendClientSession, Jazz } from "jazz-tools/backend";
import { app as schemaApp } from "../jazz.generated.js";

declare const jazz: Jazz;
// createJazzClient({ app, permissions, jazz, driver: { type: "memory" } })
declare const client: BackendClientSession;

function signedOut(): Response {
  return Response.json({ error: "Sign in first" }, { status: 401 });
}

function queryError(): Response {
  return Response.json({ error: "Failed to query todos" }, { status: 500 });
}

// #region backend-request-handler-ts
export async function listTodosForRequester(request: Request): Promise<Response> {
  try {
    const session = await jazz.sessionFor(request);
    if (!session) return signedOut();
    const requester = await client.forUser(session);
    const rows = await requester.all(schemaApp.todos.where({ done: true }));
    return Response.json(rows);
  } catch {
    return queryError();
  }
}
// #endregion backend-request-handler-ts

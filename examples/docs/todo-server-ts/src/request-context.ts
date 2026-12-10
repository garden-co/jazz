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

// #region permissions-simple-ts
export async function listTodosWithSimplePolicy(request: Request): Promise<Response> {
  try {
    const session = await jazz.sessionFor(request);
    if (!session) return signedOut();
    const requester = await client.forUser(session);
    const rows = await requester.all(schemaApp.todos.where({ done: false }));
    return Response.json(rows);
  } catch {
    return queryError();
  }
}
// #endregion permissions-simple-ts

// #region permissions-inherits-ts
export async function listTodosWithInheritedPolicy(
  request: Request,
  projectId: string,
): Promise<Response> {
  try {
    const session = await jazz.sessionFor(request);
    if (!session) return signedOut();
    const requester = await client.forUser(session);
    const rows = await requester.all(schemaApp.todos.where({ projectId }));
    return Response.json(rows);
  } catch {
    return queryError();
  }
}
// #endregion permissions-inherits-ts

// #region backend-attribution-ts
export async function createAttributedHandles(request: Request) {
  const session = await jazz.sessionFor(request);
  if (!session) throw new Error("Sign in first");
  return {
    backendDb: client.db,
    requesterDb: await client.forUser(session),
    attributedRequestDb: client.withAttribution(session),
  };
}
// #endregion backend-attribution-ts

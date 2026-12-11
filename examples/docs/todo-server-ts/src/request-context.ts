import type { Jazz } from "jazz-tools/backend";
import { app as schemaApp } from "../jazz.generated.js";

declare const jazz: Jazz;

function queryError(): Response {
  return Response.json({ error: "Failed to query todos" }, { status: 500 });
}

// #region backend-request-handler-ts
export async function listTodosForRequester(request: Request): Promise<Response> {
  try {
    const requester = await jazz.forReqUser(request);
    const rows = await requester.all(schemaApp.todos.where({ done: true }));
    return Response.json(rows);
  } catch {
    return queryError();
  }
}
// #endregion backend-request-handler-ts

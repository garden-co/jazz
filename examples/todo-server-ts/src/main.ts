/**
 * Todo Server - TypeScript implementation using Jazz.
 *
 * This demonstrates how to use Jazz with Express to build a simple REST API.
 */

import express, { Request, Response, NextFunction } from "express";
import type { Application } from "express";
import type { Server } from "node:http";
import { join } from "node:path";
import {
  createJazz,
  createJazzClient,
  fromJWT,
  isNoJazzAccountError,
  memory,
  remote,
  files,
  sqlite,
  type Db,
  type JazzStore,
} from "jazz-tools/backend";
import { app as schemaApp } from "../jazz.generated.js";
import permissions from "../jazz.permissions.json" with { type: "json" };
// ============================================================================
// Types
// ============================================================================

export interface Todo {
  id: string;
  title: string;
  done: boolean;
  description?: string;
  owner_id: string;
}

interface CreateTodoRequest {
  title: string;
  description?: string;
}

interface UpdateTodoRequest {
  title?: string;
  done?: boolean;
  description?: string;
}

export interface TodoServer {
  app: Application;
  db: Db;
  shutdown: () => Promise<void>;
}

export interface RunningServer extends TodoServer {
  server: Server;
  port: number;
  baseUrl: string;
}

export interface TodoServerOptions {
  /**
   * The JWKS endpoint of the identity provider whose JWTs this API accepts.
   * Defaults to `JAZZ_JWKS_URL`.
   */
  jwksUrl?: string;
  /** The `iss` of the JWTs this API accepts. Defaults to `JAZZ_JWT_ISSUER`. */
  jwtIssuer?: string;
  /**
   * The `aud` that names this API. Defaults to `JAZZ_JWT_AUDIENCE`; without
   * one, the issuer must be this API's alone.
   */
  jwtAudience?: string;
  /**
   * A Jazz core elsewhere (Jazz Cloud, or a sync server you run) to keep the
   * data in, instead of `storage`. Defaults to `JAZZ_SERVER_URL`; needs
   * `appId` and `adminSecret` too.
   */
  serverUrl?: string;
  appId?: string;
  adminSecret?: string;
}
interface ServerLifecycle {
  draining: boolean;
  beginDrain: () => void;
}

const serverLifecycles = new WeakMap<Application, ServerLifecycle>();
const stopPromises = new WeakMap<Server, Promise<void>>();

export type TodoServerStorage = { type: "persistent"; dataPath: string } | { type: "memory" };

// ============================================================================
// Helpers
// ============================================================================

/** The parts of an Express request `authenticate` reads, as a fetch Request. */
function toRequest(req: Request): globalThis.Request {
  const headers = new Headers();
  for (const [name, value] of Object.entries(req.headers)) {
    for (const item of [value ?? []].flat()) headers.append(name, item);
  }
  return new globalThis.Request(`http://${req.headers.host ?? "localhost"}${req.originalUrl}`, {
    headers,
  });
}

/**
 * Create a todo server.
 *
 * @param storage Explicit persistent path or in-memory storage selector.
 * @returns TodoServer with the Express app, administrative database handle, and lifecycle functions
 */
export async function createServer(
  storage: TodoServerStorage,
  options: TodoServerOptions = {},
): Promise<TodoServer> {
  const serverUrl = options.serverUrl ?? process.env.JAZZ_SERVER_URL;
  const jwksUrl = options.jwksUrl ?? process.env.JAZZ_JWKS_URL;
  const jwtIssuer = options.jwtIssuer ?? process.env.JAZZ_JWT_ISSUER;
  const jwtAudience = options.jwtAudience ?? process.env.JAZZ_JWT_AUDIENCE;

  if (storage.type === "persistent" && storage.dataPath.trim() === "") {
    throw new Error("Persistent storage requires a non-empty dataPath");
  }
  if (!jwksUrl || !jwtIssuer) {
    throw new Error(
      "JAZZ_JWKS_URL and JAZZ_JWT_ISSUER are required: the API accepts that issuer's JWTs",
    );
  }

  let store: JazzStore;
  if (serverUrl) {
    const appId = options.appId ?? process.env.JAZZ_APP_ID;
    const secret = options.adminSecret ?? process.env.JAZZ_ADMIN_SECRET;
    if (!appId || !secret) {
      throw new Error("JAZZ_SERVER_URL needs JAZZ_APP_ID and JAZZ_ADMIN_SECRET");
    }
    store = remote({ url: serverUrl, appId, secret });
  } else {
    store =
      storage.type === "persistent" ? sqlite({ path: storage.dataPath, blobs: files() }) : memory();
  }

  // Who a request is, this API decides: here, the subject of a JWT that
  // the identity provider signed. Jazz gives each subject its own account.
  const authenticate = fromJWT({ jwksUrl, issuer: jwtIssuer, audience: jwtAudience ?? false });

  const jazz = createJazz({ app: schemaApp, permissions, store, authenticate });
  // The server's one client of its Jazz. Its `db` (backend authority) is the
  // programmatic administrative handle for embedding and tests; network
  // routes below only use the request's user's database (`client.forUser`).
  const client = await createJazzClient({
    app: schemaApp,
    permissions,
    jazz,
    driver: { type: "memory" },
  }).catch(async (error: unknown) => {
    await jazz.close();
    throw error;
  });
  const db = client.db;

  const app = express();

  const sseConnections = new Map<Response, Db>();
  const lifecycle: ServerLifecycle = {
    draining: false,
    beginDrain: () => {
      lifecycle.draining = true;
      const connections = Array.from(sseConnections.keys());
      sseConnections.clear();
      for (const res of connections) {
        if (!res.destroyed && !res.writableEnded) {
          res.end();
        }
      }
    },
  };
  const isActiveSseConnection = (res: Response) =>
    !lifecycle.draining && sseConnections.has(res) && !res.destroyed && !res.writableEnded;

  async function broadcastTodos() {
    if (lifecycle.draining) {
      return;
    }

    await Promise.all(
      Array.from(sseConnections, async ([res, requestDb]) => {
        if (!isActiveSseConnection(res)) {
          return;
        }
        const todos = await requestDb.all(schemaApp.todos);
        if (!isActiveSseConnection(res)) {
          return;
        }
        res.write(`data: ${JSON.stringify(todos)}\n\n`);
      }),
    );
  }

  function requestDb(res: Response): Db {
    const db = res.locals.requestDb as Db | undefined;
    if (!db) {
      throw new Error("Authenticated request database is unavailable");
    }
    return db;
  }

  // ========================================================================
  // Routes
  // ========================================================================

  // Health check
  app.get("/health", (_req: Request, res: Response) => {
    res.json({ status: "healthy" });
  });

  app.use("/todos", (_req: Request, res: Response, next: NextFunction) => {
    if (!lifecycle.draining) {
      next();
      return;
    }
    res.status(503).json({ error: "Server is shutting down" });
  });

  // Sign in: returns the caller's Jazz account, creating it on their first
  // sign-in. Jazz never creates one by itself on the backend; this API has
  // no browser client (and so no guest's device account to link), so it does.
  app.post("/sign-in", async (req: Request, res: Response, next: NextFunction) => {
    try {
      const user = await authenticate(toRequest(req));
      if (!user) {
        res.status(401).json({ error: "Unauthorized" });
        return;
      }
      res.json({ account: await jazz.createAccountFor(user.userId) });
    } catch (e) {
      next(e);
    }
  });

  // Authenticate every todo request before selecting a session-scoped database.
  app.use("/todos", async (req: Request, res: Response, next: NextFunction) => {
    try {
      const session = await jazz.sessionFor(toRequest(req));
      if (!session) {
        res.status(401).json({ error: "Unauthorized" });
        return;
      }
      res.locals.requestDb = await client.forUser(session);
      res.locals.userId = session.account;
      next();
    } catch (e) {
      // A signed-in caller who never signed in here (POST /sign-in) has no account yet.
      if (isNoJazzAccountError(e)) {
        res.status(401).json({ error: "Unauthorized" });
        return;
      }
      next(e);
    }
  });
  app.use(express.json());

  // List the authenticated caller's todos
  app.get("/todos", async (_req: Request, res: Response, next: NextFunction) => {
    try {
      const todos = await requestDb(res).all(schemaApp.todos);
      res.json(todos);
    } catch (e) {
      next(e);
    }
  });

  // Create a todo owned by the authenticated caller
  app.post("/todos", async (req: Request, res: Response, next: NextFunction) => {
    try {
      const body = req.body as CreateTodoRequest;

      if (!body.title) {
        res.status(400).json({ error: "title is required" });
        return;
      }

      const inserted = requestDb(res).insert(schemaApp.todos, {
        title: body.title,
        done: false,
        description: body.description?.trim(),
        owner_id: res.locals.userId as string,
      });
      await inserted.wait({ tier: "global" });
      await broadcastTodos();

      res.status(201).json(inserted.value);
    } catch (e) {
      next(e);
    }
  });

  // Live SSE stream of the authenticated caller's todos (must be before /todos/:id)
  app.get("/todos/live", async (_req: Request, res: Response, next: NextFunction) => {
    const cleanup = () => {
      sseConnections.delete(res);
    };
    res.once("close", cleanup);

    try {
      if (lifecycle.draining) {
        res.status(503).json({ error: "Server is shutting down" });
        return;
      }

      const db = requestDb(res);
      res.setHeader("Content-Type", "text/event-stream");
      res.setHeader("Cache-Control", "no-cache");
      res.setHeader("Connection", "keep-alive");
      res.flushHeaders();

      sseConnections.set(res, db);

      const todos = await db.all(schemaApp.todos);
      if (!isActiveSseConnection(res)) {
        return;
      }
      res.write(`data: ${JSON.stringify(todos)}\n\n`);
    } catch (e) {
      if (res.destroyed || res.writableEnded) {
        return;
      }
      next(e);
    }
  });

  // Get a single todo visible to the authenticated caller
  app.get("/todos/:id", async (req: Request, res: Response, next: NextFunction) => {
    try {
      const { id } = req.params;
      const todo = await requestDb(res).one(schemaApp.todos.where({ id }));
      if (!todo) {
        res.status(404).json({ error: "Todo not found" });
        return;
      }

      res.json(todo);
    } catch (e) {
      next(e);
    }
  });

  // Update a todo visible to the authenticated caller
  app.put("/todos/:id", async (req: Request, res: Response, next: NextFunction) => {
    try {
      const { id } = req.params;
      const body = req.body as UpdateTodoRequest;
      const db = requestDb(res);
      const existing = await db.one(schemaApp.todos.where({ id }));
      if (!existing) {
        res.status(404).json({ error: "Todo not found" });
        return;
      }

      const updates = {
        title: body.title,
        done: body.done,
        description: body.description === undefined ? undefined : body.description.trim(),
      };

      if (Object.values(updates).some((value) => value !== undefined)) {
        await db.update(schemaApp.todos, id, updates).wait({ tier: "global" });
        await broadcastTodos();
      }

      const todo = await db.one(schemaApp.todos.where({ id }));
      if (!todo) {
        res.status(404).json({ error: "Todo not found after update" });
        return;
      }
      res.json(todo);
    } catch (e) {
      next(e);
    }
  });

  // Delete a todo visible to the authenticated caller
  app.delete("/todos/:id", async (req: Request, res: Response, next: NextFunction) => {
    try {
      const { id } = req.params;
      const db = requestDb(res);
      const existing = await db.one(schemaApp.todos.where({ id }));
      if (!existing) {
        res.status(404).json({ error: "Todo not found" });
        return;
      }

      await db.delete(schemaApp.todos, id).wait({ tier: "global" });
      await broadcastTodos();
      res.status(204).send();
    } catch (e) {
      next(e);
    }
  });

  // Error handler
  app.use((err: Error, _req: Request, res: Response, _next: NextFunction) => {
    console.error("Error:", err);
    res.status(500).json({ error: err.message });
  });

  serverLifecycles.set(app, lifecycle);

  let shutdownPromise: Promise<void> | undefined;
  const shutdown = async () => {
    // The client before the Jazz it is a client of.
    shutdownPromise ??= client.close().finally(() => jazz.close());
    await shutdownPromise;
  };

  return { app, db, shutdown };
}

/**
 * Start the server on a specific port.
 *
 * @param todoServer The server to start
 * @param port Port to listen on (0 for random available port)
 * @returns RunningServer with server instance and actual port
 */
export function startServer(todoServer: TodoServer, port: number = 0): Promise<RunningServer> {
  return new Promise((resolve, reject) => {
    const server = todoServer.app.listen(port);

    const onError = (error: Error) => {
      server.off("listening", onListening);
      reject(error);
    };

    const onListening = () => {
      server.off("error", onError);
      const address = server.address();
      const actualPort = typeof address === "object" && address ? address.port : port;
      resolve({
        ...todoServer,
        server,
        port: actualPort,
        baseUrl: `http://localhost:${actualPort}`,
      });
    };

    server.once("error", onError);
    server.once("listening", onListening);
  });
}

/**
 * Stop a running server.
 */
export async function stopServer(server: RunningServer): Promise<void> {
  const existingStop = stopPromises.get(server.server);
  if (existingStop) {
    return existingStop;
  }

  const lifecycle = serverLifecycles.get(server.app);
  const stopPromise = (async () => {
    const httpClose = new Promise<void>((resolve, reject) => {
      try {
        server.server.close((error) => {
          if (error) reject(error);
          else resolve();
        });
      } catch (error) {
        reject(error);
      }
    });
    lifecycle?.beginDrain();

    let httpError: unknown;
    try {
      await httpClose;
    } catch (error) {
      httpError = error;
    }

    let shutdownError: unknown;
    try {
      await server.shutdown();
    } catch (error) {
      shutdownError = error;
    }
    if (httpError && shutdownError) {
      throw new AggregateError([httpError, shutdownError], "HTTP and Jazz shutdown both failed");
    }
    if (httpError) throw httpError;
    if (shutdownError) throw shutdownError;
  })();
  stopPromises.set(server.server, stopPromise);
  return stopPromise;
}

// ============================================================================
// CLI Entry Point
// ============================================================================

const DEFAULT_APP_ID = "019d4349-244c-74d4-8573-8e1b24cf21e2";

function resolveStorage(argv: string[], env: NodeJS.ProcessEnv): TodoServerStorage {
  let dataPath: string | undefined;
  let inMemory = false;

  for (let index = 0; index < argv.length; index += 1) {
    const argument = argv[index];
    if (argument === "--data-path") {
      if (dataPath !== undefined) {
        throw new Error("The --data-path option may only be provided once");
      }
      const value = argv[index + 1];
      if (value === undefined || value.startsWith("--") || value.trim() === "") {
        throw new Error("--data-path requires a non-empty path");
      }
      dataPath = value;
      index += 1;
    } else if (argument === "--in-memory") {
      if (inMemory) {
        throw new Error("The --in-memory option may only be provided once");
      }
      inMemory = true;
    } else {
      throw new Error(`Unknown option: ${argument}`);
    }
  }

  const environmentPath = env.DB_PATH;
  if (environmentPath !== undefined && environmentPath.trim() === "") {
    throw new Error("DB_PATH must be non-empty when set");
  }
  if (inMemory && (dataPath !== undefined || environmentPath !== undefined)) {
    throw new Error("--in-memory conflicts with --data-path and DB_PATH");
  }
  if (dataPath !== undefined) {
    return { type: "persistent", dataPath };
  }
  if (environmentPath !== undefined) {
    return { type: "persistent", dataPath: environmentPath };
  }
  if (inMemory) {
    return { type: "memory" };
  }

  const appId = env.JAZZ_APP_ID ?? DEFAULT_APP_ID;
  const encodedAppId = Buffer.from(appId, "utf8").toString("base64url");
  return {
    type: "persistent",
    dataPath: join("data", "todos", encodedAppId, "jazz.db"),
  };
}
async function main() {
  const todoServer = await createServer(resolveStorage(process.argv.slice(2), process.env));

  // Start server
  const port = parseInt(process.env.PORT ?? "3000", 10);
  const running = await startServer(todoServer, port);

  console.log(`Todo server listening on ${running.baseUrl}`);
  console.log(`  GET    /health`);
  console.log(`  POST   /sign-in`);
  console.log(`  GET    /todos`);
  console.log(`  POST   /todos`);
  console.log(`  GET    /todos/:id`);
  console.log(`  PUT    /todos/:id`);
  console.log(`  DELETE /todos/:id`);

  // Graceful shutdown
  process.on("SIGINT", async () => {
    console.log("\nShutting down...");
    await stopServer(running);
    process.exit(0);
  });
}

// Only run main if this is the entry point
if (import.meta.url === `file://${process.argv[1]}`) {
  main().catch((e) => {
    console.error("Fatal error:", e);
    process.exit(1);
  });
}

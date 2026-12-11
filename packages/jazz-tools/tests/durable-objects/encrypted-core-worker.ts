// An encrypted app on Cloudflare as the docs show it: `jazzWorker`, its core
// in a Durable Object (`durableObjects({ binding })`), and a keyless backend.
import {
  acceptDeviceAccounts,
  createJazz,
  createJazzClient,
  durableObjects,
} from "jazz-tools/backend";
import { jazzWorker, type JazzWorkerEnv } from "jazz-tools/cloudflare";
import { r2 } from "jazz-tools/durable-object";
import { app } from "../fixtures/encrypted/jazz.generated.js";
import permissions from "../fixtures/encrypted/jazz.permissions.json";

/** The code a refused call fails with, or `null` if it did not fail. */
async function refusal(call: () => unknown): Promise<string | null> {
  try {
    await call();
    return null;
  } catch (error) {
    return (error as { code?: string }).code ?? (error as Error).message;
  }
}

const workerPermissions = {
  ...permissions,
  tables: {
    ...permissions.tables,
    // Anyone may read tasks, so a removed member is still sent the
    // ciphertext of later writes: only the rotated key keeps them out.
    tasks: { ...permissions.tables.tasks, read: "true" },
  },
};

const worker = jazzWorker(
  (env: JazzWorkerEnv) => {
    const jazz = createJazz({
      app,
      permissions: workerPermissions,
      store: durableObjects({ binding: env.JAZZ }),
      authenticate: (request) => acceptDeviceAccounts(request),
    });
    return {
      jazz,
      async fetch(request: Request) {
        const url = new URL(request.url);
        try {
          if (url.pathname === "/app-id") return new Response((await jazz.ready()).appId);
          if (url.pathname !== "/tasks" && url.pathname !== "/keyless") {
            return new Response("Not found", { status: 404 });
          }
          const body = request.method === "POST" ? await request.text() : null;
          const client = await createJazzClient({
            app,
            permissions: workerPermissions,
            jazz,
            driver: { type: "memory" },
          });
          try {
            if (url.pathname === "/keyless") {
              const space = { table: "projects", id: url.searchParams.get("project")! };
              return Response.json({
                devices: await refusal(() => client.db.encryption.devices.list()),
                rotate: await refusal(() => client.db.encryption.keys.rotate(space)),
              });
            }
            if (body !== null) {
              await client.db
                .insert(app.tasks, { projectId: body, title: "backend write" })
                .wait({ tier: "global" });
              return new Response("written");
            }
            return Response.json(await client.db.all(app.tasks));
          } finally {
            await client.close();
          }
        } catch (error) {
          return new Response((error as Error).message, { status: 500 });
        }
      },
    };
  },
  {
    blobs: (env) => {
      if (!env.JAZZ_BLOBS) throw new Error("this test binds an R2 bucket as JAZZ_BLOBS");
      return r2(env.JAZZ_BLOBS);
    },
  },
);

export const { JazzCore, JazzBackend } = worker;
export default worker;

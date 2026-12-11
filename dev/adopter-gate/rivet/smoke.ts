// Two backends on one Rivet store, served by the RC's jazz-rivet: a write on one is read on the other; after the
// runner restarts (PHASE=reopen), a fresh backend reads it back from the actor's SQLite.
// Env: JAZZ_RIVET_ENDPOINT, JAZZ_CORE_SECRET, KEY (the actor key), OWNER (a uuid), PHASE (write | reopen).
import { createJazz, createJazzClient, type Db } from "jazz-tools/backend";
import { rivet } from "jazz-tools/rivet";
import { app } from "#app";
import permissions from "#permissions" with { type: "json" };
const { JAZZ_RIVET_ENDPOINT, JAZZ_CORE_SECRET, KEY, OWNER, PHASE } = process.env;
let fails = 0;
const check = (n: string, ok: boolean, d = "") => {
  if (!ok) fails++;
  console.log(`${ok ? "PASS" : "FAIL"} ${n}${d ? " — " + d : ""}`);
};
// A backend: its Jazz on the Rivet store, and its own client of that Jazz.
const open = async () => {
  const jazz = createJazz({
    app,
    permissions: permissions as any,
    store: rivet({
      endpoint: JAZZ_RIVET_ENDPOINT!,
      namespace: "default",
      token: "default",
      pool: "default",
      key: KEY!,
      blobs: "sqlite",
      secret: JAZZ_CORE_SECRET!,
    }),
  });
  try {
    const client = await createJazzClient({
      app,
      permissions: permissions as any,
      jazz,
      driver: { type: "memory" },
    });
    return {
      db: client.db,
      close: async () => {
        await client.close();
        await jazz.close();
      },
    };
  } catch (error) {
    await jazz.close();
    throw error;
  }
};
const titles = async (backend: { db: Db }) =>
  (await backend.db.all(app.notes, { tier: "remote" }))
    .map((n: any) => n.title)
    .sort()
    .join(",");
// Anything thrown (a store that never opens, a rejected write) is a FAIL line, not only an exit code.
process.on("uncaughtException", (error) => {
  console.log(`FAIL rivet smoke (${PHASE}) threw: ${error?.message ?? error}`);
  process.exit(1);
});
process.on("unhandledRejection", (error: any) => {
  console.log(`FAIL rivet smoke (${PHASE}) threw: ${error?.message ?? error}`);
  process.exit(1);
});
if (PHASE === "write") {
  const [alice, bob] = await Promise.all([open(), open()]);
  try {
    check("rivet() opens the jazz actor (two backends)", true);
    const note = await alice.db
      .insert(app.notes, { title: "draft", owner: OWNER! })
      .wait({ tier: "global" });
    check(
      "a write on one backend is read on the other",
      (await titles(bob)) === "draft",
      await titles(bob),
    );
    await alice.db.update(app.notes, note.id, { title: "kept" }).wait({ tier: "global" });
    check("an update reaches the other backend", (await titles(bob)) === "kept", await titles(bob));
  } finally {
    await Promise.all([alice.close(), bob.close()]);
  }
} else {
  const carol = await open();
  try {
    check(
      "the note survives a jazz-rivet restart (actor SQLite)",
      (await titles(carol)) === "kept",
      await titles(carol),
    );
  } finally {
    await carol.close();
  }
}
process.exit(fails ? 1 : 0);

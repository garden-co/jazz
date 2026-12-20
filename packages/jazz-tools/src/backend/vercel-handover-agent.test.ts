// The handover agent against real SQLite files, with a writer in another
// process that keeps committing (and checkpointing, and restarting its WAL)
// while the store is copied: the copy must end up exactly the source's final
// state, whatever the checkpoints did to the database file meanwhile.
import { spawn, type ChildProcess } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { HANDOVER_AGENT } from "./vercel-handover-agent.js";

const TOKEN = "t".repeat(64);
const children: ChildProcess[] = [];
const running: { name: string; err: () => string }[] = [];
const EXIT_WITHIN_MS = 30_000;
const dirs: string[] = [];
afterEach(() => {
  for (const child of children.splice(0)) child.kill("SIGKILL");
  running.splice(0);
  for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * A receiver on a port of its own choosing: a port picked here and bound
 * later could be taken in between by another test file's server.
 */
async function startReceiver(successor: string) {
  const receiver = startNode(HANDOVER_AGENT, ["receive", successor, "0"]);
  const port = await waitFor("the receiver", () => {
    const m = /listening on (\d+)/.exec(receiver.err());
    return m ? Number(m[1]) : undefined;
  });
  return { receiver, port };
}

function tempDir(): string {
  const dir = mkdtempSync(join(tmpdir(), "jazz-handover-"));
  dirs.push(dir);
  return dir;
}

/** A source data dir as a core leaves it: store, app id, trust, version and addon. */
function sourceDataDir(rows = 2_000): string {
  const data = tempDir();
  mkdirSync(join(data, "store"));
  mkdirSync(join(data, "bin"));
  writeFileSync(join(data, "app-id"), "00000000-0000-0000-0000-000000000001\n");
  writeFileSync(
    join(data, "trust"),
    "https://oidc.example aud owner:x:project:y:environment:production\n",
  );
  writeFileSync(join(data, "version"), "2.0.0-beta.6\n");
  writeFileSync(join(data, "bin", "jazz-napi-2.0.0-beta.6.node"), Buffer.alloc(100_000, 7));
  const db = new DatabaseSync(join(data, "store", "jazz.sqlite"));
  db.exec("PRAGMA journal_mode=WAL; PRAGMA page_size=4096");
  db.exec("CREATE TABLE rows(id INTEGER PRIMARY KEY, k BLOB UNIQUE, v BLOB)");
  const insert = db.prepare("INSERT INTO rows(k, v) VALUES (randomblob(16), randomblob(?))");
  db.exec("BEGIN");
  for (let i = 0; i < rows; i++) insert.run(200 + (i % 7) * 300);
  db.exec("COMMIT");
  db.close();
  writeFileSync(join(data, "store", "jazz.lock"), "");
  return data;
}

/**
 * A core stand-in in its own process: commits in a loop (inserts and
 * updates of random rows), checkpoints often and sometimes restarts its WAL,
 * until SIGTERM; then reports how many commits it made.
 */
const WRITER = String.raw`
const { DatabaseSync } = require("node:sqlite");
const db = new DatabaseSync(process.argv[1]);
db.exec("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA wal_autocheckpoint=" + process.argv[2] + "; PRAGMA busy_timeout=0");
db.exec("CREATE TABLE IF NOT EXISTS log(seq INTEGER PRIMARY KEY, v BLOB)");
const insert = db.prepare("INSERT INTO log(v) VALUES (randomblob(500))");
const update = db.prepare("UPDATE rows SET v = randomblob(700) WHERE id = (abs(random()) % (SELECT max(id) FROM rows)) + 1");
let commits = 0;
let stop = false;
process.on("SIGTERM", () => { stop = true; });
(async function loop() {
  while (!stop) {
    db.exec("BEGIN IMMEDIATE");
    insert.run();
    update.run();
    db.exec("COMMIT");
    commits++;
    if (commits % 97 === 0) { try { db.exec("PRAGMA wal_checkpoint(RESTART)"); } catch {} }
    if (commits % 20 === 0) await new Promise((r) => setImmediate(r));
  }
  db.close();
  process.stdout.write(String(commits));
  process.exit(0);
})();
`;

function startNode(script: string, args: string[], env: Record<string, string> = {}) {
  const child = spawn(process.execPath, ["-e", script, ...args], {
    env: { ...process.env, JAZZ_HANDOVER_TOKEN: TOKEN, ...env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  children.push(child);
  let out = "";
  let err = "";
  child.stdout!.on("data", (d) => (out += d));
  child.stderr!.on("data", (d) => (err += d));
  const name = `${script === HANDOVER_AGENT ? args[0] : "the writer"} (pid ${child.pid})`;
  // The agent ends itself with SIGKILL, after logging "exiting <code>" (see
  // `end` in the agent): that code is its exit code. Read once its output
  // is all in ("close", not "exit").
  const exit = new Promise<number | null>((resolve) =>
    child.on("close", (code, signal) => {
      const logged = /exiting (\d+)\n$/.exec(err);
      resolve(
        signal === "SIGKILL" && logged && script === HANDOVER_AGENT ? Number(logged[1]) : code,
      );
    }),
  );
  const proc = {
    child,
    /** Its exit code; a process that doesn't exit in time fails the test with every process's log. */
    get exited(): Promise<number | null> {
      return Promise.race([
        exit,
        sleep(EXIT_WITHIN_MS).then(() => {
          throw new Error(
            `${name} did not exit within ${EXIT_WITHIN_MS} ms\n` +
              running.map((p) => `--- ${p.name}:\n${p.err().slice(-4000)}`).join("\n"),
          );
        }),
      ]);
    },
    out: () => out,
    err: () => err,
  };
  running.push({ name, err: () => err });
  return proc;
}

/** Everything a store holds, as a digest of its rows in order. */
function contentDigest(file: string): {
  digest: string;
  rows: number;
  log: number;
} {
  const db = new DatabaseSync(file, { readOnly: true });
  const hash = createHash("sha256");
  let rows = 0;
  for (const row of db.prepare("SELECT id, k, v FROM rows ORDER BY id").iterate() as Iterable<{
    id: number;
    k: Uint8Array;
    v: Uint8Array;
  }>) {
    hash.update(`${row.id}:`).update(row.k).update(row.v);
    rows++;
  }
  let log = 0;
  const hasLog = db.prepare("SELECT count(*) AS n FROM sqlite_schema WHERE name = 'log'").get() as {
    n: number;
  };
  if (hasLog.n) {
    for (const row of db.prepare("SELECT seq, v FROM log ORDER BY seq").iterate() as Iterable<{
      seq: number;
      v: Uint8Array;
    }>) {
      hash.update(`${row.seq}:`).update(row.v);
      log++;
    }
  }
  const check = db.prepare("PRAGMA integrity_check").get() as {
    integrity_check: string;
  };
  db.close();
  expect(check.integrity_check).toBe("ok");
  return { digest: hash.digest("hex"), rows, log };
}

async function waitFor<T>(
  what: string,
  check: () => T | undefined,
  timeoutMs = 60_000,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = check();
    if (value !== undefined) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await sleep(50);
  }
}

const readJson = (file: string) => {
  try {
    return JSON.parse(readFileSync(file, "utf8"));
  } catch {
    return undefined;
  }
};

async function handOverUnderLoad(
  autocheckpoint: number,
  rows = 2_000,
  /** Start writing only once the copy holds its read transaction. */
  writeAfterPin = false,
) {
  const source = sourceDataDir(rows);
  const successor = tempDir();
  const startWriter = () =>
    startNode(WRITER, [join(source, "store", "jazz.sqlite"), String(autocheckpoint)]);
  let writer = writeAfterPin ? undefined : startWriter();
  await sleep(300);
  const { receiver, port } = await startReceiver(successor);
  const status = join(source, "status.json");
  const finalize = join(source, "finalize");
  const sender = startNode(HANDOVER_AGENT, [
    "send",
    source,
    `http://127.0.0.1:${port}`,
    status,
    finalize,
  ]);
  await waitFor("the copy to follow the WAL", () =>
    readJson(status)?.state === "following" ? true : undefined,
  );
  writer ??= startWriter();
  // Writes go on while the WAL is followed.
  await sleep(writeAfterPin ? 1_000 : 500);
  // The cutover: the core stops, then the agent sends what's left.
  writer.child.kill("SIGTERM");
  expect(await writer.exited).toBe(0);
  const commits = Number(writer.out());
  writeFileSync(finalize, "go");
  expect(await sender.exited).toBe(0);
  expect(readJson(status)).toMatchObject({ state: "finished" });
  expect(await receiver.exited).toBe(0);
  const copied = contentDigest(join(successor, "store", "jazz.sqlite"));
  const original = contentDigest(join(source, "store", "jazz.sqlite"));
  expect(copied).toEqual(original);
  expect(copied.log).toBe(commits);
  return { source, successor, commits, sender, receiver };
}

describe("vercel() handover agent", () => {
  it("copies a store exactly while another process keeps committing and checkpointing", async () => {
    // About 20 MB: the database file goes in several parallel chunks.
    const { successor, commits, source } = await handOverUnderLoad(50, 20_000);
    expect(commits).toBeGreaterThan(200);
    expect(readJson(join(source, "status.json")).mainBytes).toBeGreaterThan(16 * 1024 * 1024);
    // The core's identity and code moved with the store.
    expect(readFileSync(join(successor, "app-id"), "utf8")).toBe(
      "00000000-0000-0000-0000-000000000001\n",
    );
    expect(readFileSync(join(successor, "version"), "utf8")).toBe("2.0.0-beta.6\n");
    expect(readFileSync(join(successor, "bin", "jazz-napi-2.0.0-beta.6.node")).length).toBe(
      100_000,
    );
    expect(existsSync(join(successor, ".handover-incoming", "store"))).toBe(false);
  }, 120_000);

  it("copies a store exactly when checkpoints run after every couple of commits", async () => {
    const { commits } = await handOverUnderLoad(2);
    expect(commits).toBeGreaterThan(50);
  }, 120_000);

  it("copies a store exactly when the copy starts on a fully checkpointed WAL", async () => {
    // The read transaction then reads the database file alone, and the
    // writer's WAL starts afresh (new salts) under it.
    const { commits } = await handOverUnderLoad(2, 2_000, true);
    expect(commits).toBeGreaterThan(50);
  }, 120_000);

  it("is caught up once it has sent the WAL's intact frames, however large the WAL file stays", async () => {
    const source = sourceDataDir(10);
    const store = join(source, "store", "jazz.sqlite");
    // A 20 MB burst, checkpointed, then one small commit: SQLite restarts
    // the WAL from its start, and the file keeps its size.
    const db = new DatabaseSync(store);
    db.exec("PRAGMA wal_autocheckpoint=0; CREATE TABLE burst(v BLOB)");
    const insert = db.prepare("INSERT INTO burst VALUES (randomblob(4000))");
    db.exec("BEGIN");
    for (let i = 0; i < 5_000; i++) insert.run();
    db.exec("COMMIT");
    db.exec("PRAGMA wal_checkpoint(PASSIVE)");
    db.exec("INSERT INTO burst VALUES (x'00')");
    const successor = tempDir();
    const { receiver, port } = await startReceiver(successor);
    const status = join(source, "status.json");
    startNode(HANDOVER_AGENT, [
      "send",
      source,
      `http://127.0.0.1:${port}`,
      status,
      join(source, "finalize"),
    ]);
    const caughtUp = await waitFor("the copy to catch up", () => {
      const st = readJson(status);
      return st?.state === "following" && typeof st.wal.caughtUpAt === "number" ? st : undefined;
    });
    expect(caughtUp.wal.fileBytes - caughtUp.wal.sent).toBeGreaterThan(16 * 1024 * 1024);
    // It stopped where the chain broke (the earlier generation's frames),
    // never reading further than one chunk at a time.
    expect(caughtUp.wal.largestRead).toBeLessThanOrEqual(8 * 1024 * 1024);
    db.close();
  }, 60_000);

  it("sends the trust the core had before its fence", async () => {
    const source = sourceDataDir(10);
    const successor = tempDir();
    const { receiver, port } = await startReceiver(successor);
    writeFileSync(join(source, "trust"), "handed-over: elsewhere moved-to-x\n");
    const status = join(source, "status.json");
    const finalize = join(source, "finalize");
    writeFileSync(finalize, "go");
    const sender = startNode(
      HANDOVER_AGENT,
      ["send", source, `http://127.0.0.1:${port}`, status, finalize],
      { JAZZ_HANDOVER_TRUST: "https://oidc.example aud sub" },
    );
    expect(await sender.exited).toBe(0);
    expect(readFileSync(join(successor, "trust"), "utf8")).toBe("https://oidc.example aud sub\n");
  }, 60_000);

  it("refuses requests without the handover's token", async () => {
    const successor = tempDir();
    const { receiver, port } = await startReceiver(successor);
    const anonymous = await fetch(`http://127.0.0.1:${port}/handover/status`);
    expect(anonymous.status).toBe(401);
    const wrong = await fetch(`http://127.0.0.1:${port}/handover/main?off=0&sha=x`, {
      method: "PUT",
      headers: { authorization: `Bearer ${"x".repeat(64)}` },
      body: "nope",
    });
    expect(wrong.status).toBe(401);
    const ok = await fetch(`http://127.0.0.1:${port}/handover/status`, {
      headers: { authorization: `Bearer ${TOKEN}` },
    });
    expect(await ok.json()).toMatchObject({ state: "receiving" });
  }, 30_000);

  it("refuses files outside what a handover copies", async () => {
    const successor = tempDir();
    const { receiver, port } = await startReceiver(successor);
    const body = Buffer.from("x");
    const sha = createHash("sha256").update(body).digest("hex");
    const escape = await fetch(
      `http://127.0.0.1:${port}/handover/file?path=${encodeURIComponent("../../etc/passwd")}&sha=${sha}`,
      { method: "PUT", headers: { authorization: `Bearer ${TOKEN}` }, body },
    );
    expect(escape.status).toBe(400);
  }, 30_000);

  it("refuses to verify a copy whose frames or checksum differ from the source's", async () => {
    // A real WAL with committed frames, as a sender would send it.
    const dir = tempDir();
    const db = new DatabaseSync(join(dir, "w.sqlite"));
    db.exec("PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0; CREATE TABLE t(v)");
    db.exec("INSERT INTO t VALUES (randomblob(100)); INSERT INTO t VALUES (randomblob(100))");
    const wal = readFileSync(join(dir, "w.sqlite-wal"));
    db.close();
    const successor = tempDir();
    const { receiver, port } = await startReceiver(successor);
    const auth = { authorization: `Bearer ${TOKEN}` };
    const generation = wal.subarray(16, 24).toString("hex");
    const sent = await fetch(
      `http://127.0.0.1:${port}/handover/wal?off=0&generation=${generation}`,
      {
        method: "POST",
        headers: auth,
        body: wal,
      },
    );
    expect(sent.status).toBe(200);
    const { wal: received } = (await sent.json()) as {
      wal: { bytes: number; frames: number; checksum: [number, number] };
    };
    expect(received.frames).toBeGreaterThan(1);
    const finish = (frames: number, checksum: [number, number]) =>
      fetch(`http://127.0.0.1:${port}/handover/finish`, {
        method: "POST",
        headers: auth,
        body: JSON.stringify({
          mainBytes: 0,
          files: [],
          wal: { generation, bytes: received.bytes, frames, checksum },
        }),
      });
    const moreFrames = await finish(received.frames + 1, received.checksum);
    expect(moreFrames.status).toBe(409);
    expect((await moreFrames.json()).error).toMatch(/WAL has \d+ frames in \d+ bytes, not/);
    const otherChecksum = await finish(received.frames, [
      received.checksum[0] ^ 1,
      received.checksum[1],
    ]);
    expect(otherChecksum.status).toBe(409);
    expect((await otherChecksum.json()).error).toMatch(/WAL checksum .*, not/);
    expect(existsSync(join(successor, "store"))).toBe(false);
  }, 30_000);

  it("refuses to verify a copy that misses the source's last frames", async () => {
    const successor = tempDir();
    const { receiver, port } = await startReceiver(successor);
    const finish = await fetch(`http://127.0.0.1:${port}/handover/finish`, {
      method: "POST",
      headers: { authorization: `Bearer ${TOKEN}` },
      body: JSON.stringify({
        mainBytes: 0,
        files: [],
        wal: {
          generation: "0011223344556677",
          bytes: 4_128,
          frames: 1,
          checksum: [1, 2],
        },
      }),
    });
    expect(finish.status).toBe(409);
    expect((await finish.json()).error).toMatch(/WAL generation null, not 0011223344556677/);
    // Nothing was moved into place.
    expect(existsSync(join(successor, "store"))).toBe(false);
  }, 30_000);

  it("carries the store's identity mirrors over, as the stopped core left them", async () => {
    const source = sourceDataDir(10);
    writeFileSync(join(source, "store", "store-id"), "store-1\n");
    writeFileSync(join(source, "store", "blob-store"), "vercel-blob:abc\n");
    const successor = tempDir();
    const { receiver, port } = await startReceiver(successor);
    const status = join(source, "status.json");
    const finalize = join(source, "finalize");
    const sender = startNode(HANDOVER_AGENT, [
      "send",
      source,
      `http://127.0.0.1:${port}`,
      status,
      finalize,
    ]);
    await waitFor("the copy to follow the WAL", () =>
      readJson(status)?.state === "following" ? true : undefined,
    );
    // Rewritten while the core runs: the successor gets what it left.
    writeFileSync(join(source, "store", "blob-store"), "vercel-blob:def\n");
    writeFileSync(finalize, "go");
    expect(await sender.exited).toBe(0);
    expect(readFileSync(join(successor, "store", "store-id"), "utf8")).toBe("store-1\n");
    expect(readFileSync(join(successor, "store", "blob-store"), "utf8")).toBe("vercel-blob:def\n");
  }, 60_000);

  it("releases the store when no cutover comes", async () => {
    const source = sourceDataDir(10);
    const successor = tempDir();
    const { receiver, port } = await startReceiver(successor);
    const status = join(source, "status.json");
    const sender = startNode(
      HANDOVER_AGENT,
      ["send", source, `http://127.0.0.1:${port}`, status, join(source, "finalize")],
      { JAZZ_HANDOVER_MAX_MS: "1500" },
    );
    expect(await sender.exited).toBe(2);
    expect(readJson(status)).toMatchObject({
      state: "failed",
      error: "no cutover came; releasing the store",
    });
    // Its read transaction is gone: a checkpoint can truncate the WAL again.
    const db = new DatabaseSync(join(source, "store", "jazz.sqlite"));
    db.exec("INSERT INTO rows(k, v) VALUES (randomblob(16), randomblob(10))");
    const [busy] = Object.values(db.prepare("PRAGMA wal_checkpoint(TRUNCATE)").get() as object);
    db.close();
    expect(busy).toBe(0);
  }, 30_000);

  it("says what answered when the successor refuses WAL bytes: its HTTP status and body", async () => {
    const source = sourceDataDir(10);
    // A core with commits in its WAL (left open, so they stay there).
    const core = new DatabaseSync(join(source, "store", "jazz.sqlite"));
    core.exec("PRAGMA wal_autocheckpoint=0");
    core.exec("INSERT INTO rows(k, v) VALUES (randomblob(16), randomblob(100))");
    // A successor that stopped: what answers in its place is Vercel's proxy,
    // with a page that isn't JSON.
    const gone = createServer((request, response) => {
      request.resume();
      request.on("end", () => {
        if (request.url?.startsWith("/handover/wal")) {
          response.statusCode = 410;
          response.end("<html>SANDBOX_STOPPED</html>");
        } else {
          response.setHeader("content-type", "application/json");
          response.end("{}");
        }
      });
    });
    await new Promise<void>((r) => gone.listen(0, "127.0.0.1", r));
    try {
      const status = join(source, "status.json");
      const sender = startNode(HANDOVER_AGENT, [
        "send",
        source,
        `http://127.0.0.1:${(gone.address() as AddressInfo).port}`,
        status,
        join(source, "finalize"),
      ]);
      expect(await sender.exited).toBe(2);
      const { state, error } = readJson(status) as {
        state: string;
        error: string;
      };
      expect(state).toBe("failed");
      expect(error).toMatch(/^the successor refused WAL bytes at 0: HTTP 410 /);
      expect(error).toContain("SANDBOX_STOPPED");
    } finally {
      core.close();
      await new Promise((r) => gone.close(r));
    }
  }, 30_000);

  it("refuses to hand over a store holding files it doesn't copy", async () => {
    const source = sourceDataDir(10);
    writeFileSync(join(source, "store", "extra.bin"), "x");
    const successor = tempDir();
    const { port } = await startReceiver(successor);
    const status = join(source, "status.json");
    const sender = startNode(HANDOVER_AGENT, [
      "send",
      source,
      `http://127.0.0.1:${port}`,
      status,
      join(source, "finalize"),
    ]);
    expect(await sender.exited).toBe(2);
    expect(readJson(status)).toMatchObject({
      state: "failed",
      error: "the store holds extra.bin, which a handover doesn't copy yet",
    });
  }, 30_000);
});

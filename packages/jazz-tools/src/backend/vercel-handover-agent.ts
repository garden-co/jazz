// The handover agent: the program that copies a `vercel()` core's store from
// the Sandbox that serves it (the *source*) into the Sandbox that takes over
// (the *successor*), while the source keeps serving. Both sides run it with
// the Sandbox image's own Node (`node -e HANDOVER_AGENT <role> ...`); the
// backend writes it into each Sandbox at the start of a handover, so it works
// whatever core version the source runs. It reads and writes SQLite's files
// and never talks to the core: the core only learns of a handover when the
// backend stops it.
//
// Why a copy taken while the core writes is exact (see
// https://sqlite.org/walformat.html):
//
// - The sender holds a read transaction on the store for the whole copy.
//   SQLite then never *rewrites* any WAL frame the copy may need: if the read
//   transaction reads through the WAL (a read mark above 0), the WAL can't
//   restart, so it only grows; if it reads the database file alone (read mark
//   0), no checkpoint can write the database file at all.
// - So every page of the database file that changes while it is being copied
//   is a checkpoint writing a frame that stays in the WAL, and replaying the
//   WAL over the copy overwrites that page with its latest content. A WAL
//   that restarts (new salts) only does so once every earlier frame is in the
//   database file, so the copy restarts its WAL from the new header.
// - Only frames up to the last commit frame whose checksum chain is intact
//   are sent: frames past it are a transaction still being written, or stale
//   frames of an earlier WAL generation. The successor checks the same chain
//   again, and the final check compares the chain's checksum of the last
//   commit frame on both sides, which covers every byte of every frame.
// - At the cutover the backend stops the source's core first, so no frame
//   can follow the last one sent.
//
// The successor's core then opens the copy as SQLite opens any store after a
// crash: it replays the WAL. The backend commits the handover only once that
// core answers.
//
// This file is a string because it runs in another process, in another
// machine's Node: no bundler may rewrite it. It uses only Node's built-in
// modules (`node:sqlite` needs Node 22.13 or later; the Sandbox runs Node 24).

/** The port the successor's agent listens on (published by the successor Sandbox). */
export const HANDOVER_PORT = 1626;

/**
 * The agent's program. Roles:
 *
 * - `receive <dataDir> <port>`: the successor. Stages what it receives in
 *   `<dataDir>/.handover-incoming` and, once the source's final state is
 *   verified, moves it into `<dataDir>`. Its state goes to
 *   `<dataDir>/.handover-incoming/state.json` and `GET /handover/status`.
 * - `send <dataDir> <successorUrl> <statusFile> <finalizeFile>`: the source.
 *   Copies the store, then follows its WAL until `<finalizeFile>` exists and
 *   the core is stopped; then sends what is left and asks the successor to
 *   verify. Its state goes to `<statusFile>`.
 *
 * Both take the handover's secret from `JAZZ_HANDOVER_TOKEN`: the successor
 * refuses every request without it, since its port is public.
 *
 * @internal
 */
export const HANDOVER_AGENT = String.raw`
"use strict";
const fs = require("node:fs");
const path = require("node:path");
const http = require("node:http");
const crypto = require("node:crypto");

// Run as a file (node /tmp/jazz-handover-agent.js <role> …) or with node -e.
const [role, ...args] = process.argv.slice(process.argv[1] === __filename ? 2 : 1);
const TOKEN = process.env.JAZZ_HANDOVER_TOKEN || "";
if (TOKEN.length < 32) fatal("JAZZ_HANDOVER_TOKEN is missing or too short");

const CHUNK = 8 * 1024 * 1024;
const PARALLEL = 8;
const STORE_FILE = "jazz.sqlite";
// What a core's store directory may hold: the database, its WAL and shared
// memory (rebuilt by SQLite, never copied), the core's data-dir lock, and
// the identity mirrors the core rewrites from the database on every open
// (jazz-server's identity.rs), copied as they are once the core stopped.
const STORE_ENTRIES = new Set([STORE_FILE, STORE_FILE + "-wal", STORE_FILE + "-shm", "jazz.lock"]);
const STORE_MIRRORS = new Set(["store-id", "blob-store", "app-id", "inspect-token-secret"]);

function log(message) {
  process.stderr.write(new Date().toISOString() + " jazz handover " + role + ": " + message + "\n");
}
/**
 * Ends the agent with code, which it logs as its last line ("exiting
 * <code>"). It ends with SIGKILL rather than process.exit: Node's native
 * teardown can hang (about once in 300 runs, a futex wait after the exit
 * handlers ran), and by now everything the agent did is durable (files
 * fsynced, status written, the reply sent). Nobody reads its exit status:
 * the backend follows the status file and the receiver's /handover/status.
 */
function end(code) {
  log("exiting " + code);
  process.kill(process.pid, "SIGKILL");
}
function fatal(message) {
  log("failed: " + message);
  end(2);
}
function sha256(buffer) {
  return crypto.createHash("sha256").update(buffer).digest("hex");
}
function writeJsonAtomic(file, value) {
  const tmp = file + ".tmp";
  fs.writeFileSync(tmp, JSON.stringify(value));
  fs.renameSync(tmp, file);
}
function fsyncPath(p) {
  const fd = fs.openSync(p, "r");
  try { fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
}

// ---- SQLite's WAL format ----------------------------------------------------
// A 32-byte header, then frames of a 24-byte header and one page each. Every
// header and frame carries a running checksum over everything before it.

const WAL_HEADER = 32;
const FRAME_HEADER = 24;

/** The WAL header's fields, or null for a missing, short or foreign one. */
function parseWalHeader(buf) {
  if (buf.length < WAL_HEADER) return null;
  const magic = buf.readUInt32BE(0);
  if (magic !== 0x377f0682 && magic !== 0x377f0683) return null;
  const bigEndian = magic === 0x377f0683;
  const pageSize = buf.readUInt32BE(8) === 1 ? 65536 : buf.readUInt32BE(8);
  if (pageSize < 512 || pageSize > 65536 || (pageSize & (pageSize - 1)) !== 0) return null;
  const [s1, s2] = walChecksum(buf, 0, 24, 0, 0, bigEndian);
  if (s1 !== buf.readUInt32BE(24) || s2 !== buf.readUInt32BE(28)) return null;
  return {
    bigEndian,
    pageSize,
    salt1: buf.readUInt32BE(16),
    salt2: buf.readUInt32BE(20),
    // Which WAL this is: a restart writes new salts.
    generation: buf.subarray(16, 24).toString("hex"),
    checksum: [s1, s2],
  };
}

/** SQLite's WAL checksum over buf[start, end), continuing from (s1, s2). */
function walChecksum(buf, start, end, s1, s2, bigEndian) {
  for (let i = start; i < end; i += 8) {
    const x0 = bigEndian ? buf.readUInt32BE(i) : buf.readUInt32LE(i);
    const x1 = bigEndian ? buf.readUInt32BE(i + 4) : buf.readUInt32LE(i + 4);
    s1 = (s1 + x0 + s2) >>> 0;
    s2 = (s2 + x1 + s1) >>> 0;
  }
  return [s1, s2];
}

/**
 * Validates the frames in buf (which starts at a frame boundary, with the
 * chain at 'chain') and says where the last commit frame among the intact
 * ones ends: { end, frames, checksum } relative to buf, or end 0 if none.
 */
function scanFrames(header, buf, chain) {
  const frameSize = FRAME_HEADER + header.pageSize;
  let s = chain;
  // broken: the chain ended before the buffer did (a frame of an earlier
  // WAL generation, or one being written): nothing past it belongs.
  let committed = { end: 0, frames: 0, checksum: chain, broken: false };
  for (let at = 0, n = 0; at + frameSize <= buf.length; at += frameSize) {
    if (buf.readUInt32BE(at + 8) !== header.salt1 || buf.readUInt32BE(at + 12) !== header.salt2) {
      committed.broken = true;
      break;
    }
    s = walChecksum(buf, at, at + 8, s[0], s[1], header.bigEndian);
    s = walChecksum(buf, at + FRAME_HEADER, at + frameSize, s[0], s[1], header.bigEndian);
    if (s[0] !== buf.readUInt32BE(at + 16) || s[1] !== buf.readUInt32BE(at + 20)) {
      committed.broken = true;
      break;
    }
    n++;
    // A commit frame says the database's size in pages after it.
    if (buf.readUInt32BE(at + 4) !== 0) committed = { end: at + frameSize, frames: n, checksum: s, broken: false };
  }
  return committed;
}

// ---- receive ----------------------------------------------------------------

function receive(dataDir, port) {
  const staging = path.join(dataDir, ".handover-incoming");
  fs.rmSync(staging, { recursive: true, force: true });
  fs.mkdirSync(path.join(staging, "store"), { recursive: true });
  const stateFile = path.join(staging, "state.json");
  const mainPath = path.join(staging, "store", STORE_FILE);
  const walPath = mainPath + "-wal";
  const mainFd = fs.openSync(mainPath, "w+");
  let walFd = fs.openSync(walPath, "w+");

  // receiving -> verified | failed; nothing leaves 'verified' or 'failed'.
  const st = {
    state: "receiving",
    mainBytes: 0,
    files: [],
    wal: { generation: null, bytes: 0, frames: 0, checksum: null },
    error: null,
  };
  let header = null;
  // Nothing is saved once verified: the staging dir that held the state is gone.
  const save = () => {
    if (st.state !== "verified") writeJsonAtomic(stateFile, st);
  };
  save();

  function readBody(req, limit) {
    return new Promise((resolve, reject) => {
      const parts = [];
      let size = 0;
      req.on("data", (c) => {
        size += c.length;
        if (size > limit) { reject(new Error("body over " + limit + " bytes")); req.destroy(); return; }
        parts.push(c);
      });
      req.on("end", () => resolve(Buffer.concat(parts)));
      req.on("error", reject);
    });
  }
  const send = (res, code, value) => {
    res.writeHead(code, { "content-type": "application/json" });
    res.end(JSON.stringify(value));
  };
  // Paths a handover may write besides the store: the core's identity, the
  // workload it trusts, its version and that version's addon.
  const allowedFile = (rel) =>
    /^(app-id|trust|version|bin\/jazz-napi-[A-Za-z0-9.+_-]+\.node|store\/(store-id|blob-store|app-id|inspect-token-secret))$/.test(rel);

  function walAppend(off, generation, body) {
    if (off === 0) {
      // A WAL (re)starts: from its header, in a fresh file.
      const h = parseWalHeader(body);
      if (!h || h.generation !== generation) throw Object.assign(new Error("not a WAL header"), { code: 400 });
      fs.ftruncateSync(walFd, 0);
      header = h;
      st.wal = { generation, bytes: 0, frames: 0, checksum: h.checksum };
      const tail = body.subarray(WAL_HEADER);
      const scan = scanFrames(h, tail, h.checksum);
      if (scan.end !== tail.length) throw Object.assign(new Error("frames past the last intact commit"), { code: 400 });
      fs.writeSync(walFd, body, 0, body.length, 0);
      st.wal.bytes = body.length;
      st.wal.frames = scan.frames;
      st.wal.checksum = scan.checksum;
      return;
    }
    if (!header || generation !== st.wal.generation || off !== st.wal.bytes) {
      throw Object.assign(new Error("expected generation " + st.wal.generation + " at " + st.wal.bytes), { code: 409 });
    }
    const scan = scanFrames(header, body, st.wal.checksum);
    if (scan.end !== body.length) throw Object.assign(new Error("frames past the last intact commit"), { code: 400 });
    fs.writeSync(walFd, body, 0, body.length, off);
    st.wal.bytes += body.length;
    st.wal.frames += scan.frames;
    st.wal.checksum = scan.checksum;
  }

  function finish(manifest) {
    const problems = [];
    if (st.mainBytes !== manifest.mainBytes) problems.push("main file has " + st.mainBytes + " of " + manifest.mainBytes + " bytes");
    if (st.wal.generation !== manifest.wal.generation) problems.push("WAL generation " + st.wal.generation + ", not " + manifest.wal.generation);
    if (st.wal.bytes !== manifest.wal.bytes || st.wal.frames !== manifest.wal.frames) problems.push("WAL has " + st.wal.frames + " frames in " + st.wal.bytes + " bytes, not " + manifest.wal.frames + " in " + manifest.wal.bytes);
    if (JSON.stringify(st.wal.checksum) !== JSON.stringify(manifest.wal.checksum)) problems.push("WAL checksum " + JSON.stringify(st.wal.checksum) + ", not " + JSON.stringify(manifest.wal.checksum));
    for (const f of manifest.files) if (!st.files.includes(f)) problems.push("missing file " + f);
    if (problems.length) throw Object.assign(new Error(problems.join("; ")), { code: 409 });
    fs.fsyncSync(mainFd);
    fs.fsyncSync(walFd);
    fs.closeSync(mainFd);
    fs.closeSync(walFd);
    // No WAL at all: an empty file would be a WAL without a header.
    if (st.wal.bytes === 0) fs.rmSync(walPath);
    // Into place: the store, then the core's files. The data dir is the
    // successor's own, fresh Drive: nothing is overwritten that the
    // successor's core ever used.
    const live = path.join(dataDir, "store");
    if (fs.existsSync(live)) throw Object.assign(new Error(live + " already exists on the successor"), { code: 409 });
    fs.renameSync(path.join(staging, "store"), live);
    for (const f of st.files) {
      fs.mkdirSync(path.dirname(path.join(dataDir, f)), { recursive: true });
      fs.renameSync(path.join(staging, "files", f), path.join(dataDir, f));
    }
    fsyncPath(live);
    fsyncPath(dataDir);
    st.state = "verified";
    // Nothing is left to stage; the state stays in memory for /status.
    fs.rmSync(staging, { recursive: true, force: true });
    log("verified: " + st.mainBytes + " bytes of database, " + st.wal.frames + " WAL frames");
  }

  const server = http.createServer(async (req, res) => {
    try {
      if (req.headers.authorization !== "Bearer " + TOKEN) return send(res, 401, { error: "unauthorized" });
      const url = new URL(req.url, "http://agent");
      if (req.method === "GET" && url.pathname === "/handover/status") return send(res, 200, st);
      if (st.state !== "receiving") return send(res, 409, { error: "handover is " + st.state });
      if (req.method === "PUT" && url.pathname === "/handover/main") {
        const off = Number(url.searchParams.get("off"));
        const body = await readBody(req, CHUNK);
        if (!Number.isSafeInteger(off) || off < 0 || off % CHUNK !== 0) return send(res, 400, { error: "bad offset" });
        if (sha256(body) !== url.searchParams.get("sha")) return send(res, 400, { error: "chunk checksum mismatch" });
        fs.writeSync(mainFd, body, 0, body.length, off);
        st.mainBytes = Math.max(st.mainBytes, off + body.length);
        return send(res, 200, { ok: true });
      }
      if (req.method === "PUT" && url.pathname === "/handover/file") {
        const rel = url.searchParams.get("path") || "";
        if (!allowedFile(rel)) return send(res, 400, { error: "not a file a handover copies: " + rel });
        const body = await readBody(req, 512 * 1024 * 1024);
        if (sha256(body) !== url.searchParams.get("sha")) return send(res, 400, { error: "file checksum mismatch" });
        const to = path.join(staging, "files", rel);
        fs.mkdirSync(path.dirname(to), { recursive: true });
        // The token secret is readable by its owner only, as the core keeps it.
        fs.writeFileSync(to, body, rel.endsWith("inspect-token-secret") ? { mode: 0o600 } : undefined);
        fsyncPath(to);
        if (!st.files.includes(rel)) st.files.push(rel);
        save();
        return send(res, 200, { ok: true });
      }
      if (req.method === "POST" && url.pathname === "/handover/wal") {
        const off = Number(url.searchParams.get("off"));
        const generation = url.searchParams.get("generation");
        // One transaction's frames come whole, however large it is.
        const body = await readBody(req, 1024 * 1024 * 1024);
        try {
          walAppend(off, generation, body);
        } catch (error) {
          return send(res, error.code || 500, { error: error.message, wal: st.wal });
        }
        return send(res, 200, { wal: st.wal });
      }
      if (req.method === "POST" && url.pathname === "/handover/finish") {
        const manifest = JSON.parse((await readBody(req, 1024 * 1024)).toString("utf8"));
        try {
          finish(manifest);
        } catch (error) {
          if (error.code !== 409) {
            st.state = "failed";
            st.error = error.message;
            save();
          }
          return send(res, error.code || 500, { error: error.message, state: st });
        }
        // Done: nothing more may arrive. It ends once the answer is out,
        // whatever connections the sender still holds open.
        // Once the reply is out, or the sender dropped the connection first.
        let ending = false;
        const done = () => {
          if (ending) return;
          ending = true;
          setTimeout(() => end(0), 200);
        };
        res.on("finish", done);
        res.on("close", done);
        send(res, 200, st);
        return;
      }
      return send(res, 404, { error: "no such endpoint" });
    } catch (error) {
      log("request failed: " + (error && error.stack || error));
      if (!res.headersSent) send(res, 500, { error: String(error && error.message || error) });
    }
  });
  // Port 0 takes any free one; the log names the port it got.
  server.listen(port, "0.0.0.0", () => log("listening on " + server.address().port));
}

// ---- send -------------------------------------------------------------------

async function sendStore(dataDir, target, statusFile, finalizeFile) {
  const storeDir = path.join(dataDir, "store");
  const mainPath = path.join(storeDir, STORE_FILE);
  const walPath = mainPath + "-wal";
  // starting -> copying -> following -> finalizing -> finished | failed
  const st = {
    state: "starting",
    pid: process.pid,
    heartbeat: Date.now(),
    mainBytes: 0,
    mainSent: 0,
    wal: { generation: null, sent: 0, frames: 0, checksum: null, fileBytes: 0, caughtUpAt: null },
    error: null,
  };
  const started = Date.now();
  const save = () => { st.heartbeat = Date.now(); writeJsonAtomic(statusFile, st); };
  const fail = (message) => { st.state = "failed"; st.error = message; save(); fatal(message); };
  save();
  const beat = setInterval(save, 1000);

  for (const entry of fs.readdirSync(storeDir)) {
    if (!STORE_ENTRIES.has(entry) && !STORE_MIRRORS.has(entry)) {
      fail("the store holds " + entry + ", which a handover doesn't copy yet");
    }
  }

  async function request(method, pathAndQuery, body, attempts = 4) {
    let last;
    for (let i = 0; i < attempts; i++) {
      try {
        const res = await fetch(target + pathAndQuery, {
          method,
          headers: { authorization: "Bearer " + TOKEN },
          body,
          signal: AbortSignal.timeout(120000),
        });
        // A body that isn't JSON (a proxy's page in front of a stopped
        // Sandbox) is kept as text, so an error says what answered.
        const text = await res.text().catch(() => "");
        let json;
        try { json = JSON.parse(text); } catch { json = { status: res.status, body: text.slice(0, 500) }; }
        // 4xx: the successor refused it; sending it again won't help.
        if (res.status >= 400 && res.status < 500) return { status: res.status, json };
        if (res.ok) return { status: res.status, json };
        last = new Error("HTTP " + res.status + " " + JSON.stringify(json));
      } catch (error) {
        last = error;
      }
      await new Promise((r) => setTimeout(r, 250 * 2 ** i));
    }
    throw last;
  }
  async function must(method, pathAndQuery, body) {
    const r = await request(method, pathAndQuery, body);
    if (r.status !== 200) throw new Error(method + " " + pathAndQuery.split("?")[0] + ": HTTP " + r.status + " " + JSON.stringify(r.json));
    return r.json;
  }

  // Hold a read transaction for the whole handover (see the top of this file).
  const { DatabaseSync } = require("node:sqlite");
  const db = new DatabaseSync(mainPath);
  db.exec("PRAGMA busy_timeout = 10000");
  db.exec("BEGIN");
  db.prepare("SELECT count(*) AS n FROM sqlite_schema").get();
  log("holding a read transaction on " + mainPath);

  // The core's identity and code, so the successor runs the same core as the
  // same app, trusting the same workload.
  const files = [];
  for (const rel of ["app-id", "trust", "version"]) {
    if (fs.existsSync(path.join(dataDir, rel))) files.push(rel);
  }
  const version = fs.existsSync(path.join(dataDir, "version")) ? fs.readFileSync(path.join(dataDir, "version"), "utf8").trim() : "";
  if (version && fs.existsSync(path.join(dataDir, "bin", "jazz-napi-" + version + ".node"))) files.push("bin/jazz-napi-" + version + ".node");
  const trustOverride = process.env.JAZZ_HANDOVER_TRUST;
  for (const rel of files) {
    // The trust file may already be fenced (see the backend): the successor
    // gets the workload the core trusted before.
    const content = rel === "trust" && trustOverride ? Buffer.from(trustOverride + "\n") : fs.readFileSync(path.join(dataDir, rel));
    await must("PUT", "/handover/file?path=" + encodeURIComponent(rel) + "&sha=" + sha256(content), content);
  }

  st.state = "copying";
  const mainFd = fs.openSync(mainPath, "r");
  st.mainBytes = fs.fstatSync(mainFd).size;
  save();

  // The WAL, followed from here on until the cutover.
  let walFd = null;
  let header = null;
  let following = true;
  // When a pass last reached the end of the WAL's intact frames: the copy
  // is caught up then. (The WAL file's size says nothing: SQLite reuses the
  // file, so it keeps the size of its largest burst.)
  const caughtUp = () => { st.wal.caughtUpAt = Date.now(); };
  async function followWal() {
    if (walFd === null) {
      if (!fs.existsSync(walPath)) return caughtUp();
      walFd = fs.openSync(walPath, "r");
    }
    const size = fs.fstatSync(walFd).size;
    st.wal.fileBytes = size;
    const headBuf = Buffer.alloc(WAL_HEADER);
    if (fs.readSync(walFd, headBuf, 0, WAL_HEADER, 0) < WAL_HEADER) return caughtUp();
    const h = parseWalHeader(headBuf);
    if (!h) return caughtUp();
    if (!header || h.generation !== header.generation) {
      // A new WAL generation: every frame of the previous one is in the
      // database file already (or none was sent), so it starts over.
      if (header) log("WAL restarted (generation " + h.generation + ")");
      header = h;
      st.wal = { generation: h.generation, sent: 0, frames: 0, checksum: h.checksum, fileBytes: size, caughtUpAt: null };
    }
    const frameSize = FRAME_HEADER + h.pageSize;
    // Whole frames per read; doubled while one transaction is larger.
    let frames = Math.max(1, Math.floor(CHUNK / frameSize));
    for (;;) {
      const from = st.wal.sent === 0 ? WAL_HEADER : st.wal.sent;
      const want = Math.min(size - from, frames * frameSize);
      if (want < frameSize) return caughtUp();
      const buf = Buffer.alloc(want);
      st.wal.largestRead = Math.max(st.wal.largestRead || 0, want);
      const got = fs.readSync(walFd, buf, 0, want, from);
      const scan = scanFrames(h, buf.subarray(0, got - (got % frameSize)), st.wal.checksum);
      if (scan.end === 0) {
        // No whole transaction in this read: read more, unless the chain
        // broke (stale frames of an earlier generation, or a frame being
        // written: the intact WAL ends there) or the file has no more.
        if (scan.broken || want < frames * frameSize) return caughtUp();
        frames *= 2;
        continue;
      }
      const body = st.wal.sent === 0 ? Buffer.concat([headBuf, buf.subarray(0, scan.end)]) : buf.subarray(0, scan.end);
      const off = st.wal.sent;
      const r = await request("POST", "/handover/wal?off=" + off + "&generation=" + h.generation, body);
      if (r.status !== 200) throw new Error("the successor refused WAL bytes at " + off + ": HTTP " + r.status + " " + JSON.stringify(r.json));
      st.wal.sent = (off === 0 ? WAL_HEADER : off) + scan.end;
      st.wal.frames += scan.frames;
      st.wal.checksum = scan.checksum;
      frames = Math.max(1, Math.floor(CHUNK / frameSize));
    }
  }
  const follower = (async () => {
    while (following) {
      await followWal();
      await new Promise((r) => setTimeout(r, 100));
    }
  })().catch((error) => {
    // The WAL copy can't go on (the successor refused it, or went away):
    // say why in the status the backend reads, not only in a crash.
    fail(String((error && error.message) || error));
  });

  // The database file, in parallel chunks.
  const offsets = [];
  for (let off = 0; off < st.mainBytes; off += CHUNK) offsets.push(off);
  let next = 0;
  await Promise.all(Array.from({ length: PARALLEL }, async () => {
    while (next < offsets.length) {
      const off = offsets[next++];
      const buf = Buffer.alloc(Math.min(CHUNK, st.mainBytes - off));
      fs.readSync(mainFd, buf, 0, buf.length, off);
      await must("PUT", "/handover/main?off=" + off + "&sha=" + sha256(buf), buf);
      st.mainSent += buf.length;
    }
  }));
  fs.closeSync(mainFd);
  st.state = "following";
  save();
  log("copied " + st.mainBytes + " bytes of database; following the WAL");

  // Until the backend asks for the cutover, having stopped the core. A
  // handover whose backend went away (its function ended or was frozen)
  // never asks: the read transaction this holds would keep the WAL from
  // ever being checkpointed, so it gives up after a while.
  const giveUpAt = started + Number(process.env.JAZZ_HANDOVER_MAX_MS || 40 * 60 * 1000);
  while (!fs.existsSync(finalizeFile)) {
    if (Date.now() > giveUpAt) {
      following = false;
      await follower;
      db.exec("COMMIT");
      db.close();
      fail("no cutover came; releasing the store");
    }
    await new Promise((r) => setTimeout(r, 50));
  }
  st.state = "finalizing";
  save();
  following = false;
  await follower;
  await followWal();
  // The identity mirrors, as the stopped core left them.
  for (const entry of fs.readdirSync(storeDir)) {
    if (!STORE_MIRRORS.has(entry)) continue;
    const rel = "store/" + entry;
    const content = fs.readFileSync(path.join(storeDir, entry));
    await must("PUT", "/handover/file?path=" + encodeURIComponent(rel) + "&sha=" + sha256(content), content);
    files.push(rel);
  }
  const manifest = {
    mainBytes: st.mainBytes,
    files,
    wal: { generation: st.wal.generation, bytes: st.wal.sent, frames: st.wal.frames, checksum: st.wal.checksum },
  };
  const done = await request("POST", "/handover/finish", JSON.stringify(manifest));
  if (done.status !== 200) throw new Error("the successor did not verify the copy: HTTP " + done.status + " " + JSON.stringify(done.json));
  st.state = "finished";
  clearInterval(beat);
  save();
  log("finished: the successor verified " + st.wal.frames + " WAL frames");
  db.exec("COMMIT");
  db.close();
}

if (role === "receive") {
  receive(args[0], Number(args[1]));
} else if (role === "send") {
  const [dataDir, target, statusFile, finalizeFile] = args;
  // It exits once finished, whatever connections or timers are still open.
  sendStore(dataDir, target, statusFile, finalizeFile).then(() => end(0), (error) => {
    try {
      const st = JSON.parse(fs.readFileSync(statusFile, "utf8"));
      writeJsonAtomic(statusFile, { ...st, state: "failed", error: String(error && error.message || error), heartbeat: Date.now() });
    } catch {}
    fatal(String(error && error.stack || error));
  });
} else {
  fatal("unknown role " + role);
}
`;

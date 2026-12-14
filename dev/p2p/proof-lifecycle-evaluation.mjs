// Synthetic lifecycle/cost model, not a Jazz protocol or persistence implementation.
import assert from "node:assert/strict";
import { mkdirSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";
import { spawnSync } from "node:child_process";
import {
  row,
  tree,
  rootHash,
  fullProof,
  compact,
  multi,
  rebuild,
  repair,
  update,
  lift,
  digest,
  empty,
  bit,
  attest,
  checkFact,
  head,
  checkHead,
} from "./proof-strategy-evaluation.mjs";

const output = process.argv[2] ?? "/private/tmp/jazz-p2p-proof-comparison/lifecycle-results.json";
mkdirSync(dirname(output), { recursive: true });
const cases = [];
function test(name, fn) {
  fn();
  cases.push(name);
}
const same = (a, b) => !!a && a.equals(b);
function prefix(key, depth) {
  const b = Buffer.from(key.subarray(0, Math.ceil(depth / 8)));
  if (depth % 8) b[b.length - 1] &= 0xff << (8 - (depth % 8));
  return b.toString("hex");
}
const position = (key, depth) => depth + ":" + prefix(key, depth);
function siblingPosition(key, d) {
  const k = Buffer.from(key);
  k[d >>> 3] ^= 0x80 >>> (d & 7);
  return position(k, d + 1);
}
function common(a, b) {
  for (let i = 0; i < 32; i++) {
    const x = a[i] ^ b[i];
    if (x) return i * 8 + Math.clz32(x) - 24;
  }
  return 256;
}
function shuffle(a, seed = 42) {
  a = [...a];
  for (let i = a.length - 1; i; i--) {
    seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
    const j = seed % (i + 1);
    [a[i], a[j]] = [a[j], a[i]];
  }
  return a;
}
function witnesses(t, rows) {
  const out = new Map();
  for (const r of rows) {
    const p = fullProof(t, r);
    p.forEach((h, d) => {
      if (!same(h, empty[d + 1])) out.set(siblingPosition(r.key, d), h);
    });
  }
  return out;
}
function learnPath(cache, r, proof) {
  const ancestors = rebuild(r, proof, true);
  proof.forEach((h, d) => {
    const sibling = siblingPosition(r.key, d);
    if (same(h, empty[d + 1])) cache.delete(sibling);
    else cache.set(sibling, h);
    const own = position(r.key, d + 1);
    if (cache.has(own)) cache.set(own, ancestors[d + 1]);
  });
}
function frontier(t, wanted) {
  const out = new Map();
  function visit(n, context, selected) {
    if (!selected.length) {
      out.set(position(n.key, context), lift(n, context));
      return;
    }
    if (n.depth === 256) return;
    visit(
      n.left,
      n.depth + 1,
      selected.filter((r) => !bit(r.key, n.depth)),
    );
    visit(
      n.right,
      n.depth + 1,
      selected.filter((r) => bit(r.key, n.depth)),
    );
  }
  if (wanted.length) visit(t.root, 0, wanted);
  return out;
}
function proofCost(t, selected, cache, newOpenings = 0) {
  if (!selected.length) return { full: 0, cacheAware: 0, changedHashes: 0 };
  const f = frontier(t, selected),
    wire = multi(t, selected);
  let changed = 0;
  for (const [k, h] of f) if (!same(cache.get(k), h)) changed++;
  // Keep the entire shape. A cached-hash token replaces a 32-byte hash.
  return {
    full: wire.length + 32 * newOpenings,
    cacheAware: wire.length - 32 * (f.size - changed) + 32 * newOpenings,
    changedHashes: changed,
    frontierHashes: f.size,
  };
}
class EpochIssuer {
  epoch = 1;
  tracked = new Map();
  certify(r) {
    this.tracked.set(r.id, this.epoch);
    return { epoch: this.epoch, signature: attest(r, this.epoch) };
  }
  mutate(r) {
    if (this.tracked.get(r.id) === this.epoch) this.epoch++;
  }
  retire(id) {
    if (this.tracked.get(id) === this.epoch) this.epoch++;
    this.tracked.delete(id);
  }
  accepts(r, cert) {
    return cert.epoch === this.epoch && checkFact(r, this.epoch, cert.signature);
  }
  acceptsAtHead(r, cert, h, now) {
    return (
      checkHead(h, now, 0, 0, this.epoch) &&
      cert.epoch === h.revision &&
      r.version <= h.cut &&
      this.accepts(r, cert)
    );
  }
}
test("tracked epoch survives untracked writes and new registration", () => {
  const e = new EpochIssuer(),
    a = row("epoch-a", { v: 1 }),
    c = e.certify(a);
  e.mutate(row("untracked", { v: 2 }));
  e.certify(row("registered-later", { v: 1 }));
  assert.equal(e.epoch, 1);
  assert(e.accepts(a, c));
  assert(checkHead(head(20, null, 190, 290, e.epoch), 200, 19, 190, 1));
});
test("same-epoch registration cannot use an old head for a future accepted version", () => {
  const e = new EpochIssuer(),
    future = row("future", { v: 1 }, 21),
    c = e.certify(future);
  assert.equal(e.epoch, 1);
  assert(!e.acceptsAtHead(future, c, head(20, null, 100, 200, 1), 150));
  assert(e.acceptsAtHead(future, c, head(21, null, 100, 200, 1), 150));
});
test("current-epoch mutation and retirement invalidate old certificates", () => {
  const e = new EpochIssuer(),
    a = row("epoch-a", { v: 1 }),
    b = row("epoch-b", { v: 1 });
  const old = e.certify(a);
  e.certify(b);
  e.mutate(b);
  assert.equal(e.epoch, 2);
  assert(!e.accepts(a, old));
  e.retire(b.id);
  assert.equal(e.epoch, 2, "old-epoch tracking can be retired");
  const fresh = e.certify(a);
  e.retire(a.id);
  assert.equal(e.epoch, 3);
  assert(!e.accepts(a, fresh));
});
test("expiry alone does not require discarding reusable authenticators", () => {
  const e = new EpochIssuer(),
    a = row("expiry", { v: 1 }),
    c = e.certify(a),
    t = tree([a]);
  const p = fullProof(t, a);
  assert(!checkHead(head(10, null, 100, 200, 1), 200));
  assert(checkHead(head(11, null, 190, 290, 1), 200));
  assert(e.accepts(a, c));
  assert(checkHead(head(11, rootHash(t), 190, 290), 200));
  assert(same(rebuild(a, p), rootHash(t)));
});
test("persisting tracking prevents restart from reviving a changed certified fact", () => {
  const e = new EpochIssuer(),
    a = row("restart", { v: 1 }),
    c = e.certify(a);
  const stored = JSON.stringify({ epoch: e.epoch, tracked: [...e.tracked] });
  const lost = new EpochIssuer();
  lost.mutate(a);
  assert(
    lost.accepts(a, c),
    "unsafe counterexample: forgotten tracking permits the old certificate",
  );
  const restored = new EpochIssuer(),
    saved = JSON.parse(stored);
  restored.epoch = saved.epoch;
  restored.tracked = new Map(saved.tracked);
  restored.mutate(a);
  assert(!restored.accepts(a, c));
  assert(!checkHead(head(20, null, 100, 200, 1), 150, 20, 100, restored.epoch));
});
function refresh(n) {
  n.hash = digest(2, lift(n.left, n.depth + 1), lift(n.right, n.depth + 1));
  n.at.clear();
  return n;
}
function insert(n, r) {
  const d = common(n.key, r.key);
  if (d < n.depth) {
    const leaf = {
      depth: 256,
      key: r.key,
      row: r,
      hash: digest(1, r.key, r.commitment),
      at: new Map(),
    };
    const right = bit(r.key, d);
    return refresh({
      depth: d,
      key: right ? n.key : r.key,
      left: right ? n : leaf,
      right: right ? leaf : n,
      at: new Map(),
    });
  }
  assert(n.depth < 256, "duplicate insertion");
  if (bit(r.key, n.depth)) n.right = insert(n.right, r);
  else n.left = insert(n.left, r);
  return refresh(n);
}
function remove(n, key) {
  if (n.depth === 256) {
    assert(same(n.key, key));
    return null;
  }
  if (bit(key, n.depth)) n.right = remove(n.right, key);
  else n.left = remove(n.left, key);
  if (!n.left) return n.right;
  if (!n.right) return n.left;
  return refresh(n);
}
test("incremental tracked-map registration and removal match a fresh tree", () => {
  const a = row("tree-a", { v: 1 }),
    b = row("tree-b", { v: 1 }),
    c = row("tree-c", { v: 1 });
  const t = tree([a, b]);
  t.root = insert(t.root, c);
  assert(same(rootHash(t), rootHash(tree([a, b, c]))));
  t.root = remove(t.root, c.key);
  assert(same(rootHash(t), rootHash(tree([a, b]))));
});

const n = 16384,
  all = Array.from({ length: n }, (_, i) => row("life-" + i, { body: "x".repeat(500) }));
const t = tree(all),
  initialRoot = rootHash(t),
  order = shuffle(all);
const footprint = [];
for (const k of [8, 64, 1024, 8192]) {
  const selected = order.slice(0, k),
    nodes = witnesses(t, selected);
  const nodeBytes = [...nodes].reduce((s, [pos]) => s + 2 + pos.split(":")[1].length / 2 + 32, 0);
  footprint.push({
    cachedFacts: k,
    directLogicalBytes: 128 + k * 72,
    merkleSerializedSnapshotBytes: 160 + k * 32 + multi(t, selected).length,
    merkleIndexedSiblingPayloadBytes: 160 + k * 32 + nodeBytes,
    merkleIndependentPathBytes:
      160 + selected.reduce((s, r) => s + 32 + compact(fullProof(t, r)).length, 0),
    sharedSiblingNodes: nodes.size,
  });
}
const cached = order.slice(0, 1024),
  hot = cached.slice(0, 8),
  oldNodes = witnesses(t, cached);
const oldProofs = new Map(cached.map((r) => [r.id, fullProof(t, r)]));
const scenarios = [];
let storageUpdate;
for (const u of [1, 16, 128]) {
  const changedOld = order.slice(1024, 1024 + u);
  const changed = changedOld.map((r) => row(r.id, { body: "changed" }, 2));
  for (const r of changed) update(t.root, r);
  for (const sourceCount of [1, Math.min(8, u)].filter((v, i, a) => a.indexOf(v) === i)) {
    const sources = changed.slice(0, sourceCount),
      imported = new Map(oldNodes);
    const sourceCost = proofCost(t, sources, oldNodes, sources.length);
    for (const r of sources) learnPath(imported, r, fullProof(t, r));
    const missing = hot.filter(
      (r) =>
        !same(
          rebuild(
            r,
            Array.from(
              { length: 256 },
              (_, d) => imported.get(siblingPosition(r.key, d)) ?? empty[d + 1],
            ),
          ),
          rootHash(t),
        ),
    );
    const missingCost = proofCost(t, missing, imported);
    const f = frontier(t, cached);
    const changedF = [...f].filter(([k, h]) => !same(oldNodes.get(k), h));
    const patchLowerBound = changedF.reduce(
      (s, [pos]) => s + 2 + pos.split(":")[1].length / 2 + 32,
      160,
    );
    scenarios.push({
      kind: "currently-certified tracked edits",
      trackedEdits: u,
      newRecordPaths: sources.length,
      unchangedHotFacts: hot.length,
      hotFactsRepairedWithoutExtraProof: hot.length - missing.length,
      directEpochBytes: 128 + 64 * (sources.length + hot.length),
      merkleFullRefreshBytes: 160 + sourceCost.full + missingCost.full,
      merkleCacheAwareBytes: 160 + sourceCost.cacheAware + missingCost.cacheAware,
      directFullCacheRecertificationBytes: 128 + 64 * cached.length,
      merkleFullCachePatchLowerBoundBytes: patchLowerBound,
      directIssuerNewFactSignaturesForHotDemand: sources.length + hot.length,
    });
    if (u === 16 && sourceCount === 1) {
      const currentHot = witnesses(t, hot),
        currentAll = witnesses(t, cached);
      storageUpdate = {
        hot: [...currentHot].filter(([k, h]) => !same(oldNodes.get(k), h)),
        all: [...currentAll].filter(([k, h]) => !same(oldNodes.get(k), h)),
      };
    }
    for (const r of hot.slice(0, 3)) {
      let p = oldProofs.get(r.id);
      for (const source of sources) p = repair(r, p, source, fullProof(t, source));
      const maxSource = Math.max(...sources.map((s) => common(r.key, s.key)));
      const maxChanged = Math.max(...changed.map((s) => common(r.key, s.key)));
      assert.equal(same(rebuild(r, p), rootHash(t)), maxSource >= maxChanged);
    }
  }
  for (const r of changedOld) update(t.root, r);
  assert(same(rootHash(t), initialRoot));
}
cases.push(
  "repair coverage predictor agrees with cryptographic verification for 15 sampled targets",
);

const repairCoverage = [];
for (const u of [1, 16, 128])
  for (const count of [1, Math.min(8, u)].filter((v, i, a) => a.indexOf(v) === i)) {
    let repaired = 0,
      total = 0,
      batches = 0,
      successfulBatches = 0;
    for (let seed = 1; seed <= 20; seed++) {
      const a = shuffle(all, seed),
        changes = a.slice(0, u),
        sources = changes.slice(0, count),
        targets = a.slice(u, u + 64);
      const ok = targets.map(
        (r) =>
          Math.max(...sources.map((s) => common(r.key, s.key))) >=
          Math.max(...changes.map((s) => common(r.key, s.key))),
      );
      repaired += ok.filter(Boolean).length;
      total += ok.length;
      for (let i = 0; i < ok.length; i += 8) {
        batches++;
        if (ok.slice(i, i + 8).every(Boolean)) successfulBatches++;
      }
    }
    repairCoverage.push({
      trackedEdits: u,
      availableNewPaths: count,
      seeds: 20,
      unchangedFactsRepairPercent: +((100 * repaired) / total).toFixed(2),
      eightFactSetsFullyRepairPercent: +((100 * successfulBatches) / batches).toFixed(2),
    });
  }

const appended = Array.from({ length: 8 }, (_, i) => row("append-" + i, { v: 1 }));
for (const r of appended) t.root = insert(t.root, r);
const appendCost = proofCost(t, appended, oldNodes, appended.length);
for (const r of hot) {
  let p = oldProofs.get(r.id);
  for (const a of appended) p = repair(r, p, a, fullProof(t, a));
  assert(same(rebuild(r, p), rootHash(t)));
}
scenarios.push({
  kind: "register eight new facts, no existing certified mutation",
  newRecordPaths: 8,
  directEpochBytes: 128 + 64 * 8,
  merkleCacheAwareBytes: 160 + appendCost.cacheAware,
  merkleFullRefreshBytes: 160 + appendCost.full,
  hotFactsRepairedWithoutExtraProof: hot.length,
});
for (const r of appended) t.root = remove(t.root, r.key);
assert(same(rootHash(t), initialRoot));
cases.push(
  "all eight cached facts repair after append-only registration; direct epoch remains valid",
);

const nodeArray = [];
function storeNodes(n) {
  const id = nodeArray.length + 1,
    entry = {
      id,
      d: n.depth,
      k: n.key.toString("hex"),
      h: n.hash.toString("hex"),
      l: null,
      r: null,
    };
  nodeArray.push(entry);
  if (n.depth < 256) {
    entry.l = storeNodes(n.left);
    entry.r = storeNodes(n.right);
  }
  return id;
}
storeNodes(t.root);
const retainedNodes = witnesses(t, cached.slice(512));
const input = {
  all: all.map((r) => [
    r.key.toString("hex"),
    r.opening.toString("hex"),
    r.payload.toString("hex"),
  ]),
  cached: cached.map((r) => [r.key.toString("hex"), r.opening.toString("hex")]),
  hot: hot.map((r) => r.key.toString("hex")),
  nodes: [...oldNodes].map(([p, h]) => [p, h.toString("hex")]),
  authorityNodes: nodeArray,
  updates: Object.fromEntries(
    Object.entries(storageUpdate).map(([k, a]) => [k, a.map(([p, h]) => [p, h.toString("hex")])]),
  ),
  evictFacts: cached.slice(0, 512).map((r) => r.key.toString("hex")),
  evictNodes: [...oldNodes.keys()].filter((k) => !retainedNodes.has(k)),
};
const inputPath = dirname(output) + "/sqlite-input.json";
writeFileSync(inputPath, JSON.stringify(input));
const python = String.raw`
import json, sqlite3, os, sys, hashlib
from pathlib import Path
j=json.load(open(sys.argv[1])); base=Path(sys.argv[1]).parent/'sqlite-model'; base.mkdir(exist_ok=True)
def sig(k,e=1): return hashlib.sha512((k+str(e)).encode()).digest()
def initialise(name,ddl,fill):
 p=base/(name+'.sqlite'); p.unlink(missing_ok=True)
 for suffix in ['-wal','-shm']: Path(str(p)+suffix).unlink(missing_ok=True)
 c=sqlite3.connect(p); c.execute('PRAGMA page_size=4096'); c.executescript(ddl); fill(c); c.commit()
 return c,p
meta='CREATE TABLE meta(k TEXT PRIMARY KEY,v BLOB) WITHOUT ROWID;'
def finish(c,p):
 c.commit(); result={'bytes':c.execute('PRAGMA page_count').fetchone()[0]*4096,'freePages':c.execute('PRAGMA freelist_count').fetchone()[0]}; c.close(); return result
out={}
for cached_certs in [False,True]:
 ddl=meta+'CREATE TABLE tracking(k BLOB PRIMARY KEY,e INTEGER) WITHOUT ROWID;'
 if cached_certs: ddl+='CREATE TABLE certs(k BLOB PRIMARY KEY,e INTEGER,s BLOB) WITHOUT ROWID;'
 def fill(c):
  c.execute('INSERT INTO meta VALUES(?,?)',('head',bytes(128)))
  c.executemany('INSERT INTO tracking VALUES(?,1)',[(bytes.fromhex(k),) for k,_,_ in sorted(j['all'])])
  if cached_certs: c.executemany('INSERT INTO certs VALUES(?,1,?)',[(bytes.fromhex(k),sig(k)) for k,_,_ in sorted(j['all'])])
 c,p=initialise('authority-direct-'+str(cached_certs),ddl,fill); out['authorityDirectWithCertCache' if cached_certs else 'authorityDirectTrackingOnly']=finish(c,p)
ddl=meta+'CREATE TABLE facts(k BLOB PRIMARY KEY,o BLOB,p BLOB) WITHOUT ROWID; CREATE TABLE nodes(id INTEGER PRIMARY KEY,d INTEGER,k BLOB,h BLOB,l INTEGER,r INTEGER); CREATE UNIQUE INDEX node_lookup ON nodes(k,d);'
def fill_authority(c):
 c.execute('INSERT INTO meta VALUES(?,?)',('head',bytes(160)))
 c.executemany('INSERT INTO facts VALUES(?,?,?)',[(bytes.fromhex(k),bytes.fromhex(o),bytes.fromhex(p)) for k,o,p in sorted(j['all'])])
 c.executemany('INSERT INTO nodes VALUES(?,?,?,?,?,?)',[(n['id'],n['d'],bytes.fromhex(n['k']),bytes.fromhex(n['h']),n['l'],n['r']) for n in j['authorityNodes']])
c,p=initialise('authority-merkle',ddl,fill_authority); out['authorityMerkleCurrentGraph']=finish(c,p)
for mode in ['direct','merkle']:
 ddl=meta+('CREATE TABLE certs(k BLOB PRIMARY KEY,e INTEGER,s BLOB) WITHOUT ROWID;' if mode=='direct' else 'CREATE TABLE facts(k BLOB PRIMARY KEY,o BLOB) WITHOUT ROWID; CREATE TABLE witnesses(d INTEGER,p BLOB,h BLOB,PRIMARY KEY(d,p)) WITHOUT ROWID;')
 def fill_peer(c):
  c.execute('INSERT INTO meta VALUES(?,?)',('head',bytes(128 if mode=='direct' else 160)))
  if mode=='direct': c.executemany('INSERT INTO certs VALUES(?,1,?)',[(bytes.fromhex(k),sig(k)) for k,_ in sorted(j['cached'])])
  else:
   c.executemany('INSERT INTO facts VALUES(?,?)',[(bytes.fromhex(k),bytes.fromhex(o)) for k,o in sorted(j['cached'])])
   c.executemany('INSERT INTO witnesses VALUES(?,?,?)',[(int(p.split(':')[0]),bytes.fromhex(p.split(':')[1]),bytes.fromhex(h)) for p,h in sorted(j['nodes'])])
 for operation in ['renew','hot','all','evict']:
  c,p=initialise('peer-'+mode+'-'+operation,ddl,fill_peer); initial=c.execute('PRAGMA page_count').fetchone()[0]*4096
  c.execute('PRAGMA journal_mode=WAL'); c.execute('PRAGMA wal_autocheckpoint=0'); c.execute('PRAGMA wal_checkpoint(TRUNCATE)')
  c.execute('BEGIN')
  if operation!='evict': c.execute('UPDATE meta SET v=? WHERE k=?',(bytes([1])*(128 if mode=='direct' else 160),'head'))
  if operation=='evict':
   if mode=='direct': c.executemany('DELETE FROM certs WHERE k=?',[(bytes.fromhex(k),) for k in j['evictFacts']]); writes=len(j['evictFacts'])
   else:
    c.executemany('DELETE FROM facts WHERE k=?',[(bytes.fromhex(k),) for k in j['evictFacts']])
    c.executemany('DELETE FROM witnesses WHERE d=? AND p=?',[(int(p.split(':')[0]),bytes.fromhex(p.split(':')[1])) for p in j['evictNodes']]); writes=len(j['evictFacts'])+len(j['evictNodes'])
  elif operation!='renew':
   if mode=='direct':
    ids=j['hot'] if operation=='hot' else [k for k,_ in j['cached']]
    c.executemany('UPDATE certs SET e=2,s=? WHERE k=?',[(sig(k,2),bytes.fromhex(k)) for k in ids]); writes=len(ids)
   else:
    c.executemany('UPDATE witnesses SET h=? WHERE d=? AND p=?',[(bytes.fromhex(h),int(p.split(':')[0]),bytes.fromhex(p.split(':')[1])) for p,h in j['updates'][operation]]); writes=len(j['updates'][operation])
  else: writes=0
  c.commit(); wal=Path(str(p)+'-wal'); out['peer'+mode.title()+operation.title()]={'initialBytes':initial,'metadataRowsChanged':writes+(operation!='evict'),'walBytes':wal.stat().st_size if wal.exists() else 0,'pageSize':4096,'freePagesAfter':c.execute('PRAGMA freelist_count').fetchone()[0],'filePagesAfter':c.execute('PRAGMA page_count').fetchone()[0]}; c.close()
print(json.dumps(out))
`;
const storageRun = spawnSync("python3", ["-c", python, inputPath], {
  encoding: "utf8",
  timeout: 60000,
});
if (storageRun.status) throw Error(storageRun.stderr);
const storage = JSON.parse(storageRun.stdout);
const result = {
  scope:
    "Synthetic lifecycle accounting plus representative metadata-only SQLite fixtures. Not Jazz SQLite/Rust/WASM/network or a production format.",
  assumptions: {
    trackedFacts: n,
    peerCachedFacts: cached.length,
    hotFactsPerDemand: hot.length,
    scenarios:
      "One coalesced publication; fixed pre-existing key set except append. Tracked-edit rows were certified in the current direct epoch. No payload/identity/channel costs. Recertification may be lazy, not all cached facts every write.",
    cacheAware:
      "Encoding-cost model retaining proof shape and using cached-hash tokens. Requires sender to know/agree receiver cache material. Full-refresh column does not assume this optimisation.",
    patchLowerBound:
      "Ideal frontier hashes tailored to the receiver, plus positions/head. Excludes finding those hashes, inventory negotiation, pinned older roots and update dissemination.",
    storage:
      "One current metadata view, 4KiB pages. Includes synthetic keys/indexes but excludes app rows, COW/refcounts/pinned roots, GC implementation, encryption/identity state. WAL is a single sample transaction, not total I/O or production write amplification.",
  },
  checks: cases,
  footprint,
  scenarios,
  repairCoverage,
  stablePublication: {
    directBytes: 128,
    merkleBytes: 160,
    newFactSignatures: 0,
    explanation:
      "Applies to unchanged eligible state, including untracked writes, with retained proof caches.",
  },
  storage,
};
writeFileSync(output, JSON.stringify(result, null, 2) + "\n");
console.log(JSON.stringify(result, null, 2));

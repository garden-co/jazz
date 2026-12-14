// Isolated synthetic evaluation. These bytes are not a Jazz wire/storage format.
import assert from "node:assert/strict";
import { createHash, generateKeyPairSync, sign, verify } from "node:crypto";
import { mkdirSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";
import { performance } from "node:perf_hooks";
import { pathToFileURL } from "node:url";

const domain = Buffer.from("JazzPeerStateV1\0");
let hashCount = 0;
function digest(tag, ...parts) {
  hashCount++;
  const h = createHash("sha256")
    .update(domain)
    .update(Buffer.from([tag]));
  for (const p of parts) h.update(p);
  return h.digest();
}
const u64 = (n) => {
  const b = Buffer.alloc(8);
  b.writeBigUInt64LE(BigInt(n));
  return b;
};
const u32 = (n) => {
  const b = Buffer.alloc(4);
  b.writeUInt32LE(n);
  return b;
};
const bit = (key, d) => (key[d >>> 3] >>> (7 - (d & 7))) & 1;
const eq = (a, b) => a.equals(b);
const empty = Array(257);
empty[256] = digest(0);
for (let d = 255; d >= 0; d--) empty[d] = digest(2, empty[d + 1], empty[d + 1]);

function row(id, value, version = 1) {
  const uuid = createHash("sha256")
    .update("synthetic:" + id)
    .digest()
    .subarray(0, 16);
  const key = digest(3, u64(5), Buffer.from("facts"), uuid, u64(0));
  const bytes = Buffer.concat([uuid, u64(version), Buffer.from(JSON.stringify(value))]);
  // Deterministic openings are ONLY for reproducible synthetic inputs.
  const opening = digest(5, Buffer.from(id + ":" + version));
  const payload = digest(4, u32(1), u32(bytes.length), bytes);
  return {
    id,
    key,
    bytes,
    payload,
    opening,
    version,
    value,
    commitment: digest(6, opening, payload),
  };
}
function lift(n, target) {
  if (n.at.has(target)) return n.at.get(target);
  let h = n.hash;
  for (let d = n.depth - 1; d >= target; d--) {
    h = bit(n.key, d) ? digest(2, empty[d + 1], h) : digest(2, h, empty[d + 1]);
  }
  n.at.set(target, h);
  return h;
}
function tree(rows) {
  const a = [...rows].sort((x, y) => Buffer.compare(x.key, y.key));
  function build(lo, hi) {
    if (hi - lo === 1) {
      const r = a[lo];
      return {
        depth: 256,
        key: r.key,
        row: r,
        hash: digest(1, r.key, r.commitment),
        at: new Map(),
      };
    }
    let d = 0;
    while (d < 256 && bit(a[lo].key, d) === bit(a[hi - 1].key, d)) d++;
    assert(d < 256, "duplicate key");
    let split = lo;
    while (split < hi && !bit(a[split].key, d)) split++;
    const left = build(lo, split),
      right = build(split, hi);
    return {
      depth: d,
      key: a[lo].key,
      left,
      right,
      at: new Map(),
      hash: digest(2, lift(left, d + 1), lift(right, d + 1)),
    };
  }
  return { root: build(0, a.length), rows: a };
}
const rootHash = (t) => lift(t.root, 0);
function fullProof(t, r) {
  const out = Array.from({ length: 256 }, (_, d) => empty[d + 1]);
  let n = t.root;
  while (n.depth < 256) {
    const right = bit(r.key, n.depth);
    out[n.depth] = lift(right ? n.left : n.right, n.depth + 1);
    n = right ? n.right : n.left;
  }
  assert(eq(n.key, r.key));
  return out;
}
function rebuild(r, siblings, collect = false) {
  let h = digest(1, r.key, r.commitment);
  const path = collect ? Array(257) : null;
  if (path) path[256] = h;
  for (let d = 255; d >= 0; d--) {
    h = bit(r.key, d) ? digest(2, siblings[d], h) : digest(2, h, siblings[d]);
    if (path) path[d] = h;
  }
  return path || h;
}
function compact(siblings) {
  const bitmap = Buffer.alloc(32),
    hashes = [];
  siblings.forEach((h, d) => {
    if (!eq(h, empty[d + 1])) {
      bitmap[d >>> 3] |= 0x80 >>> (d & 7);
      hashes.push(h);
    }
  });
  return Buffer.concat([bitmap, ...hashes]);
}
function expand(bytes) {
  assert(bytes.length >= 32);
  let pos = 32;
  const out = empty.slice(1);
  for (let d = 0; d < 256; d++)
    if (bytes[d >>> 3] & (0x80 >>> (d & 7))) {
      assert(pos + 32 <= bytes.length);
      out[d] = bytes.subarray(pos, pos + 32);
      pos += 32;
      assert(!eq(out[d], empty[d + 1]), "non-canonical default");
    }
  assert.equal(pos, bytes.length);
  return out;
}
function multi(t, selected) {
  function visit(n, context, wanted) {
    if (!wanted.length) return Buffer.concat([Buffer.from([0]), lift(n, context)]);
    if (n.depth === 256) {
      assert.equal(wanted.length, 1);
      assert(eq(wanted[0].key, n.key));
      return Buffer.from([1]);
    }
    const l = wanted.filter((r) => !bit(r.key, n.depth)),
      r = wanted.filter((r) => bit(r.key, n.depth));
    return Buffer.concat([
      Buffer.from([2, n.depth]),
      visit(n.left, n.depth + 1, l),
      visit(n.right, n.depth + 1, r),
    ]);
  }
  return visit(t.root, 0, selected);
}
function verifyMulti(bytes, selected) {
  const a = [...selected].sort((x, y) => Buffer.compare(x.key, y.key));
  let pos = 0,
    index = 0;
  function read(context) {
    assert(pos < bytes.length);
    const tag = bytes[pos++];
    if (tag === 0) {
      assert(pos + 32 <= bytes.length);
      const h = bytes.subarray(pos, pos + 32);
      pos += 32;
      return { hash: h };
    }
    if (tag === 1) {
      assert(index < a.length);
      const r = a[index++];
      const n = { depth: 256, key: r.key, hash: digest(1, r.key, r.commitment), at: new Map() };
      return { hash: lift(n, context), key: r.key };
    }
    assert.equal(tag, 2);
    assert(pos < bytes.length);
    const d = bytes[pos++];
    assert(d >= context && d < 256);
    const l = read(d + 1),
      r = read(d + 1);
    const key = l.key || r.key;
    assert(key, "unnecessary expanded branch");
    for (const [child, direction] of [
      [l, 0],
      [r, 1],
    ])
      if (child.key) {
        assert.equal(bit(child.key, d), direction);
        for (let j = context; j < d; j++) assert.equal(bit(child.key, j), bit(key, j));
      }
    return {
      hash: lift({ depth: d, key, hash: digest(2, l.hash, r.hash), at: new Map() }, context),
      key,
    };
  }
  const result = read(0);
  assert.equal(pos, bytes.length);
  assert.equal(index, a.length);
  return result.hash;
}
function update(n, r) {
  if (n.depth === 256) {
    assert(eq(n.key, r.key));
    n.row = r;
    n.hash = digest(1, r.key, r.commitment);
  } else {
    update(bit(r.key, n.depth) ? n.right : n.left, r);
    n.hash = digest(2, lift(n.left, n.depth + 1), lift(n.right, n.depth + 1));
  }
  n.at.clear();
}
function repair(oldRow, oldProof, changedRow, newProof) {
  let d = 0;
  while (d < 256 && bit(oldRow.key, d) === bit(changedRow.key, d)) d++;
  assert(d < 256);
  const out = [...oldProof];
  for (let j = 0; j < d; j++) out[j] = newProof[j];
  out[d] = rebuild(changedRow, newProof, true)[d + 1];
  return out;
}
const { privateKey, publicKey } = generateKeyPairSync("ed25519");
const namespace = Buffer.alloc(16, 7),
  generation = 1;
let authorityAvailable = true;
function issuerSign(body) {
  assert(authorityAvailable, "authority signing is offline");
  return sign(null, body, privateKey);
}
function factBody(r, cut, ns = namespace) {
  return Buffer.concat([
    Buffer.from("EVAL-FACT@CUT\0"),
    ns,
    u64(generation),
    u64(cut),
    r.key,
    r.payload,
  ]);
}
const attest = (r, cut) => issuerSign(factBody(r, cut));
const checkFact = (r, cut, sig, ns) => verify(null, factBody(r, cut, ns), publicKey, sig);
function head(cut, root = null, issued = 100, expires = 200, revision = cut) {
  const body = Buffer.concat([
    Buffer.from("EVALHEAD"),
    namespace,
    u64(generation),
    u64(revision),
    u64(cut),
    u64(issued),
    u64(expires),
    ...(root ? [root] : []),
  ]);
  return { cut, revision, root, issued, expires, body, signature: issuerSign(body) };
}
function checkHead(h, now, minCut = 0, observedTime = 0, minRevision = 0) {
  const expected = Buffer.concat([
    Buffer.from("EVALHEAD"),
    namespace,
    u64(generation),
    u64(h.revision),
    u64(h.cut),
    u64(h.issued),
    u64(h.expires),
    ...(h.root ? [h.root] : []),
  ]);
  return (
    eq(h.body, expected) &&
    now >= observedTime &&
    now >= h.issued &&
    now < h.expires &&
    h.cut >= minCut &&
    h.revision >= minRevision &&
    verify(null, h.body, publicKey, h.signature)
  );
}

export function runEvaluation() {
  const cases = [];
  function test(name, fn) {
    fn();
    cases.push(name);
  }
  test("compact proof preserves original 256-level root, rejects trailing/truncated bytes", () => {
    const rs = Array.from({ length: 64 }, (_, i) => row("c" + i, { i })),
      t = tree(rs);
    for (const r of rs) {
      const p = compact(fullProof(t, r));
      assert(eq(rebuild(r, expand(p)), rootHash(t)));
      assert.throws(() => expand(Buffer.concat([p, Buffer.from([0])])));
      assert.throws(() => expand(p.subarray(0, -1)));
    }
  });
  test("multiproof matches original root for every non-empty subset of eight facts", () => {
    const rs = Array.from({ length: 8 }, (_, i) => row("m" + i, { i })),
      t = tree(rs);
    for (let mask = 1; mask < 256; mask++) {
      const a = rs.filter((_, i) => mask & (1 << i));
      const p = multi(t, a);
      assert(eq(verifyMulti(p, a), rootHash(t)));
      assert.throws(() => verifyMulti(Buffer.concat([p, Buffer.from([0])]), a));
    }
  });
  test("changed payload, wrong identity, wrong cut and wrong namespace fail", () => {
    const a = row("a", { v: 1 }),
      b = row("b", { v: 1 }),
      t = tree([a, b]),
      p = fullProof(t, a);
    const changed = row("a", { v: 2 }, 2);
    assert(!eq(rebuild(changed, p), rootHash(t)));
    assert(!eq(rebuild(b, p), rootHash(t)));
    const sig = attest(a, 10);
    assert(checkFact(a, 10, sig));
    assert(!checkFact(changed, 10, sig));
    assert(!checkFact(a, 11, sig));
    assert(!checkFact(a, 10, sig, Buffer.alloc(16, 8)));
  });
  test("same-cut freshness renews without new direct fact signatures or Merkle paths", () => {
    const r = row("renew", { v: 1 }),
      t = tree([r]),
      sig = attest(r, 10),
      p = compact(fullProof(t, r));
    assert(!checkHead(head(10), 200));
    assert(checkHead(head(10, null, 190, 290), 200));
    assert(checkFact(r, 10, sig));
    assert(checkHead(head(10, rootHash(t), 190, 290), 200));
    assert(eq(rebuild(r, expand(p)), rootHash(t)));
  });
  test("exact expiry and known newer cut refuse either view", () => {
    for (const root of [null, Buffer.alloc(32)]) {
      const h = head(10, root);
      assert(checkHead(h, 199));
      assert(!checkHead(h, 200));
      assert(!checkHead(h, 150, 11));
    }
  });
  test("clock rollback and edits to signed-head metadata refuse either view", () => {
    for (const root of [null, Buffer.alloc(32)]) {
      const h = head(10, root);
      assert(!checkHead(h, 150, 0, 180));
      assert(!checkHead({ ...h, cut: 11 }, 150));
      assert(!checkHead({ ...h, expires: 300 }, 250));
    }
  });
  test("new unrelated accepted cut reuses root/path but requires new direct fact attestation", () => {
    const r = row("unchanged", { member: true }),
      t = tree([r]),
      old = attest(r, 10),
      p = compact(fullProof(t, r));
    assert(checkHead(head(11, rootHash(t)), 150));
    assert(eq(rebuild(r, expand(p)), rootHash(t)));
    assert(!checkFact(r, 11, old));
    assert(checkFact(r, 11, attest(r, 11)));
  });
  test("new data from a peer repairs unchanged membership with no authority fact signature", () => {
    const member = row("member", { project: "P", active: true }),
      oldDoc = row("doc", { text: "old" }),
      extra = row("extra", { v: 1 });
    const t = tree([member, oldDoc, extra]),
      oldProof = fullProof(t, member),
      oldSig = attest(member, 10);
    const doc = row("doc", { text: "new" }, 2);
    update(t.root, doc);
    const published = head(11, rootHash(t)),
      newProof = fullProof(t, doc),
      newDocSig = attest(doc, 11);
    authorityAvailable = false;
    try {
      assert.throws(() => attest(member, 11));
      assert(checkHead(published, 150));
      assert(checkFact(doc, 11, newDocSig));
      const repaired = repair(member, oldProof, doc, newProof);
      assert(eq(rebuild(member, repaired), published.root));
      assert(!checkFact(member, 11, oldSig));
    } finally {
      authorityAvailable = true;
    }
  });
  test("a newly inserted accepted record also repairs unchanged membership", () => {
    const member = row("insert-member", { member: true }),
      before = row("insert-before", { v: 1 });
    const old = tree([member, before]),
      p = fullProof(old, member),
      added = row("insert-new", { v: 2 });
    const next = tree([member, before, added]);
    assert(eq(rebuild(member, repair(member, p, added, fullProof(next, added))), rootHash(next)));
  });
  test("insufficient update paths fail closed until the missing authorised path arrives", () => {
    const member = row("partial-member", { member: true });
    let doc, other;
    for (let i = 0; i < 256 && (!doc || !other); i++) {
      const r = row("partial-" + i, { v: 1 });
      if (bit(r.key, 0) === bit(member.key, 0)) other ??= r;
      else doc ??= r;
    }
    assert(doc && other);
    const t = tree([member, doc, other]),
      p = fullProof(t, member);
    const newDoc = row(doc.id, { v: 2 }, 2),
      newOther = row(other.id, { v: 2 }, 2);
    update(t.root, newDoc);
    update(t.root, newOther);
    const partial = repair(member, p, newDoc, fullProof(t, newDoc));
    assert(!eq(rebuild(member, partial), rootHash(t)));
    assert(
      eq(rebuild(member, repair(member, partial, newOther, fullProof(t, newOther))), rootHash(t)),
    );
  });
  test("atomic membership revocation plus document move cannot manufacture a grant", () => {
    const member = row("member", { project: "P", active: true }),
      doc = row("doc", { project: "Q" });
    const denied = row("member", { project: "P", active: false }, 2),
      moved = row("doc", { project: "P" }, 2);
    const allows = (d, m) => m.value.active && d.value.project === m.value.project;
    assert(!allows(doc, member));
    assert(!allows(moved, denied));
    assert(allows(moved, member));
    assert(checkFact(member, 0, attest(member, 0)));
    assert(checkFact(moved, 0, attest(moved, 0)));
    const oldSig = attest(member, 10),
      t = tree([member, doc]),
      p = fullProof(t, member);
    update(t.root, denied);
    update(t.root, moved);
    assert(!checkFact(member, 11, oldSig));
    assert(!eq(rebuild(member, repair(member, p, moved, fullProof(t, moved))), rootHash(t)));
    const deleted = tree([moved]);
    assert(
      !eq(rebuild(member, repair(member, p, moved, fullProof(deleted, moved))), rootHash(deleted)),
    );
  });

  const matrix = [],
    authorityModel = [];
  for (const n of [1024, 16384]) {
    const rows = Array.from({ length: n }, (_, i) => row("r" + i, { body: "x".repeat(1000) }));
    hashCount = 0;
    const start = performance.now(),
      t = tree(rows);
    rootHash(t);
    const buildMs = performance.now() - start,
      buildHashes = hashCount;
    const ordered = [...rows];
    let seed = 42;
    for (let i = ordered.length - 1; i; i--) {
      seed = (Math.imul(seed, 1664525) + 1013904223) >>> 0;
      const j = seed % (i + 1);
      [ordered[i], ordered[j]] = [ordered[j], ordered[i]];
    }
    for (const k of [1, 8, 64, 512, n]) {
      const selected = ordered.slice(0, k),
        mp = multi(t, selected);
      const scalarBytes = selected.reduce((s, r) => s + 32 + compact(fullProof(t, r)).length, 0);
      hashCount = 0;
      assert(eq(verifyMulti(mp, selected), rootHash(t)));
      const verifyHashes = hashCount;
      matrix.push({
        trackedFacts: n,
        requestedFacts: k,
        directAuthenticatorBytes: 128 + 64 * k,
        compactIndividualBytes: 160 + scalarBytes,
        compactMultiproofBytes: 160 + 32 * k + mp.length,
        merkleVerifyHashes: verifyHashes,
        directVerifySignatures: k + 1,
        merkleVerifySignatures: 1,
      });
    }
    const changed = row(t.rows[0].id, { body: "changed" }, 2);
    let node = t.root,
      changedNodes = 1;
    while (node.depth < 256) {
      changedNodes++;
      node = bit(changed.key, node.depth) ? node.right : node.left;
    }
    hashCount = 0;
    update(t.root, changed);
    rootHash(t);
    const updateHashes = hashCount;
    authorityModel.push({
      trackedFacts: n,
      physicalTreeNodes: 2 * n - 1,
      changedPhysicalNodes: changedNodes,
      buildHashes,
      updateHashes,
      note: "In-memory compressed-node model counts, not SQLite rows, file bytes or I/O",
    });
    console.log(
      JSON.stringify({
        progress: "tree complete",
        n,
        buildMs: +buildMs.toFixed(1),
        buildHashes,
        updateHashes,
      }),
    );
  }

  function measure(fn, count) {
    for (let i = 0; i < 50; i++) fn();
    const samples = [];
    for (let j = 0; j < 5; j++) {
      const t = performance.now();
      for (let i = 0; i < count; i++) fn();
      samples.push(((performance.now() - t) * 1000) / count);
    }
    samples.sort((a, b) => a - b);
    return {
      medianUs: +samples[2].toFixed(3),
      minUs: +samples[0].toFixed(3),
      maxUs: +samples[4].toFixed(3),
      iterationsPerSample: count,
    };
  }
  const message = Buffer.alloc(104, 7),
    signature = sign(null, message, privateKey),
    block = Buffer.alloc(65, 8);
  const primitives = {
    ed25519Sign: measure(() => sign(null, message, privateKey), 2000),
    ed25519Verify: measure(() => {
      assert(verify(null, message, publicKey, signature));
    }, 2000),
    sha256: measure(() => createHash("sha256").update(block).digest(), 100000),
  };
  const result = {
    scope:
      "Synthetic Node/OpenSSL primitive and byte model; not Jazz/Rust/WASM/SQLite/network performance or a production format",
    environment: {
      node: process.version,
      openssl: process.versions.openssl,
      platform: process.platform,
      arch: process.arch,
    },
    packetAccounting:
      "Record bytes/common row framing excluded from both. Direct:128B common signed head +64B per fact. Merkle:160B signed head +32B private opening per fact + proof. Exact sparse-root hash geometry retained; unary tree storage compressed. Synthetic deterministic inputs only.",
    checks: cases,
    matrix,
    authorityModel,
    primitives,
  };
  const output = process.argv[2] ?? "/private/tmp/jazz-p2p-proof-comparison/results.json";
  mkdirSync(dirname(output), { recursive: true });
  writeFileSync(output, JSON.stringify(result, null, 2) + "\n");
  console.log(JSON.stringify(result, null, 2));
}

export {
  row,
  tree,
  rootHash,
  fullProof,
  compact,
  expand,
  multi,
  verifyMulti,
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
};

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) runEvaluation();

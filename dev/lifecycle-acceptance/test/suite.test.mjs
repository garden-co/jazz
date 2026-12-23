// The harness must not pass what it didn't see. No network, nothing installed: `node --test`.
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { isJazzName } from "../build/names.mjs";
import { LANGS } from "../lib/common.mjs";
import { checkFiles, checkManifest, checkRun } from "../lib/provenance.mjs";
import { ANDROID_RULES, judgeAndroid, unlistedRules } from "../suite/android-rules.mjs";
import { closed, storeHeld } from "../suite/errors.mjs";
import { Proxy } from "../suite/proxy.mjs";
import { redact } from "../suite/redact.mjs";
import { Broken, Round } from "../suite/round.mjs";
import { RULES } from "../suite/rules/index.mjs";

const here = fileURLToPath(new URL(".", import.meta.url));
const sha = "a".repeat(40);
const want = { sha, run: "7", repo: "garden-co/jazz" };
const goodRun = {
  id: 7,
  head_sha: sha,
  event: "push",
  path: ".github/workflows/release-artifacts.yml",
  conclusion: "success",
  repository: { full_name: want.repo },
  head_repository: { full_name: want.repo },
};

test("provenance fails closed", () => {
  checkRun(goodRun, want);
  checkRun({ ...goodRun, event: "workflow_dispatch" }, want);
  for (const wrong of [
    { head_sha: "b".repeat(40) },
    { event: "pull_request" },
    { path: ".github/workflows/lifecycle-acceptance.yml" },
    { conclusion: "failure" },
    { head_repository: { full_name: "someone/jazz" } },
    { head_repository: null },
    { id: 8 },
  ])
    assert.throws(() => checkRun({ ...goodRun, ...wrong }, want), undefined, JSON.stringify(wrong));

  const manifest = {
    schema: 1,
    sha,
    tree: "c".repeat(40),
    run_id: 7,
    repository: want.repo,
    workflow: "release-artifacts.yml",
    version: "2.0.0-beta.0",
    files: [{ artifact: "a", path: "x", sha256: "1" }],
  };
  checkManifest(manifest, want);
  assert.throws(() => checkManifest({ ...manifest, sha: "b".repeat(40) }, want));
  assert.throws(() => checkManifest({ ...manifest, run_id: 9 }, want));
  checkFiles(manifest, "a", new Map([["x", "1"]]));
  assert.throws(() => checkFiles(manifest, "a", new Map([["x", "2"]])), /sha256/);
  assert.throws(() => checkFiles(manifest, "a", new Map()), /missing/);
  assert.throws(() => checkFiles(manifest, "a", new Map([["x", "1"], ["y", "1"]])), /not in the manifest/);
  assert.throws(() => checkFiles(manifest, "b", new Map()), /lists nothing/);
});

test("the blocking registry's names", () => {
  for (const name of ["jazz-tools", "jazz-napi", "@garden-co/jazz-napi-linux-x64-gnu", "create-jazz"]) assert.ok(isJazzName(name));
  for (const name of ["hono", "tsx", "@hono/node-server"]) assert.ok(!isJazzName(name));
});

test("errors match by kind alone, and only the expected one", () => {
  assert.ok(storeHeld.matches({ kind: "StoreHeld", msg: "" }, "rust"));
  for (const lang of ["go", "swift"]) assert.ok(storeHeld.matches({ kind: "refused", msg: "anything" }, lang));
  assert.ok(storeHeld.matches({ kind: "Refused", msg: "" }, "kotlin"));
  assert.ok(!storeHeld.matches({ kind: "Jazz", msg: "database is locked" }, "rust"));
  assert.ok(!storeHeld.matches({ kind: "Refused", msg: "the local store is held" }, "rust"));
  assert.ok(!storeHeld.matches({ kind: "io", msg: "the local store is held" }, "go"));
  assert.ok(!storeHeld.matches({ kind: "Io", msg: "database is locked" }, "kotlin"));
  assert.ok(!storeHeld.matches({ kind: "harness.timeout", msg: "" }, "kotlin"));
  assert.ok(closed.matches({ kind: "Stopped" }, "rust") && !closed.matches({ kind: "Replaced" }, "rust"));
  assert.ok(closed.matches({ kind: "closed" }, "swift") && !closed.matches({ kind: "replaced" }, "swift"));
  assert.ok(!closed.matches({ kind: "harness.timeout" }, "go"));
});

for (const [fake, ids] of [
  ["yes", ["persist.clean-exit", "persist.sigkill", "store.second-open", "store.second-open.race", "close.ends-waits", "close.drain", "close.session", "signout.derived", "signout.client-ends", "cancel.sync.refuse"]],
  ["throws", ["store.second-open", "store.second-open.race"]],
  // A binding without the as-of API fails the as-of rules: it isn't a gap.
  ["yes", ["read.as-of", "read.as-of.needs-server"]],
  ["no-asof", ["read.as-of", "read.as-of.needs-server"]],
])
  for (const id of ids)
    test(`a driver where ${{ yes: "everything works", throws: "an open throws something", "no-asof": "there's no as-of API" }[fake]} fails ${id}`, async () => {
      const driver = { cmd: [process.execPath, join(here, "fake-driver.mjs")], env: { FAKE: fake } };
      const round = new Round({ lang: "go", driver, stack: { appId: "app", backendPort: 9, token: async () => "t" } }, 0);
      try {
        await assert.rejects(RULES.find((rule) => rule.id === id).run(round), Broken);
      } finally {
        await round.cleanup();
      }
    });

test("a proxy's port can't be taken as an ephemeral one while it refuses", async () => {
  const proxies = await Promise.all(Array.from({ length: 20 }, () => Proxy.start(9)));
  try {
    for (const proxy of proxies) {
      assert.ok(proxy.port >= 10_000 && proxy.port < 32_768, String(proxy.port));
      await proxy.refuse();
      await proxy.up();
    }
    assert.equal(new Set(proxies.map((proxy) => proxy.port)).size, proxies.length);
  } finally {
    for (const proxy of proxies) await proxy.stop();
  }
});

test("the proxy's outages are real", async () => {
  const server = createServer((socket) => socket.on("error", () => {}).pipe(socket)).listen(0, "127.0.0.1");
  await once(server, "listening");
  const proxy = await Proxy.start(server.address().port);
  const answered = () =>
    fetchEcho(proxy.port).then(
      (bytes) => bytes === "ping",
      () => false,
    );
  try {
    assert.ok(await answered());
    await proxy.refuse();
    await assert.rejects(fetchEcho(proxy.port), /ECONNREFUSED/);
    await proxy.hole();
    assert.equal(await fetchEcho(proxy.port), "no answer");
    await proxy.up();
    assert.ok(await answered());
  } finally {
    await proxy.stop();
    server.close();
  }
});

async function fetchEcho(port) {
  const { createConnection } = await import("node:net");
  const socket = createConnection(port, "127.0.0.1");
  try {
    await once(socket, "connect");
    const data = once(socket, "data").then(([bytes]) => String(bytes), () => "no answer");
    socket.write("ping");
    let timer;
    const late = new Promise((resolve) => (timer = setTimeout(() => resolve("no answer"), 300)));
    return await Promise.race([data, late]).finally(() => clearTimeout(timer));
  } finally {
    socket.destroy();
  }
}

test("the Android leg", () => {
  const head = "testing jazz-kotlin-android 2.0.0-beta.1: f00  /repo/x.aar\n";
  const rules = (outcomes) =>
    `${head}r1 RULE persist.reopen.device PASS: logcat, not the summary\n--- rules, jazz-kotlin-android 2.0.0-beta.1\n` +
    Object.entries(outcomes).map(([id, o]) => `RULE ${id} ${o}: detail${id === "offline.bearer-open" ? " (observe only)" : ""}`).join("\n");
  const options = { aarSha256: "f00", version: "2.0.0-beta.1", code: 1 };
  const all = Object.fromEntries(ANDROID_RULES.map(({ id }) => [id.replace(/^android\.(?!memory)/, ""), "PASS"]));
  const by = (log, more) => Object.fromEntries(judgeAndroid(log, { ...options, ...more }).map((r) => [r.id, r.status]));

  const green = by(rules(all), { code: 0 });
  assert.equal(green["android.persist.reopen.device"], "PASS");
  assert.equal(green["android.store.second-open"], "PASS", "decided for beta.1");
  assert.equal(green["android.store.per-account"], "NOT_COVERED", "no such check");
  assert.equal(by(rules({ ...all, "persist.reopen.device": "BLOCKED" }))["android.persist.reopen.device"], "FAIL", "BLOCKED is a FAIL");
  assert.equal(by(rules({ ...all, "persist.reopen.device": "FAIL" }))["android.persist.reopen.device"], "FAIL");
  const missing = { ...all };
  delete missing["sync.offline-write"];
  assert.equal(by(rules(missing))["android.sync.offline-write"], "FAIL", "a rule not reported");
  assert.deepEqual(unlistedRules(rules(all)), []);
  assert.deepEqual(unlistedRules(rules({ ...all, "new.rule": "FAIL" })), ["new.rule"], "a rule nothing scores");
  assert.equal(by(rules({ ...all, "text-merge.corpus": "FAIL" }))["android.text-merge.corpus"], "FAIL");
  assert.equal(by(`${head}r1 RULE android.memory PASS: x\n`)["android.memory"], "FAIL", "only the summary counts");
  assert.ok(Object.values(by(rules(all), { aarSha256: "other" })).every((s) => s === "FAIL"), "another AAR");
  assert.equal(by(rules({ ...all, "store.second-open": "BLOCKED" }))["android.store.second-open"], "FAIL");
});

function verdict(edit, mustFail = []) {
  const dir = mkdtempSync(join(tmpdir(), "la-verdict-"));
  try {
    const results = new Map();
    for (const lang of [...LANGS, "android"]) {
      const rules = (lang === "android" ? ANDROID_RULES : RULES).map(({ id, rounds = 1 }) => ({
        id,
        status: "PASS",
        rounds,
        passed: rounds,
        failures: {},
      }));
      results.set(lang, {
        name: "c", lang, sha, run: "7", ms: 1, review: "reviewed", results: rules, version: "2.0.0-beta.1",
        resolved: [{ what: "jazz-app-support-2.0.0-beta.1.crate" }, { what: "github.com/x/v2@v2.0.0-beta.1.zip" }],
      });
    }
    edit(results);
    for (const [lang, result] of results) writeFileSync(join(dir, `c-${lang}.json`), JSON.stringify(result));
    const env = { ...process.env, CANDIDATES: JSON.stringify([{ name: "c", sha, run: "7", mustFail }]) };
    delete env.GITHUB_STEP_SUMMARY;
    return spawnSync(process.execPath, [join(here, "..", "verdict.mjs"), dir], { env, encoding: "utf8" });
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

test("the verdict fails closed", () => {
  assert.equal(verdict(() => {}).status, 0);
  assert.equal(verdict((results) => results.delete("go")).status, 1, "a language without results");
  assert.equal(verdict((results) => results.delete("android")).status, 1, "no Android results");
  assert.equal(verdict((results) => results.get("rust").results.pop()).status, 1, "a rule without a result");
  assert.equal(verdict((results) => (results.get("go").sha = "b".repeat(40))).status, 1, "another candidate's results");

  assert.equal(verdict((results) => (results.get("go").results[1].passed = 1)).status, 1, "a PASS of too few rounds");
  const gap = verdict((results) => (results.get("go").results[1].status = "NOT_COVERED"));
  assert.match(gap.stdout, /VERDICT c INCOMPLETE/, "a gap no rule declares");

  // A leg that resolved another version (a registry fallback) blocks.
  const fallback = verdict((results) => (results.get("go").resolved = [{ what: "github.com/x/v2@v2.0.0-beta.0.zip" }]));
  assert.equal(fallback.status, 1);
  assert.match(fallback.stdout, /VERSION_WRONG c go resolved 2\.0\.0-beta\.0 \(candidate 2\.0\.0-beta\.1\)/);
  assert.equal(verdict((results) => (results.get("rust").resolved = [])).status, 1, "no version resolved");

  // A known issue's FAIL blocks nothing; any other FAIL does.
  const knownIndex = RULES.findIndex((rule) => rule.id === "close.ends-waits");
  const knownFail = verdict((results) => (results.get("go").results[knownIndex].status = "FAIL"));
  assert.match(knownFail.stdout, /KNOWN_ISSUE c go close\.ends-waits/);
  assert.match(knownFail.stdout, /BLOCKING c 0: none/);
  assert.equal(knownFail.status, 0);
  // An exact known issue covers its language and its failure only.
  const derivedIndex = RULES.findIndex((rule) => rule.id === "signout.derived");
  const derived = (lang, ...tags) =>
    verdict((results) =>
      Object.assign(results.get(lang).results[derivedIndex], { status: "FAIL", passed: 0, failures: Object.fromEntries(tags.map((tag) => [tag, { count: 1, example: tag }])) }),
    );
  const refused = "signOut on a session's handle: Refused, expected not supported";
  assert.match(derived("kotlin", refused).stdout, /KNOWN_ISSUE c kotlin signout\.derived/);
  assert.match(derived("kotlin", refused).stdout, /BLOCKING c 0: none/);
  assert.equal(derived("go", refused).status, 1, "another language");
  assert.equal(derived("kotlin", "the handle closed").status, 1, "another failure");
  assert.equal(derived("kotlin", refused, "the handle closed").status, 1, "another failure beside it");
  const otherIndex = RULES.findIndex((rule) => rule.id === "persist.sigkill");
  assert.equal(verdict((results) => (results.get("go").results[otherIndex].status = "FAIL")).status, 1);

  const undecided = RULES.findIndex((rule) => rule.basis === "pending");
  const incomplete = verdict((results) => (results.get("go").results[undecided].status = "NOT_COVERED"));
  assert.equal(incomplete.status, 1);
  assert.match(incomplete.stdout, /VERDICT c INCOMPLETE/);

  // An Android control holds only if the test ran the rule and it failed: not if the app didn't build.
  const androidFail = (why) => (results) => {
    const r = results.get("android").results.find((x) => x.id === "android.offline.bearer-open");
    Object.assign(r, { status: "FAIL", observed: "FAIL", why });
  };
  const ran = verdict(androidFail("FAIL: opened offline without a sign-in"), ["android.offline.bearer-open"]);
  assert.match(ran.stdout, /CONTROL_OK c android android\.offline\.bearer-open/);
  for (const why of ["not reported (exit 1, no rules summary)", "BLOCKED: write failed first", "the emulator test didn't test the candidate's AAR"]) {
    const hollow = verdict(androidFail(why), ["android.offline.bearer-open"]);
    assert.match(hollow.stdout, /CONTROL_BROKEN c android android\.offline\.bearer-open is FAIL without running/, why);
    assert.equal(hollow.status, 1);
  }

  const control = verdict(() => {}, ["store.second-open"]);
  assert.equal(control.status, 1);
  assert.match(control.stdout, /CONTROL_BROKEN c rust store\.second-open /);
  // A pending rule's control is what it observed.
  const pendingIndex = RULES.findIndex((rule) => rule.id === "store.second-open");
  const observedFail = verdict((results) => {
    for (const lang of LANGS) Object.assign(results.get(lang).results[pendingIndex], { status: "NOT_COVERED", observed: "FAIL" });
  }, ["store.second-open"]);
  assert.match(observedFail.stdout, /CONTROL_OK c go store\.second-open/);
  assert.doesNotMatch(observedFail.stdout, /CONTROL_BROKEN/);
  // Swift and Kotlin declare that close takes no timeout: they aren't held to that rule's control.
  const drainIndex = RULES.findIndex((rule) => rule.id === "close.drain");
  const declared = verdict((results) => {
    for (const lang of LANGS) results.get(lang).results[drainIndex].status = ["swift", "kotlin"].includes(lang) ? "NOT_COVERED" : "FAIL";
  }, ["close.drain"]);
  assert.doesNotMatch(declared.stdout, /CONTROL_BROKEN/);
  assert.match(declared.stdout, /CONTROL_OK c go close\.drain/);
});

test("secrets don't reach a log", () => {
  const key = `jazz-auth-v1:${"k".repeat(43)}`;
  const token = `eyJ${"h".repeat(20)}.${"p".repeat(20)}.${"s".repeat(20)}`;
  const out = redact(`key ${key} token ${token} adminSecret: abc123`);
  for (const secret of [key, token, "abc123"]) assert.ok(!out.includes(secret), secret);
});

test("a run exception is scoped and exact", async () => {
  const { checkJobs, checkSums, findException } = await import("../lib/provenance.mjs");
  const ex = { run: "5", sha: "a".repeat(40), label: "x", jobs: { Rivet: "failure", Manifest: "skipped" } };
  assert.equal(findException([ex], { sha: "a".repeat(40), run: 5 }), ex);
  assert.equal(findException([ex], { sha: "b".repeat(40), run: 5 }), undefined);
  assert.equal(findException([ex], { sha: "a".repeat(40), run: 6 }), undefined);
  const ok = [{ name: "A", conclusion: "success", status: "completed" }, { name: "Rivet", conclusion: "failure", status: "completed" }, { name: "Manifest", conclusion: "skipped", status: "completed" }];
  assert.equal(checkJobs(ok, ex), 2);
  assert.throws(() => checkJobs([...ok, { name: "B", conclusion: "failure", status: "completed" }], ex));
  assert.throws(() => checkJobs(ok.slice(0, 2), ex));
  assert.throws(() => checkJobs(ok.map((j) => (j.name === "Manifest" ? { ...j, conclusion: "cancelled" } : j)), ex));
  const h = "c".repeat(64);
  const found = new Map([["SUMS", "x"], ["a.tgz", h]]);
  assert.equal(checkSums(`${h}  a.tgz\n`, "art", "SUMS", found), 1);
  assert.throws(() => checkSums(`${"d".repeat(64)}  a.tgz\n`, "art", "SUMS", found));
  assert.throws(() => checkSums(`${h}  a.tgz\n`, "art", "SUMS", new Map([...found, ["extra", h]])));
  assert.throws(() => checkSums("", "art", "SUMS", found));
});

test("an allowed unlisted file is named, not a pattern", async () => {
  const { checkSums } = await import("../lib/provenance.mjs");
  const h = "c".repeat(64);
  const found = new Map([["SUMS", "x"], ["a.tgz", h], ["r.json", h]]);
  assert.equal(checkSums(`${h}  a.tgz\n`, "art", "SUMS", found, ["r.json"]), 1);
  assert.throws(() => checkSums(`${h}  a.tgz\n`, "art", "SUMS", found, ["other.json"]));
});

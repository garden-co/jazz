// Reads as of an earlier time (the time-travel reads stack, jazz#6730–6732): the native "as-of"
// gates #review-loop asked for on beta.11, in Swift, Kotlin and Go, on the released bindings.
// A binding without the API answers driver.unsupported: here that FAILs, it isn't a gap.
import { Broken, equal, show, value } from "../round.mjs";

const NOT_HERE = { rust: "the as-of gates asked for are Swift, Kotlin and Go" };

function must(reply, step) {
  if (!reply.ok && reply.kind === "driver.unsupported") throw new Broken(`${step}: the binding has no public as-of read`);
  return value(reply, step);
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function readsThePast(r) {
  const proxy = await r.proxy();
  const dir = r.dir();
  const p = await r.process();
  const key = value(await p.call("genkey"), "genkey");
  value(await r.open(p, { h: "a", dir, proxy, key }), "open");
  const owner = value(await p.call("account", { h: "a" }), "account");
  const [old, now] = [`before ${r.id}`, `after ${r.id}`];
  const row = value(await p.call("write", { h: "a", title: old, owner, tier: "global" }), "write");
  // A read at a millisecond includes every commit the server accepted in it.
  await sleep(3);
  const at = Date.now();
  await sleep(3);
  must(await p.call("update", { h: "a", row, title: now, tier: "global" }), "update");
  const past = must(await p.call("readasof", { h: "a", at }), "read as of before the edit");
  equal(past.titles, [old], "read as of before the edit");
  equal(past.asOf, at, "the time the past read answered for");
  const later = Date.now() + 60_000;
  const latest = must(await p.call("readasof", { h: "a", at: later }), "read as of now");
  equal(latest.titles, [now], "read as of now");
  if (!(latest.asOf > at && latest.asOf <= later)) throw new Broken("read as of now", `answered as of ${latest.asOf}, asked ${later}, edit after ${at}`);
  equal(value(await p.call("read", { h: "a", tier: "remote" }), "present read"), [now], "present read");
  value(await p.call("close", { h: "a" }), "close");
}

async function needsTheServer(r) {
  const p = await r.process();
  value(await p.call("open", { h: "a", dir: r.dir(), app: r.stack.appId, local: true }), "open with no server");
  const reply = await p.call("readasof", { h: "a", at: Date.now() });
  if (reply.ok) throw new Broken("a store with no server read the past", show(reply));
  if (reply.kind === "driver.unsupported") throw new Broken("read as of: the binding has no public as-of read");
  if (!/historical_read_requires_server/.test(`${reply.kind} ${reply.msg ?? ""}`))
    throw new Broken(`read as of with no server: ${reply.kind}, expected a refusal naming historical_read_requires_server`, reply.msg);
  value(await p.call("close", { h: "a" }), "close");
}

export default [
  {
    id: "read.as-of",
    title: "a read as of a time before an edit gets the old value; as of now, the edit",
    basis: "brief", // #review-loop's native as-of gates, relayed by #adopter-evals 2026-12-15 17:47 UTC
    rounds: 20,
    notCovered: NOT_HERE,
    run: readsThePast,
  },
  {
    id: "read.as-of.needs-server",
    title: "a store with no server refuses a read of the past at once (historical_read_requires_server)",
    basis: "brief",
    rounds: 5,
    notCovered: NOT_HERE,
    run: needsTheServer,
  },
];

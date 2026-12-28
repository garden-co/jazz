#!/usr/bin/env node
// Memory ceiling: the most data an example app can hold, in the app's own
// units, before the sync server or a client crosses a fixed memory budget.
// See README.md in this directory.
import {
  cpSync,
  existsSync,
  mkdirSync,
  readFileSync,
  rmSync,
  statfsSync,
  writeFileSync,
} from "node:fs";
import { readdirSync, statSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { register } from "node:module";
import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";
import { checkProblems } from "./check.mjs";
import { sampleMemory, startServer, startWorker } from "./processes.mjs";
import { summarizeHeap } from "./pprof.mjs";
import { fmt, renderSummary } from "./report.mjs";

const MiB = 1024 * 1024;
const GiB = 1024 * MiB;

export function parseBytes(text) {
  const m = /^(\d+(?:\.\d+)?)\s*(b|k|kb|ki|kib|m|mb|mi|mib|g|gb|gi|gib)?$/i.exec(
    String(text).trim(),
  );
  if (!m) throw new Error(`not a size: ${text}`);
  const unit = (m[2] ?? "b").toLowerCase();
  const scale = unit.startsWith("g")
    ? GiB
    : unit.startsWith("m")
      ? MiB
      : unit.startsWith("k")
        ? 1024
        : 1;
  return Math.round(Number(m[1]) * scale);
}

const { values: args } = parseArgs({
  options: {
    app: { type: "string" },
    scenario: { type: "string", default: "" },
    // Measure each scenario once, at its fixed size and against its own limits.
    check: { type: "boolean", default: false },
    "server-bin": { type: "string" },
    packages: { type: "string" },
    // The default tenant pod limit (garden-co/infra tenant-manager
    // CORE_BASELINE, limits.memory). Some tenants run with a 4Gi override.
    "server-budget": { type: "string", default: process.env.MEMCEIL_SERVER_BUDGET ?? "1GiB" },
    // One browser tab's Jazz client: see README.md for the reasoning.
    "client-budget": { type: "string", default: process.env.MEMCEIL_CLIENT_BUDGET ?? "512MiB" },
    growth: { type: "string", default: "1.5" },
    start: { type: "string" },
    "max-scale": { type: "string", default: "1000000" },
    "max-minutes": { type: "string", default: "120" },
    bisect: { type: "string", default: "3" },
    crowd: { type: "string", default: "8" },
    churn: { type: "string", default: "3" },
    window: { type: "string", default: "64" },
    writes: { type: "string", default: "import" },
    probe: { type: "string", default: "20" },
    "min-free-disk": { type: "string", default: "1.5GiB" },
    out: { type: "string" },
    "keep-data": { type: "boolean", default: false },
  },
});

if (!args.app) {
  console.error(
    "usage: run.mjs --app <adapter.ts> [--check] [--scenario name] [--server-bin path] [--packages node_modules]\n" +
      "       [--server-budget 1GiB] [--client-budget 512MiB] [--growth 1.5] [--out dir]",
  );
  process.exit(2);
}

const packagesDir = args.packages ? resolve(args.packages) : undefined;
if (packagesDir) process.env.JAZZ_MEMCEIL_PACKAGES = packagesDir;
// Load the app's TypeScript schema, and the chosen Jazz build, as workers do.
register(new URL("./resolve-hook.mjs", import.meta.url));
const adapterPath = resolve(args.app);
const adapter = (await import(pathToFileURL(adapterPath).href)).default;
const scenarioNames = args.scenario ? args.scenario.split(",") : Object.keys(adapter.scenarios);
// Since alpha.60 the server binary is not in the npm package: it is the
// `jazz-tools-<platform>-<arch>` asset of the GitHub release. Older releases
// shipped it under jazz-tools/bin/native, which is still found by default.
const bundledServerBin = join(
  packagesDir ?? join(dirname(adapterPath), "node_modules"),
  `jazz-tools/bin/native/jazz-tools-${process.platform}-${process.arch}`,
);
const serverBin = resolve(args["server-bin"] ?? bundledServerBin);
if (!existsSync(serverBin)) {
  throw new Error(
    `server binary not found: ${serverBin}\n` +
      `Pass --server-bin: since alpha.60 it is the jazz-tools-${process.platform}-${process.arch} ` +
      "asset of the GitHub release (see README.md).",
  );
}
const searchBudgets = {
  server: parseBytes(args["server-budget"]),
  client: parseBytes(args["client-budget"]),
};
const growth = Number(args.growth);
const maxScale = Number(args["max-scale"]);
// --max-minutes is the whole run's budget. Each scenario gets an even share
// of what is left when it starts, so one that never crosses (and grows for
// its whole share) cannot starve the next.
const runDeadline = Date.now() + Number(args["max-minutes"]) * 60_000;
const bisectSteps = Number(args.bisect);
const crowdSize = Number(args.crowd);
const minFreeDisk = parseBytes(args["min-free-disk"]);
const outRoot = resolve(args.out ?? join(process.cwd(), `memory-ceiling-${adapter.name}`));
mkdirSync(outRoot, { recursive: true });

const { deploy } = await import("jazz-tools/dev");
const jazzVersion = JSON.parse(
  readFileSync(new URL(import.meta.resolve("jazz-tools/package.json")), "utf8"),
).version;

const appId = "00000000-0000-4000-8000-00000000ce11";
const adminSecret = "memory-ceiling-admin";
const backendSecret = "memory-ceiling-backend";

function freeDisk(path) {
  const s = statfsSync(path);
  return s.bavail * s.bsize;
}

function dirBytes(path) {
  let total = 0;
  for (const entry of readdirSync(path, { withFileTypes: true })) {
    const p = join(path, entry.name);
    total += entry.isDirectory() ? dirBytes(p) : statSync(p).size;
  }
  return total;
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function runScenario(name, scenariosLeft) {
  const scenario = adapter.scenarios[name];
  if (args.check && !scenario.check) throw new Error(`${name} has no fixed size to check`);
  const budgets = args.check
    ? {
        server: parseBytes(scenario.check.server),
        client: parseBytes(scenario.check.client),
      }
    : searchBudgets;
  const check = args.check ? { size: scenario.check.size, ...budgets } : null;
  const deadline = Date.now() + Math.max(0, runDeadline - Date.now()) / scenariosLeft;
  // A worker request may take at most what is left of this scenario's share
  // (and at least a minute), and fails at once if the server exits.
  const bounded = (server) => ({
    timeoutMs: Math.max(60_000, deadline - Date.now()),
    abortOn: server.exited,
  });
  const out = join(outRoot, name);
  rmSync(out, { recursive: true, force: true });
  mkdirSync(out, { recursive: true });
  const log = (line) => {
    const stamped = `[${new Date().toISOString().slice(11, 19)}] ${name}: ${line}`;
    console.log(stamped);
    writeFileSync(join(out, "progress.log"), stamped + "\n", { flag: "a" });
  };
  // The published permissions bundle, which workers pin their backend link
  // to: since alpha.60 an unpinned link cannot act for an app user.
  let bundle;
  const workerInit = (serverUrl) => ({
    adapterPath,
    scenarioName: name,
    appId,
    serverUrl,
    backendSecret,
    bundle,
    writes: args.writes,
  });

  // Every server this scenario starts, so a failure can stop them all.
  const servers = new Set();
  const launch = async (dataDir) => {
    const server = await startServer({
      bin: serverBin,
      appId,
      dataDir,
      outDir: out,
      adminSecret,
      backendSecret,
    });
    servers.add(server);
    return server;
  };

  /** Grow from `from` to `to` units on a running server, watching the budget. */
  async function ingest(server, from, to, label) {
    const writer = await startWorker({
      name: "writer",
      outDir: out,
      init: workerInit(server.url),
      packagesDir,
    });
    const serverSampler = sampleMemory(server.pid);
    const writerSampler = sampleMemory(writer.pid);
    const chunks = [];
    const chunkCount = Math.min(10, to - from);
    let at = from;
    let rows = 0;
    const started = Date.now();
    let error = null;
    try {
      for (let i = 1; i <= chunkCount; i++) {
        const end = i === chunkCount ? to : from + Math.round(((to - from) * i) / chunkCount);
        if (end <= at) continue;
        const r = await writer.call(
          { op: "seed", from: at, to: end, window: Number(args.window) },
          bounded(server),
        );
        rows += r.rows;
        at = end;
        chunks.push({ units: end, serverPeak: serverSampler.peak, serverRss: server.memory().rss });
        if (server.exit) break;
      }
    } catch (e) {
      error = String(e.message ?? e);
    }
    const ms = Date.now() - started;
    let probe = null;
    if (!error && !server.exit && Number(args.probe) > 0) {
      const probeSampler = sampleMemory(server.pid);
      try {
        probe = await writer.call(
          { op: "probe", scale: at, count: Number(args.probe), serverPid: server.pid },
          bounded(server),
        );
      } catch (e) {
        probe = { error: String(e.message ?? e) };
      }
      probe.serverPeak = probeSampler.stop();
    }
    const result = {
      probe,
      label,
      from,
      to: at,
      rows,
      ms,
      rowsPerSecond: Math.round((rows / ms) * 1000),
      serverPeak: serverSampler.stop(),
      writerPeak: writerSampler.stop(),
      chunks,
      error,
      serverExit: server.exit,
    };
    await writer.stop();
    if (!server.exit) {
      await sleep(2000);
      result.serverSettled = server.memory().rss;
      const profile = await server.heapProfile();
      if (profile) {
        writeFileSync(join(out, `${label}-ingest.pb.gz`), profile);
        result.heap = summarizeHeap(profile);
      }
    }
    return result;
  }

  /** Restart on the data and open the app as its users would. */
  async function coldLoad(dataDir, scale, label) {
    const server = await launch(dataDir);
    const result = { label, scale, readyMs: server.readyMs, serverAfterOpen: server.memory().rss };
    await sleep(1000);
    result.serverIdle = server.memory().rss;
    const serverSampler = sampleMemory(server.pid);
    let client;
    let clientSampler;
    let crowd;
    try {
      client = await startWorker({
        name: "client",
        outDir: out,
        init: workerInit(server.url),
        packagesDir,
      });
      result.clientBaseline = client.memory().rss;
      clientSampler = sampleMemory(client.pid);
      const reads = await client.call({ op: "read", kind: "client", scale }, bounded(server));
      result.clientMs = reads.ms;
      result.reads = reads.results[0];
      result.clientPeak = clientSampler.stop();
      result.clientRetained = client.memory().rss;
      result.serverPeakClientOnly = serverSampler.peak;
      if (crowdSize > 0) {
        crowd = await startWorker({
          name: "crowd",
          outDir: out,
          init: workerInit(server.url),
          packagesDir,
        });
        const r = await crowd.call(
          { op: "read", kind: "crowd", size: crowdSize, scale },
          bounded(server),
        );
        result.crowd = { users: r.results.length, ms: r.ms };
      }
    } catch (e) {
      result.error = String(e.message ?? e);
      result.clientPeak ??= clientSampler?.stop();
    }
    result.serverPeak = serverSampler.stop();
    result.serverHwm = server.memory().hwm;
    result.serverExit = server.exit;
    result.clientGrowth =
      result.clientBaseline == null ? 0 : (result.clientPeak ?? 0) - result.clientBaseline;
    if (!server.exit) {
      const profile = await server.heapProfile();
      if (profile) {
        writeFileSync(join(out, `${label}-cold.pb.gz`), profile);
        result.heap = summarizeHeap(profile);
      }
    }
    await client?.stop();
    await crowd?.stop();
    // What the server keeps once its users have gone: retained, not peak.
    if (!server.exit) {
      await sleep(3000);
      result.serverAfterDisconnect = server.memory().rss;
      const profile = await server.heapProfile();
      if (profile) {
        writeFileSync(join(out, `${label}-after-disconnect.pb.gz`), profile);
        result.heapAfterDisconnect = summarizeHeap(profile, { top: 5 });
      }
      // Session churn: the same user opens the app and leaves, again and
      // again. Memory still held after each departure is per-session state
      // the server never frees; reconnect storms after a restart grow it.
      const cycles = [];
      for (let i = 0; i < Number(args.churn) && !server.exit && !result.error; i++) {
        const again = await startWorker({
          name: "churn",
          outDir: out,
          init: workerInit(server.url),
          packagesDir,
        });
        try {
          await again.call({ op: "read", kind: "client", scale }, bounded(server));
        } catch (e) {
          result.error = String(e.message ?? e);
          break;
        } finally {
          await again.stop();
        }
        await sleep(2000);
        const heap = await server.heapProfile();
        cycles.push({
          rss: server.memory().rss,
          heap: heap ? summarizeHeap(heap, { top: 0 }).inUseBytes : null,
        });
      }
      if (cycles.length > 1) {
        const first = cycles[0];
        const last = cycles.at(-1);
        result.churn = {
          cycles,
          rssPerSession: Math.round((last.rss - first.rss) / (cycles.length - 1)),
          heapPerSession:
            first.heap == null ? null : Math.round((last.heap - first.heap) / (cycles.length - 1)),
        };
      }
    }
    return { server, result };
  }

  // Which sides went over their budget. The harness measures memory and
  // enforces no limit, so nothing here is ever OOM-killed: a server that
  // exits has crashed, which `stepError` reports as an error, not a ceiling.
  const verdict = (ingestStep, cold) => ({
    serverImport: Math.max(0, ...ingestStep.chunks.map((c) => c.serverPeak)) > budgets.server,
    serverEdit: (ingestStep.probe?.serverPeak ?? 0) > budgets.server,
    serverCold: Boolean(cold) && Math.max(cold.serverPeak, cold.serverHwm) > budgets.server,
    client: Boolean(cold) && cold.clientGrowth > budgets.client,
  });
  /** Why a step measured nothing, or null. */
  const stepError = (ingestStep, cold) =>
    (ingestStep.serverExit && `server exited (${JSON.stringify(ingestStep.serverExit)})`) ||
    (cold?.serverExit && `server exited (${JSON.stringify(cold.serverExit)})`) ||
    ingestStep.error ||
    ingestStep.probe?.error ||
    cold?.error ||
    null;

  const dataDir = join(out, "data");
  const okDir = join(out, "data-ok");
  log(`server budget ${fmt(budgets.server)}, client budget ${fmt(budgets.client)}`);

  const steps = [];
  let lastOk = { scale: 0 };
  let over = null;
  // Why the run could not measure what it set out to (a rejected write, a
  // failed read, a worker or harness failure): reported as an error, never
  // as "no budget crossed".
  let failure = null;
  const ceilings = {};
  try {
    let server = await launch(dataDir);
    ({ bundle } = await deploy({
      appId,
      serverUrl: server.url,
      adminSecret,
      app: adapter.app,
      permissions: adapter.permissions,
    }));

    let scale = 0;
    let next = check?.size ?? Number(args.start ?? scenario.start);
    while (next <= (check?.size ?? maxScale)) {
      if (Date.now() > deadline) {
        log("time limit reached");
        break;
      }
      if (freeDisk(out) < minFreeDisk) {
        log("disk limit reached");
        break;
      }
      const label = `step-${String(steps.length + 1).padStart(2, "0")}`;
      const ingestStep = await ingest(server, scale, next, label);
      log(
        `${label} ingest ${scale}→${ingestStep.to} ${scenario.unit}: ${ingestStep.rows} rows in ${(ingestStep.ms / 1000).toFixed(1)} s, server peak ${fmt(ingestStep.serverPeak)}` +
          (ingestStep.probe?.msPerTransaction
            ? `; user edit ${ingestStep.probe.msPerTransaction} ms (server CPU ${ingestStep.probe.serverCpuMsPerTransaction} ms)`
            : "") +
          (ingestStep.error ? ` ERROR ${ingestStep.error}` : "") +
          (ingestStep.probe?.error ? ` EDIT ERROR ${ingestStep.probe.error}` : ""),
      );
      let cold = null;
      if (!server.exit) {
        await server.stop();
        const c = await coldLoad(dataDir, ingestStep.to, label);
        server = c.server;
        cold = c.result;
        log(
          `${label} cold @${ingestStep.to}: ready ${cold.readyMs} ms, server idle ${fmt(cold.serverIdle)}, one user ${fmt(cold.serverPeakClientOnly ?? 0)}, with crowd ${fmt(Math.max(cold.serverPeak, cold.serverHwm))}, after disconnect ${fmt(cold.serverAfterDisconnect ?? 0)}; client +${fmt(cold.clientGrowth)} (abs ${fmt(cold.clientPeak ?? 0)}, reads ${cold.clientMs} ms)` +
            (cold.churn
              ? `; each extra session keeps ${fmt(cold.churn.rssPerSession)} RSS, ${fmt(cold.churn.heapPerSession ?? 0)} heap`
              : "") +
            (cold.error ? ` ERROR ${cold.error}` : ""),
        );
      }
      const step = {
        label,
        scale: ingestStep.to,
        counts: scenario.describe(ingestStep.to),
        diskBytes: existsSync(dataDir) ? dirBytes(dataDir) : null,
        ingest: ingestStep,
        cold,
      };
      step.over = verdict(ingestStep, cold);
      steps.push(step);
      writeFileSync(join(out, "steps.json"), JSON.stringify(steps, null, 2));
      if (Object.values(step.over).some(Boolean)) {
        over = step;
        break;
      }
      // Not over any budget, yet not measured: say so and stop.
      const error = stepError(ingestStep, cold);
      if (error) {
        failure = { at: step.scale, error };
        break;
      }
      if (check) break;
      // Keep the last data under budget, to bisect from.
      await server.stop();
      rmSync(okDir, { recursive: true, force: true });
      cpSync(dataDir, okDir, { recursive: true });
      server = await launch(dataDir);
      lastOk = step;
      scale = ingestStep.to;
      next = Math.max(scale + 1, Math.ceil(scale * growth));
    }
    await server.stop();

    // Bisect each side that crossed between the last step under budget and
    // the first over it. Every side starts from its own copy of the last good
    // data, which advances only with that side's under-budget probes, so the
    // data at hand always matches `lo`.
    if (over && !check) {
      // Ingest: the chunk at which the server first crossed is the answer
      // (within a tenth of the step), no re-run needed.
      if (over.over.serverImport) {
        const firstOver = over.ingest.chunks.find((c) => c.serverPeak > budgets.server);
        const before = over.ingest.chunks.filter((c) => c.units < (firstOver?.units ?? Infinity));
        ceilings.serverImport = {
          units: before.at(-1)?.units ?? lastOk.scale,
          overAt: firstOver?.units ?? over.scale,
        };
      }
      for (const side of ["serverEdit", "serverCold", "client"]) {
        if (!over.over[side]) continue;
        let lo = lastOk.scale;
        let hi = over.scale;
        const probes = [];
        const sideOkDir = join(out, `data-ok-${side}`);
        rmSync(sideOkDir, { recursive: true, force: true });
        if (lo > 0) cpSync(okDir, sideOkDir, { recursive: true });
        for (let i = 0; i < bisectSteps && hi - lo > 1 && lo > 0; i++) {
          if (Date.now() > deadline) break;
          const mid = Math.round((lo + hi) / 2);
          const probeDir = join(out, "data-probe");
          rmSync(probeDir, { recursive: true, force: true });
          cpSync(sideOkDir, probeDir, { recursive: true });
          const label = `bisect-${side}-${i + 1}`;
          const s = await launch(probeDir);
          const ingestStep = await ingest(s, lo, mid, label);
          await s.stop();
          const { server: s2, result: cold } = await coldLoad(probeDir, mid, label);
          await s2.stop();
          const v = verdict(ingestStep, cold);
          const probeError = stepError(ingestStep, cold);
          probes.push({
            scale: mid,
            counts: scenario.describe(mid),
            ingest: ingestStep,
            cold,
            over: v,
            error: probeError ?? null,
          });
          log(
            `bisect ${side} @${mid}: import peak ${fmt(ingestStep.serverPeak)}, edits peak ${fmt(ingestStep.probe?.serverPeak ?? 0)}, cold peak ${fmt(Math.max(cold.serverPeak, cold.serverHwm))}, client +${fmt(cold.clientGrowth)} → ${v[side] ? "over" : probeError ? `ERROR ${probeError}` : "under"}`,
          );
          if (v[side]) hi = mid;
          else if (probeError) {
            // Neither over nor measured: stop narrowing this side.
            rmSync(probeDir, { recursive: true, force: true });
            break;
          } else {
            lo = mid;
            rmSync(sideOkDir, { recursive: true, force: true });
            cpSync(probeDir, sideOkDir, { recursive: true });
          }
          rmSync(probeDir, { recursive: true, force: true });
        }
        rmSync(sideOkDir, { recursive: true, force: true });
        ceilings[side] = { units: lo, overAt: hi, probes };
      }
    }
  } catch (e) {
    failure = { at: steps.at(-1)?.scale ?? 0, error: `harness: ${e.stack ?? e}` };
    log(`ERROR ${failure.error}`);
  } finally {
    for (const server of servers) await server.stop().catch(() => {});
  }

  // Growth per unit: least squares over the steps (scale, memory).
  const slope = (points) => {
    if (points.length < 2) return null;
    const n = points.length;
    const mx = points.reduce((a, p) => a + p[0], 0) / n;
    const my = points.reduce((a, p) => a + p[1], 0) / n;
    const num = points.reduce((a, p) => a + (p[0] - mx) * (p[1] - my), 0);
    const den = points.reduce((a, p) => a + (p[0] - mx) ** 2, 0);
    return den ? Math.round(num / den) : null;
  };
  const withCold = steps.filter((s) => s.cold && !s.cold.error);
  const perUnit = {
    serverImportPeak: slope(
      steps.map((s) => [s.scale, Math.max(0, ...s.ingest.chunks.map((c) => c.serverPeak))]),
    ),
    serverEditPeak: slope(
      steps
        .filter((s) => s.ingest.probe?.serverPeak)
        .map((s) => [s.scale, s.ingest.probe.serverPeak]),
    ),
    serverColdPeak: slope(
      withCold.map((s) => [s.scale, Math.max(s.cold.serverPeak, s.cold.serverHwm)]),
    ),
    serverIdleAfterRestart: slope(withCold.map((s) => [s.scale, s.cold.serverIdle])),
    clientPeak: slope(withCold.map((s) => [s.scale, s.cold.clientGrowth])),
    disk: slope(steps.filter((s) => s.diskBytes).map((s) => [s.scale, s.diskBytes])),
  };
  const sides = Object.entries(ceilings).sort((a, b) => a[1].units - b[1].units);
  const summary = {
    app: adapter.name,
    scenario: name,
    unit: scenario.unit,
    jazzTools: jazzVersion,
    serverBin,
    writes: args.writes,
    budgets,
    error: failure,
    check: check && {
      size: check.size,
      problems: checkProblems(
        check,
        steps.at(-1),
        failure?.error ?? (over && stepError(over.ingest, over.cold)) ?? null,
      ),
    },
    reached:
      over || failure
        ? null
        : `no budget crossed up to ${steps.at(-1)?.scale ?? 0} ${scenario.unit}`,
    firstToCross: sides[0]?.[0] ?? null,
    ceilings: Object.fromEntries(
      Object.entries(ceilings).map(([side, c]) => [
        side,
        { ...c, counts: scenario.describe(c.units) },
      ]),
    ),
    bytesPerUnit: perUnit,
    lastStep: steps.at(-1)
      ? {
          scale: steps.at(-1).scale,
          counts: steps.at(-1).counts,
          probe: steps.at(-1).ingest.probe,
          serverIdle: steps.at(-1).cold?.serverIdle,
          churn: steps.at(-1).cold?.churn,
          // Sessions of this user the server can absorb, from idle, before
          // retained per-session memory alone crosses the budget.
          sessionsToBudget:
            !check && steps.at(-1).cold?.churn?.rssPerSession > 0
              ? Math.floor(
                  (budgets.server - steps.at(-1).cold.serverIdle) /
                    steps.at(-1).cold.churn.rssPerSession,
                )
              : null,
          heapIngest: steps.at(-1).ingest.heap,
          heapCold: steps.at(-1).cold?.heap,
          heapAfterDisconnect: steps.at(-1).cold?.heapAfterDisconnect,
        }
      : null,
  };
  writeFileSync(join(out, "summary.json"), JSON.stringify(summary, null, 2));
  writeFileSync(join(out, "summary.md"), renderSummary(summary, steps));
  if (!args["keep-data"]) {
    for (const dir of [dataDir, okDir]) rmSync(dir, { recursive: true, force: true });
  }
  log(
    `summary: ${JSON.stringify({ ...(check && { problems: summary.check.problems }), firstToCross: summary.firstToCross, ceilings: Object.fromEntries(Object.entries(summary.ceilings).map(([k, v]) => [k, v.units])), reached: summary.reached, error: summary.error?.error ?? null })}`,
  );
  return summary;
}

const summaries = [];
for (const [i, name] of scenarioNames.entries()) {
  summaries.push(await runScenario(name, scenarioNames.length - i));
}
// A run that could not measure a scenario, or a check that didn't pass, fails
// after writing what it has.
if (summaries.some((summary) => summary.error || summary.check?.problems.length))
  process.exitCode = 1;
writeFileSync(join(outRoot, "summary.json"), JSON.stringify(summaries, null, 2));

import { spawnSync } from "node:child_process"; import { mkdirSync, writeFileSync, readdirSync, readFileSync, rmSync } from "node:fs"; import { report } from "./stats.mjs";
const N = Number(process.env.N ?? 10), dir = "packages/jazz-tools/.vitest-browser-bench", rows = []; mkdirSync("/tmp/bench", { recursive: true });
const run = (v, env, file) => { const r = spawnSync("pnpm", ["exec", "vitest", "run", "--config", "vitest.config.browser.ts", ...file], { cwd: "packages/jazz-tools", encoding: "utf8", maxBuffer: 1 << 28, timeout: 900000,
  env: { ...process.env, JAZZ_CORRECTNESS_WASM_PACKAGE: `/tmp/wasm/${v}/full`, JAZZ_CORRECTNESS_WASM_PLAIN_PACKAGE: `/tmp/wasm/${v}/plain`, ...env } }); if (r.status) console.log(v, file.join(" "), "exit", r.status, (r.stdout + r.stderr).slice(-3000)); return r; };
const num = (o, path, v) => { for (const [k, x] of Object.entries(o ?? {})) if (typeof x === "number") { if (/ms$|p50|p95|mean|avg/i.test(k)) rows.push({ bench: `${path}.${k}`, v, ms: x }); } else if (x && typeof x === "object") num(x, `${path}.${k}`, v); };
const start = Date.now();
for (let i = 0; i < N && Date.now() - start < 50 * 60e3; i++) for (const v of i % 2 ? ["130", "117"] : ["117", "130"]) {
  rmSync(dir, { recursive: true, force: true });
  for (const id of ["W1", "W4", "B2", "B7"]) run(v, { JAZZ_REALISTIC_BROWSER_SCENARIOS: id, JAZZ_REALISTIC_BROWSER_RUN_ID: `r-${id}` }, ["tests/browser/realistic-bench.test.ts", "-t", "runs local and server-backed"]);
  run(v, { JAZZ_ABSTRACT_BENCH: "1" }, ["tests/browser/cold-load.abstract-bench.test.ts"]);
  let files = []; try { files = readdirSync(dir, { recursive: true }).filter((f) => f.endsWith(".json")); } catch {}
  console.log(`rep ${i} v${v} ${((Date.now() - start) / 60e3).toFixed(1)} min`, files.join(" "));
  for (const f of files) { const d = JSON.parse(readFileSync(`${dir}/${f}`)); if (d.scenarios) for (const s of d.scenarios) num(s.operation_summaries ?? s, s.scenario_id, v); else if (d.phases) for (const [k, x] of Object.entries(d.phases)) rows.push({ bench: `cold ${d.storage} ${d.count} ${k}`, v, ms: x }); }
  writeFileSync("/tmp/bench/readwrite.json", JSON.stringify(rows)); }
report(rows);

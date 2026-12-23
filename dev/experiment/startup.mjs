// Fresh browser per sample, alternating order: fetch+compile, then full init of the glue.
import http from "node:http"; import { readFileSync, mkdirSync, writeFileSync } from "node:fs"; import { join } from "node:path";
import { createRequire } from "node:module";
const { chromium, webkit } = createRequire(new URL("../../package.json", import.meta.url))("playwright");
const server = http.createServer((q, r) => { const p = q.url.split("?")[0];
  if (p === "/") { r.setHeader("content-type", "text/html"); return r.end("<!doctype html>"); }
  try { const b = readFileSync(join("/tmp/wasm", p)); r.setHeader("content-type", p.endsWith(".wasm") ? "application/wasm" : "text/javascript"); r.end(b); } catch { r.statusCode = 404; r.end(); } });
await new Promise((r) => server.listen(0, r)); const base = `http://127.0.0.1:${server.address().port}`;
const N = Number(process.env.N ?? 24), out = [];
for (const [name, type] of [["chromium", chromium], ["webkit", webkit]]) {
  if (name === "webkit") process.env.PLAYWRIGHT_BROWSERS_PATH = "/tmp/pw";
  for (let i = 0; i < N; i++) for (const v of i % 2 ? ["130", "117"] : ["117", "130"]) for (const kind of ["full", "plain"]) {
    const b = await type.launch(); const page = await b.newPage(); await page.goto(base);
    const s = await page.evaluate(async ([v, kind]) => { const f = kind === "full" ? "jazz_wasm" : "jazz_wasm_plain"; const u = `/${v}/${kind}/${f}_bg.wasm`;
      const bytes = await (await fetch(u)).arrayBuffer(); const a = performance.now(); await WebAssembly.compile(bytes); const c = performance.now();
      const m = await import(`/${v}/${kind}/${f}.js`); const d = performance.now(); await m.default({ module_or_path: u + "?init" }); return { compile: c - a, init: performance.now() - d }; }, [v, kind]);
    for (const k in s) out.push({ bench: `${name} ${kind} ${k}`, v, ms: s[k] }); await b.close(); } }
server.close(); mkdirSync("/tmp/bench", { recursive: true }); writeFileSync("/tmp/bench/startup.json", JSON.stringify(out));
const { report } = await import("./stats.mjs"); report(out);

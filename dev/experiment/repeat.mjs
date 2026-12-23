import { spawnSync } from "node:child_process";
const N = Number(process.env.N ?? 30), c = {}; const start = Date.now();
for (let i = 0; i < N && Date.now() - start < 60 * 60e3; i++) for (const v of (i + Number(process.env.SHARD ?? 0)) % 2 ? ["130", "117"] : ["117", "130"]) {
  const r = spawnSync("pnpm", ["exec", "vitest", "run", "--config", "vitest.config.browser.ts", "tests/browser/db.disconnect.test.ts"], { cwd: "packages/jazz-tools", encoding: "utf8", maxBuffer: 1 << 28, timeout: 400000,
    env: { ...process.env, JAZZ_CORRECTNESS_WASM_PACKAGE: `/tmp/wasm/${v}/full`, JAZZ_CORRECTNESS_WASM_PLAIN_PACKAGE: `/tmp/wasm/${v}/plain` } });
  (c[v] ??= [0, 0])[r.status ? 1 : 0]++; if (r.status) console.log(`rep ${i} v${v} FAILED`, [...new Set((r.stdout + r.stderr).match(/(FAIL|Error:) .*/g))].join("\n")); }
console.log("REPEAT passed/failed", JSON.stringify(c), ((Date.now() - start) / 60e3).toFixed(1) + " min");

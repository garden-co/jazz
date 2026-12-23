// Times both Wasm builds in turns: node bench.mjs COMMITS ROUNDS NAME=FILE...
import fs from "node:fs";
const [commits, rounds, ...builds] = process.argv.slice(2);
const modules = builds.map((b) => [
  b.split("=")[0],
  new WebAssembly.Module(fs.readFileSync(b.split("=")[1])),
]);
const times = {};
const sums = {};
for (let round = 0; round < rounds; round++) {
  for (const [name, module] of round % 2 ? modules : [...modules].reverse()) {
    for (const work of ["mj_all", "mj_ingest", "mj_durable"]) {
      const wasm = new WebAssembly.Instance(module, {}).exports;
      wasm.__wasm_call_ctors?.();
      wasm[work](500); // let V8 compile it
      const start = performance.now();
      const sum = BigInt.asUintN(64, wasm[work](Number(commits)));
      ((times[work] ??= {})[name] ??= []).push(performance.now() - start);
      sums[work] ??= sum;
      if (sum === 0n || sum !== sums[work])
        throw new Error(`${work}: ${name} gives ${sum}, not ${sums[work]}`);
    }
  }
}
console.log(JSON.stringify(times));

// Run a wasm32-wasip1 build of a jazz-text-conformance binary under Node's
// WASI: `node run-wasi.mjs <module.wasm> [args...]`. The repository root is
// preopened at the same absolute path, so file arguments work unchanged.
import { readFile } from "node:fs/promises";
import { WASI } from "node:wasi";
import { argv, cwd, exit } from "node:process";

const [, , module, ...args] = argv;
const wasi = new WASI({
  version: "preview1",
  args: [module, ...args],
  env: {},
  preopens: { "/": "/", [cwd()]: cwd() },
  returnOnExit: true,
});
const instance = await WebAssembly.instantiate(
  await WebAssembly.compile(await readFile(module)),
  wasi.getImportObject(),
);
exit(wasi.start(instance));

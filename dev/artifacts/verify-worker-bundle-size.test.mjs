import assert from "node:assert/strict";
import test from "node:test";
import {
  CLOUDFLARE_LIMIT_BYTES,
  MAX_UPLOAD_BYTES,
  judgeUpload,
} from "./verify-worker-bundle-size.mjs";

const wasm = [
  ["0a1b-jazz_wasm_do_bg.wasm", 9_679_177],
  ["2c3d-jazz_wasm_backend_bg.wasm", 9_562_987],
];

test("a bundle under budget passes, counting only what wrangler uploads", () => {
  const receipt = judgeUpload([
    ...wasm,
    ["worker.js", 2_000_000],
    ["worker.js.map", MAX_UPLOAD_BYTES],
    ["meta.json", MAX_UPLOAD_BYTES],
    ["README.md", MAX_UPLOAD_BYTES],
  ]);
  assert.deepEqual(receipt.problems, []);
  assert.equal(receipt.totalBytes, 21_242_164);
});

test("a bundle over budget fails before Cloudflare would refuse it", () => {
  const script = CLOUDFLARE_LIMIT_BYTES - 1 - wasm[0][1] - wasm[1][1];
  const receipt = judgeUpload([...wasm, ["worker.js", script]]);
  assert.equal(receipt.problems.length, 1);
  assert.match(
    receipt.problems[0],
    /over the 30\.0 MiB budget \(Cloudflare's limit is 64\.0 MiB\)/,
  );
});

test("a bundle without a server Wasm build fails", () => {
  const receipt = judgeUpload([wasm[0], ["worker.js", 1]]);
  assert.deepEqual(receipt.problems, [
    "Worker upload lacks jazz_wasm_backend_bg.wasm: the Worker could not run Jazz",
  ]);
});

test("the receipt names the largest parts of the main script", () => {
  const receipt = judgeUpload(
    [...wasm, ["worker.js", 30_000_000]],
    [["../x/node_modules/jazz-tools/dist/backend/inspector-ui/14.js", 25_166_938]],
  );
  assert.equal(receipt.top[0], "24.0 MiB jazz-tools/dist/backend/inspector-ui/14.js");
});

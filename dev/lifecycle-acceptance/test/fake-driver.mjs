// A driver that lies, to test the suite. FAKE=yes: everything works. FAKE=throws: the second open
// throws something that isn't StoreHeld. FAKE=no-asof: a binding without the as-of API.
import { createInterface } from "node:readline";

const mode = process.env.FAKE;
const opened = new Set();
console.log(JSON.stringify({ ready: true }));
createInterface({ input: process.stdin }).on("line", (line) => {
  const { id, op, dir } = JSON.parse(line);
  let reply = { id, ok: true, v: op === "read" ? [] : "x" };
  if (op === "open") {
    if (mode === "throws" && opened.has(dir))
      reply = { id, ok: false, kind: "io", msg: "Storage: database is locked" };
    opened.add(dir);
  }
  if (mode === "no-asof" && (op === "update" || op === "readasof"))
    reply = { id, ok: false, kind: "driver.unsupported", msg: op };
  console.log(JSON.stringify(reply));
});

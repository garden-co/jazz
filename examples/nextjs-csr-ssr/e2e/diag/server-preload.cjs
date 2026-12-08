// DIAGNOSTIC ONLY (not for merge): logs every .wasm response the Next dev
// server sends: declared length, bytes written, and how it ended. Also watches
// the emitted media directory for rewrites while it is served.
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const t = () => new Date().toISOString();
const log = (...a) => process.stderr.write(`[wasm-diag ${process.pid} ${t()}] ${a.join(" ")}\n`);
const emit = http.Server.prototype.emit;
http.Server.prototype.emit = function (ev, req, res) {
  if (ev === "request" && /\.wasm(\?|$)/.test(req.url)) {
    const start = Date.now();
    let bytes = 0;
    const write = res.write, end = res.end;
    res.write = function (chunk, ...rest) { if (chunk) bytes += chunk.length; return write.call(this, chunk, ...rest); };
    res.end = function (chunk, ...rest) { if (chunk && typeof chunk !== "function") bytes += chunk.length; return end.call(this, chunk, ...rest); };
    log("start", req.url, "conn", req.headers.connection ?? "");
    res.on("finish", () => log("finish", req.url, "status", res.statusCode, "len", res.getHeader("content-length"), "bytes", bytes, "ms", Date.now() - start));
    res.on("close", () => log("close", req.url, "finished", res.writableFinished, "len", res.getHeader("content-length"), "bytes", bytes, "ms", Date.now() - start));
    req.socket.on("error", (e) => log("socket-error", req.url, e.code ?? e.message));
  }
  return emit.apply(this, arguments);
};
for (const sig of ["exit"]) process.on(sig, (code) => log("process exit", code));
// Watch .next/dev/static/media for writes once it exists.
const media = path.join(process.cwd(), ".next/dev/static/media");
const timer = setInterval(() => {
  if (!fs.existsSync(media)) return;
  clearInterval(timer);
  fs.watch(media, (ev, file) => {
    if (!file || !file.endsWith(".wasm")) return;
    let size = "?"; try { size = fs.statSync(path.join(media, file)).size; } catch {}
    log("media", ev, file, "size", size);
  });
}, 200);
timer.unref();

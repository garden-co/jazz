import { spawn, spawnSync, type ChildProcess } from "node:child_process";
import {
  chmodSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  rmSync,
  readFileSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import { createServer } from "node:http";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import {
  CORE_LAUNCHER,
  DOWNLOAD_CORE,
  claimRecycleScript,
  coreStateScript,
  forwarderStartScript,
  installForwarderScript,
  newerVersion,
  releaseRecycleScript,
  startScript,
} from "./vercel-store.js";
import { VERSION_ORDER } from "./fixtures/version-order.js";
import { fencedTrust } from "./vercel-handover.js";
import { RETIRED_VERSION, stopCoreScript } from "./vercel-handover.js";
import { closedLoopbackPort } from "./fixtures/ports.js";

// The start script's own version order, run in bash: it decides which core
// a Drive runs, so it must agree with newerVersion.
describe("vercel() core version order", () => {
  it("newerVersion orders release candidates before their release", () => {
    for (const [a, b, expected] of VERSION_ORDER) {
      expect([a, b, newerVersion(a, b)]).toEqual([a, b, expected]);
    }
  });

  it("orders release candidates before their release, as newerVersion does", () => {
    const script = startScript("2.0.0", "https://example.invalid/core.tgz", {
      issuer: "https://oidc.example",
      audience: "aud",
      subject: "sub",
    });
    const newer = script.match(/^newer\(\) \{\n[\s\S]*?\n\}$/m)?.[0];
    expect(newer).toBeDefined();
    for (const [a, b, expected] of VERSION_ORDER) {
      const result = spawnSync("bash", ["-c", `${newer}\nnewer "$1" "$2"`, "newer", a, b]);
      expect([a, b, result.status === 0]).toEqual([a, b, expected]);
    }
  });
});

describe("vercel() core options", () => {
  it("turns on the core's memory warning, naming the core", () => {
    const trust = { issuer: "https://oidc.example", audience: "aud", subject: "sub" };
    const options = (script: string) =>
      JSON.parse(/"\$app_id" '(.*)'$/m.exec(script)![1]!) as Record<string, unknown>;
    const core = "jazz-prj-1-production";
    expect(
      options(startScript("2.0.0", "https://example.invalid/core.tgz", trust, undefined, "", core))
        .memoryWarning,
    ).toEqual({ core });
    // Without a name (scripts outside the store), the core starts without it.
    expect(
      options(startScript("2.0.0", "https://example.invalid/core.tgz", trust)).memoryWarning,
    ).toBeUndefined();
  });
});

describe("vercel() store warm-up", () => {
  it("leaves warming on by default and passes warm: false to the core", () => {
    const trust = { issuer: "https://oidc.example", audience: "aud", subject: "sub" };
    const options = (script: string) =>
      JSON.parse(/"\$app_id" '(.*)'$/m.exec(script)![1]!) as Record<string, unknown>;
    const script = (warm?: boolean) =>
      startScript("2.0.0", "https://example.invalid/core.tgz", trust, undefined, "", "c", { warm });
    expect(options(script()).warmStore).toBeUndefined();
    expect(options(script(true)).warmStore).toBeUndefined();
    expect(options(script(false)).warmStore).toBe(false);
  });
});

// The downloader the start script runs, in this machine's Node: a 4xx is
// permanent, a 5xx or a network error transient.
describe("vercel() core download", () => {
  it("tells permanent failures from transient ones", async () => {
    const server = createServer((request, response) => {
      response.statusCode =
        request.url === "/gone.tgz" ? 404 : request.url === "/slow-down.tgz" ? 429 : 503;
      response.end();
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
    const dir = mkdtempSync(join(tmpdir(), "jazz-download-"));
    const download = async (url: string) => {
      const kindFile = join(dir, `kind-${Math.random()}`);
      const child = spawn(process.execPath, ["-e", DOWNLOAD_CORE, url, kindFile]);
      let stderr = "";
      child.stderr.on("data", (chunk) => (stderr += chunk));
      const code = await new Promise((resolve) => child.on("exit", resolve));
      return { code, kind: readFileSync(kindFile, "utf8"), stderr: stderr.trim() };
    };
    try {
      expect(await download(`${base}/gone.tgz`)).toEqual({
        code: 1,
        kind: "permanent",
        stderr: "HTTP 404",
      });
      expect(await download(`${base}/busy.tgz`)).toEqual({
        code: 1,
        kind: "transient",
        stderr: "HTTP 503",
      });
      expect(await download(`${base}/slow-down.tgz`)).toEqual({
        code: 1,
        kind: "transient",
        stderr: "HTTP 429",
      });
      const refused = await download(`http://127.0.0.1:${await closedLoopbackPort()}/core.tgz`);
      expect(refused).toMatchObject({ code: 1, kind: "transient" });
      // The cause, not just "fetch failed".
      expect(refused.stderr).toContain("ECONNREFUSED");
    } finally {
      server.close();
      rmSync(dir, { recursive: true, force: true });
    }
  });
});

// The start script as it runs in a Sandbox, against a fake `node` on PATH:
// it fails every download and, given a core addon, logs the core's version,
// app id and options, then waits to be stopped.
describe.skipIf(process.platform !== "linux")("vercel() start script", () => {
  let root: string;
  const children: ChildProcess[] = [];
  /** What the start scripts wrote to stderr (which the Sandbox appends to /data/server.log). */
  let stderr = "";

  beforeEach(() => {
    root = mkdtempSync(join(tmpdir(), "jazz-start-"));
    stderr = "";
    mkdirSync(join(root, "data/bin"), { recursive: true });
    mkdirSync(join(root, "tmp"));
    mkdirSync(join(root, "fakebin"));
    writeFileSync(
      join(root, "fakebin/node"),
      [
        "#!/bin/bash",
        // Tarballs this test serves; a "flaky" URL fails like a network
        // error; any other like a 404.
        `if [[ "$2" == *fetch* ]] && [[ "$3" == *serve/* ]]; then cat "${join(root, "serve")}/\${3##*serve/}"; exit 0; fi`,
        'if [[ "$2" == *fetch* ]]; then [[ "$3" == *flaky* ]] && printf transient > "$4"; exit 1; fi',
        // The forward check (FORWARD_CHECK): these fake cores forward when they say so.
        'if [[ "$2" == *forwardSupported* ]]; then grep -q forward "$3" || { echo "forwardSupported() is 0" >&2; exit 3; }; exit 0; fi',
        "trap 'exit 0' TERM",
        'version=$(basename "$3" .node); version=${version#jazz-napi-}',
        `echo "$version $4 \${S3_BUCKET_NAME:-} $5" >> ${join(root, "servers.log")}`,
        "while true; do sleep 0.05; done",
        "",
      ].join("\n"),
    );
    chmodSync(join(root, "fakebin/node"), 0o755);
  });

  afterEach(() => {
    for (const child of children.splice(0)) child.kill("SIGKILL");
    const pid = read("tmp/jazz.pid");
    if (pid) spawnSync("kill", ["-9", pid]);
  });

  const read = (path: string) =>
    existsSync(join(root, path)) ? readFileSync(join(root, path), "utf8").trim() : undefined;

  function installFake(version: string) {
    writeFileSync(join(root, `data/bin/jazz-napi-${version}.node`), "addon");
  }

  /** What the fake core logged, its options parsed. */
  const servers = () =>
    read("servers.log")!
      .split("\n")
      .map((line) => {
        const [version, appId, bucket, ...options] = line.split(" ");
        return { version, appId, bucket, options: JSON.parse(options.join(" ")) };
      });

  const trust = {
    issuer: "https://oidc.vercel.com/garden-co",
    audience: "https://vercel.com/garden-co",
    subject: "owner:garden-co:project:app:environment:production",
  };

  /** Run a start; resolves with the exit code, or "running" once it became the server. */
  async function start(
    version: string,
    tarballUrl = "http://127.0.0.1:9/none.tgz",
    workload = trust,
    blobs?: Parameters<typeof startScript>[3],
  ) {
    const script = join(root, `start-${Math.random()}.sh`);
    writeFileSync(script, startScript(version, tarballUrl, workload, blobs, root));
    const child = spawn("bash", [script], {
      stdio: ["ignore", "ignore", "pipe"],
      detached: true,
      env: { ...process.env, PATH: `${join(root, "fakebin")}:${process.env.PATH}` },
    });
    child.stderr!.on("data", (chunk) => (stderr += chunk));
    children.push(child);
    const exited = new Promise<number>((resolve) =>
      child.on("exit", (code) => resolve(code ?? -1)),
    );
    const deadline = Date.now() + 10_000;
    for (;;) {
      const done = await Promise.race([exited, new Promise((r) => setTimeout(r, 50, "wait"))]);
      if (done !== "wait") return done as number;
      if (read("tmp/jazz.pid") === String(child.pid) && read("servers.log")) return "running";
      if (Date.now() > deadline) throw new Error("start neither exited nor ran a server");
    }
  }

  /** Waits until a script wrote `path`: how long that takes depends on the machine. */
  async function written(path: string) {
    const deadline = Date.now() + 10_000;
    while (!read(path)) {
      if (Date.now() > deadline) throw new Error(`nothing wrote ${path}`);
      await new Promise((r) => setTimeout(r, 10));
    }
  }

  const alive = (pid: string | undefined) => !!pid && spawnSync("kill", ["-0", pid]).status === 0;

  it("starts a core whose large values go to S3 under the project's role", async () => {
    installFake("1.0.0");
    const blobs = {
      bucket: "app-blobs",
      region: "us-east-1",
      roleArn: "arn:aws:iam::1:role/vercel",
      prefix: "it's/",
    };
    expect(await start("1.0.0", undefined, trust, blobs)).toBe("running");
    const [server] = servers();
    expect(server!.bucket).toBe("app-blobs");
    expect(server!.options.blobs).toEqual({
      kind: "s3",
      roleFromWorkload: true,
      environment: "production",
      prefix: "it's/",
    });
  });

  it("starts a core whose large values go to the project's Blob store", async () => {
    installFake("1.0.0");
    expect(await start("1.0.0", undefined, trust, { storeId: "abc", prefix: "it's/" })).toBe(
      "running",
    );
    expect(servers()[0]!.options.blobs).toEqual({
      kind: "vercel-blob",
      tokenFromWorkload: true,
      storeId: "abc",
      environment: "production",
      prefix: "it's/",
    });
  });

  it("starts once, leaves the same version alone, and upgrades to a newer one", async () => {
    installFake("1.0.0");
    expect(await start("1.0.0")).toBe("running");
    const first = read("tmp/jazz.pid");
    expect(read("data/version")).toBe("1.0.0");
    // The core generates its app id on the Drive, and runs as it, trusting
    // only the workload.
    const appId = read("data/app-id");
    expect(appId).toMatch(/^[0-9a-f-]{36}$/);
    expect(servers()).toEqual([
      {
        version: "1.0.0",
        appId,
        bucket: "",
        options: {
          port: 1625,
          dataDir: `${root}/data/store`,
          blobs: { kind: "sqlite" },
          trustedWorkload: trust,
        },
      },
    ]);

    expect(await start("1.0.0")).toBe(0);
    expect(read("tmp/jazz.pid")).toBe(first);

    installFake("2.0.0");
    expect(await start("2.0.0")).toBe("running");
    expect(alive(first)).toBe(false);
    expect(read("tmp/jazz.version")).toBe("2.0.0");
    // The older core is pruned: it never runs on this Drive again.
    expect(existsSync(join(root, "data/bin/jazz-napi-1.0.0.node"))).toBe(false);
  });

  it("never retargets a running core to another workload", async () => {
    installFake("1.0.0");
    expect(await start("1.0.0")).toBe("running");
    const first = read("tmp/jazz.pid");
    expect(read("data/trust")).toBe(`${trust.issuer} ${trust.audience} ${trust.subject}`);
    const other = { ...trust, subject: "owner:garden-co:project:app:environment:preview" };
    expect(await start("1.0.0", undefined, other)).toBe(1);
    // With 2.0.0 already installed, nothing else can stop this start.
    installFake("2.0.0");
    expect(await start("2.0.0", undefined, other)).toBe(1);
    expect(alive(first)).toBe(true);
    expect(read("data/trust")).toContain(trust.subject);
    expect(read("servers.log")!.split("\n")).toHaveLength(1);
  });

  it("pins a core that an older script started, on its next start", async () => {
    installFake("1.0.0");
    expect(await start("1.0.0")).toBe("running");
    rmSync(join(root, "data/trust"));
    expect(await start("1.0.0")).toBe(0);
    expect(read("data/trust")).toContain(trust.subject);
  });

  it("never moves a newer server back", async () => {
    installFake("2.0.0");
    expect(await start("2.0.0")).toBe("running");
    const running = read("tmp/jazz.pid");
    expect(await start("1.0.0")).toBe(0);
    expect(read("tmp/jazz.pid")).toBe(running);

    // With nothing running, an older start runs the newer server.
    spawnSync("kill", [running!]);
    await new Promise((r) => setTimeout(r, 200));
    expect(await start("1.0.0")).toBe("running");
    expect(read("tmp/jazz.version")).toBe("2.0.0");
  });

  it("refuses to start when the newer server this Drive needs is missing", async () => {
    installFake("1.0.0");
    writeFileSync(join(root, "data/version"), "9.0.0\n");
    expect(await start("1.0.0")).toBe(1);
    expect(read("data/version")).toBe("9.0.0");
    expect(existsSync(join(root, "data/bin/jazz-napi-1.0.0.node"))).toBe(true);
  });

  it("keeps the old server up when the new one fails to download", async () => {
    installFake("1.0.0");
    expect(await start("1.0.0")).toBe("running");
    const running = read("tmp/jazz.pid");
    expect(await start("2.0.0")).not.toBe("running");
    expect(alive(running)).toBe(true);
    expect(read("data/version")).toBe("1.0.0");
  });

  it("says why a core can't be downloaded, and whether retrying can help", async () => {
    expect(await start("2.0.0", "http://127.0.0.1:9/missing.tgz")).toBe(1);
    const error = read("tmp/jazz-2.0.0.error")!;
    expect(error).toMatch(
      /^start-[\d.]+ permanent: could not download the core for 2\.0\.0 from http:\/\/127\.0\.0\.1:9\/missing\.tgz/,
    );
    expect(error).toContain("coreTarballUrl");
    expect(existsSync(join(root, "data/bin/jazz-napi-2.0.0.node.tmp"))).toBe(false);
    expect(await start("2.0.0", "http://127.0.0.1:9/flaky.tgz")).toBe(1);
    expect(read("tmp/jazz-2.0.0.error")).toMatch(/^\S+ transient: could not download/);
    // A later start that succeeds clears it.
    installFake("2.0.0");
    expect(await start("2.0.0")).toBe("running");
    expect(read("tmp/jazz-2.0.0.error")).toBeUndefined();
  });

  it("keeps each version's start failure to itself", async () => {
    expect(await start("2.0.0", "http://127.0.0.1:9/missing.tgz")).toBe(1);
    installFake("1.0.0");
    expect(await start("1.0.0")).toBe("running");
    expect(read("tmp/jazz-2.0.0.error")).toMatch(/^\S+ permanent:/);
    expect(read("tmp/jazz-1.0.0.error")).toBeUndefined();
  });

  it("never runs a core on a Drive whose core was handed over", async () => {
    installFake("1.0.0");
    writeFileSync(
      join(root, "data/moved"),
      '{"format":1,"successor":"jazz-prj-x-production-g1"}\n',
    );
    expect(await start("1.0.0")).toBe(1);
    expect(read("tmp/jazz-1.0.0.error")).toMatch(
      /^\S+ moved: this core moved to jazz-prj-x-production-g1$/,
    );
    expect(read("servers.log")).toBeUndefined();
  });

  it("runs no core while a handover fences its Drive, and runs one again once it's gone", async () => {
    installFake("1.0.0");
    writeFileSync(join(root, "data/handover-fence"), '{"attempt":"a","since":1}');
    expect(await start("1.0.0")).toBe(1);
    expect(read("tmp/jazz-1.0.0.error")).toMatch(
      /^\S+ transient: this core is being handed over \(\{"attempt":"a","since":1\}\)$/,
    );
    expect(read("servers.log")).toBeUndefined();
    rmSync(join(root, "data/handover-fence"));
    expect(await start("1.0.0")).toBe("running");
  });

  it("stops the running core for a handover's cutover", async () => {
    installFake("1.0.0");
    expect(await start("1.0.0")).toBe("running");
    const running = read("tmp/jazz.pid");
    const stopped = spawnSync("bash", ["-c", stopCoreScript(root), "jazz-handover", "5"]);
    expect(stopped.status).toBe(0);
    // Exited (this test's process reaps it later, so it may linger as a zombie).
    const state = existsSync(`/proc/${running}/stat`)
      ? readFileSync(`/proc/${running}/stat`, "utf8").split(" ")[2]
      : "gone";
    expect(["Z", "gone"]).toContain(state);
    // With nothing running, it has nothing to do.
    expect(spawnSync("bash", ["-c", stopCoreScript(root), "jazz-handover", "5"]).status).toBe(0);
  });

  it("stops a core whose start was already under way when the handover fenced the Drive", async () => {
    installFake("1.0.0");
    // A start that passed its fence check holds the start lock, and only
    // launches its core a moment later.
    const lateStart = spawn(
      "bash",
      [
        "-c",
        `exec 9>"$R/tmp/jazz.lock"; flock 9; echo held > "$R/tmp/late-start"; sleep 0.5; echo $$ > "$R/tmp/jazz.pid"; exec 9>&-; exec "$R/fakebin/node" -e launcher "$R/data/bin/jazz-napi-1.0.0.node" app '{}'`,
      ],
      { env: { ...process.env, R: root }, stdio: "ignore" },
    );
    children.push(lateStart);
    await written("tmp/late-start");
    writeFileSync(join(root, "data/handover-fence"), '{"attempt":"a","since":1}');
    // The cutover's stop waits for that start, then stops its core.
    const stopped = spawnSync("bash", ["-c", stopCoreScript(root), "jazz-handover", "5"]);
    expect(stopped.status).toBe(0);
    await new Promise((r) => setTimeout(r, 300));
    const state = existsSync(`/proc/${lateStart.pid}/stat`)
      ? readFileSync(`/proc/${lateStart.pid}/stat`, "utf8").split(" ")[2]
      : "gone";
    expect(["Z", "gone"]).toContain(state);
  });

  it("stops a start that hasn't yet exec'd its core when the cutover stops the core", async () => {
    installFake("1.0.0");
    // A start script past its lock and pid file, still bash for a moment.
    const script = join(root, "tmp/jazz-start-late.sh");
    writeFileSync(
      script,
      `echo $$ > "$R/tmp/jazz.pid"; sleep 1; exec "$R/fakebin/node" -e launcher "$R/data/bin/jazz-napi-1.0.0.node" app '{}'\n`,
    );
    const late = spawn("bash", [script], { env: { ...process.env, R: root }, stdio: "ignore" });
    children.push(late);
    await written("tmp/jazz.pid");
    const stopped = spawnSync("bash", ["-c", stopCoreScript(root), "jazz-handover", "5"]);
    expect(stopped.status).toBe(0);
    await new Promise((r) => setTimeout(r, 300));
    const state = existsSync(`/proc/${late.pid}/stat`)
      ? readFileSync(`/proc/${late.pid}/stat`, "utf8").split(" ")[2]
      : "gone";
    expect(["Z", "gone"]).toContain(state);
  });

  it("runs no core on a retired Drive, whatever version starts it and even without its trust", async () => {
    installFake("1.0.0");
    // What a retired source keeps: the retired version, no addon for it.
    // Earlier versions' errors suggest deleting the trust file to re-pin.
    writeFileSync(join(root, "data/version"), `${RETIRED_VERSION}\n`);
    expect(await start("1.0.0")).toBe(1);
    expect(read("tmp/jazz-1.0.0.error")).toMatch(
      /^\S+ permanent: 9999\.0\.0-handed-over owns this Drive but its core is missing/,
    );
    expect(read("servers.log")).toBeUndefined();
  });

  /** A core tarball this test serves at http://test/serve/<name>, holding `addon`. */
  function serveCore(name: string, addon: string) {
    const dir = join(root, "serve-build", name);
    mkdirSync(join(dir, "package"), { recursive: true });
    writeFileSync(join(dir, "package/jazz-napi.linux-x64-gnu.node"), addon);
    mkdirSync(join(root, "serve"), { recursive: true });
    spawnSync("tar", ["czf", join(root, "serve", name), "-C", dir, "package"]);
    return `http://test/serve/${name}`;
  }
  const installForwarder = (version: string, url: string, activate = true) =>
    spawnSync("bash", ["-c", installForwarderScript(version, url, root, activate)], {
      env: { ...process.env, PATH: `${join(root, "fakebin")}:${process.env.PATH}` },
    });

  /** jazz-tools 2.0.0-beta.6's own start script, as released (a fixture). */
  async function startReleasedBeta6() {
    const script = readFileSync(
      join(import.meta.dirname, "fixtures/vercel-start-script-2.0.0-beta.6.sh"),
      "utf8",
    )
      .replaceAll("@@VERSION@@", "2.0.0-beta.6")
      .replaceAll("@@TARBALL_URL@@", "http://127.0.0.1:9/none.tgz")
      .replaceAll("@@ISSUER@@", trust.issuer)
      .replaceAll("@@AUDIENCE@@", trust.audience)
      .replaceAll("@@SUBJECT@@", trust.subject)
      .replaceAll("@@ROOT@@", root);
    const path = join(root, `start-${Math.random()}.sh`);
    writeFileSync(path, script);
    const child = spawn("bash", [path], {
      stdio: ["ignore", "ignore", "pipe"],
      detached: true,
      env: { ...process.env, PATH: `${join(root, "fakebin")}:${process.env.PATH}` },
    });
    child.stderr!.on("data", (chunk) => (stderr += chunk));
    children.push(child);
    const exited = new Promise<number>((resolve) =>
      child.on("exit", (code) => resolve(code ?? -1)),
    );
    const deadline = Date.now() + 10_000;
    for (;;) {
      const done = await Promise.race([exited, new Promise((r) => setTimeout(r, 50, "wait"))]);
      if (done !== "wait") return done as number;
      if (read("tmp/jazz.pid") === String(child.pid) && read("servers.log")) return "running";
      if (Date.now() > deadline) throw new Error("start neither exited nor ran a server");
    }
  }

  /** A first Sandbox's Drive right after its handover: moved, fenced, unstartable. */
  function retiredBase() {
    // The core it ran: beta.6's, which can't forward.
    installFake("2.0.0-beta.6");
    writeFileSync(join(root, "data/version"), `${RETIRED_VERSION}\n`);
    writeFileSync(join(root, "data/trust"), `${fencedTrust("b-g1")}\n`);
    writeFileSync(join(root, "data/moved"), '{"format":1,"successor":"b-g1","base":"b"}\n');
    writeFileSync(join(root, "data/app-id"), "app\n");
  }

  it("installs a core that forwards under a version no release uses, and makes it the Drive's newest", () => {
    retiredBase();
    const done = installForwarder("2.0.0-beta.7", serveCore("forwarding.tgz", "addon forward"));
    expect(done.status).toBe(0);
    expect(read("data/version")).toBe("9999.0.0-forwarder-2.0.0-beta.7");
    expect(read("data/bin/jazz-napi-9999.0.0-forwarder-2.0.0-beta.7.node")).toBe("addon forward");
  });

  it("never installs a core that can't forward, from a tarball or already on the Drive", () => {
    retiredBase();
    // An older coreTarballUrl (or a build of the same version string):
    // the beta.6 core already on the Drive is no stand-in either.
    const done = installForwarder("2.0.0-beta.6", serveCore("old-core.tgz", "addon"));
    expect(done.status).toBe(3);
    expect(done.stdout.toString()).toMatch(/can't forward .*the Drive stays fenced/);
    expect(read("data/version")).toBe(RETIRED_VERSION);
    expect(existsSync(join(root, "data/bin/jazz-napi-9999.0.0-forwarder-2.0.0-beta.6.node"))).toBe(
      false,
    );
    // A failed download installs nothing either.
    const failed = installForwarder("2.0.0-beta.7", "http://127.0.0.1:9/missing.tgz");
    expect(failed.status).toBe(1);
    expect(read("data/version")).toBe(RETIRED_VERSION);
  });

  it("released beta.6 start scripts run the forwarding core on a retired Drive, never the stale store's", async () => {
    retiredBase();
    expect(
      installForwarder("2.0.0-beta.7", serveCore("forwarding.tgz", "addon forward")).status,
    ).toBe(0);
    // The handover gives the base its trust back once that core is in.
    writeFileSync(join(root, "data/trust"), `${trust.issuer} ${trust.audience} ${trust.subject}\n`);
    expect(await startReleasedBeta6()).toBe("running");
    expect(servers().map((server) => server.version)).toEqual(["9999.0.0-forwarder-2.0.0-beta.7"]);
  });

  it("released beta.6 start scripts run no core on a retired Drive whose forwarder couldn't be installed", async () => {
    retiredBase();
    expect(installForwarder("2.0.0-beta.6", serveCore("old-core.tgz", "addon")).status).toBe(3);
    // Fenced: the trust names no workload.
    expect(await startReleasedBeta6()).toBe(1);
    // And with the trust deleted, as beta.6's errors suggest: still nothing.
    rmSync(join(root, "data/trust"));
    expect(await startReleasedBeta6()).toBe(1);
    expect(read("servers.log")).toBeUndefined();
  });

  it("installs the forwarding core ahead of the cutover without making it the Drive's core", () => {
    retiredBase();
    const url = serveCore("forwarding.tgz", "addon forward");
    expect(installForwarder("2.0.0-beta.7", url, false).status).toBe(0);
    expect(read("data/bin/jazz-napi-9999.0.0-forwarder-2.0.0-beta.7.node")).toBe("addon forward");
    expect(read("data/version")).toBe(RETIRED_VERSION);
    // At retirement it is checked again, then made the Drive's core.
    rmSync(join(root, "serve/forwarding.tgz"));
    expect(installForwarder("2.0.0-beta.7", url).status).toBe(0);
    expect(read("data/version")).toBe("9999.0.0-forwarder-2.0.0-beta.7");
  });

  it("starts the forwarding core in a retired base right away, and nothing else", async () => {
    retiredBase();
    const run = () => {
      const child = spawn("bash", ["-c", forwarderStartScript(trust, undefined, root)], {
        stdio: "ignore",
        env: { ...process.env, PATH: `${join(root, "fakebin")}:${process.env.PATH}` },
      });
      children.push(child);
      return new Promise<number>((resolve) => child.on("exit", (code) => resolve(code ?? -1)));
    };
    // No forwarding core yet: it refuses (the retired version names none).
    expect(await run()).toBe(1);
    expect(read("servers.log")).toBeUndefined();
    expect(
      installForwarder("2.0.0-beta.7", serveCore("forwarding.tgz", "addon forward")).status,
    ).toBe(0);
    void run();
    for (let i = 0; i < 100 && !read("servers.log"); i++)
      await new Promise((r) => setTimeout(r, 50));
    expect(servers().map((server) => server.version)).toEqual(["9999.0.0-forwarder-2.0.0-beta.7"]);
  });

  it("this version's start script never starts a core on a retired Drive: it follows the base", async () => {
    retiredBase();
    expect(
      installForwarder("2.0.0-beta.7", serveCore("forwarding.tgz", "addon forward")).status,
    ).toBe(0);
    writeFileSync(join(root, "data/trust"), `${trust.issuer} ${trust.audience} ${trust.subject}\n`);
    expect(await start("2.0.0-beta.7")).toBe(1);
    expect(read("tmp/jazz-2.0.0-beta.7.error")).toMatch(/^\S+ moved: this core moved to b-g1$/);
    expect(read("servers.log")).toBeUndefined();
  });

  it("says why it won't run an older core than the Drive's", async () => {
    installFake("1.0.0");
    writeFileSync(join(root, "data/version"), "9.0.0\n");
    expect(await start("1.0.0")).toBe(1);
    expect(read("tmp/jazz-1.0.0.error")).toMatch(
      /^\S+ permanent: 9\.0\.0 owns this Drive but its core is missing/,
    );
  });

  it("ignores a stale pid file that names another process", async () => {
    installFake("1.0.0");
    const bystander = spawn("sleep", ["30"], { stdio: "ignore" });
    children.push(bystander);
    writeFileSync(join(root, "tmp/jazz.pid"), `${bystander.pid}\n`);
    writeFileSync(join(root, "tmp/jazz.version"), "0.9.0\n");
    expect(await start("1.0.0")).toBe("running");
    expect(alive(String(bystander.pid))).toBe(true);
  });

  it("says nothing about a pid file that is missing or names a process that is gone", async () => {
    installFake("1.0.0");
    // A Drive's first start: no pid file yet.
    expect(await start("1.0.0")).toBe("running");
    // A start after the Sandbox stopped: the pid file outlived its process.
    const gone = spawnSync("true").pid;
    spawnSync("kill", ["-9", read("tmp/jazz.pid")!]);
    writeFileSync(join(root, "tmp/jazz.pid"), `${gone}\n`);
    expect(await start("1.0.0")).toBe("running");
    expect(stderr).not.toContain("cmdline");
    expect(stderr).toBe("");
  });

  it("runs one server when several instances start at once", async () => {
    installFake("1.0.0");
    const results = await Promise.all([start("1.0.0"), start("1.0.0"), start("1.0.0")]);
    expect(results.filter((result) => result === "running")).toHaveLength(1);
    expect(results.filter((result) => result === 0)).toHaveLength(2);
    expect(read("servers.log")!.split("\n")).toHaveLength(1);
  });

  /** Wait until `check` holds (within a few seconds). */
  async function until(check: () => boolean) {
    const deadline = Date.now() + 5_000;
    while (!check()) {
      if (Date.now() > deadline) throw new Error("timed out");
      await new Promise((r) => setTimeout(r, 50));
    }
  }

  it("tells a core that opens its store from one that listens, a start under way, and nothing", async () => {
    // Closed until the test itself listens there, as the core would.
    const port = await closedLoopbackPort();
    const state = () =>
      spawnSync("bash", ["-c", coreStateScript(root, port), "jazz-core-state"], {
        encoding: "utf8",
      }).stdout.trim();
    expect(state()).toBe("down");

    // A start holds the lock while it downloads the core (or stops another
    // version's): nothing runs yet, but nothing else needs to start.
    const holder = spawn(
      "bash",
      ["-c", `exec 9>${JSON.stringify(join(root, "tmp/jazz.lock"))}; flock 9; sleep 30`],
      { stdio: "ignore", detached: true },
    );
    children.push(holder);
    await until(() => state() === "starting");
    process.kill(-holder.pid!, "SIGKILL");
    await until(() => state() === "down");

    // The core's process runs, its port not open yet: it opens its store.
    installFake("1.0.0");
    expect(await start("1.0.0")).toBe("running");
    expect(state()).toMatch(/^opening \d+$/);
    const listening = createNetServer().listen(port, "127.0.0.1");
    await new Promise((resolve) => listening.once("listening", resolve));
    try {
      expect(state()).toMatch(/^listening \d+$/);
    } finally {
      listening.close();
    }

    // A pid file naming another process (a resumed snapshot) is no core.
    spawnSync("kill", ["-9", read("tmp/jazz.pid")!]);
    await until(() => state() === "down");
  });

  it("lets exactly one waiter claim each session's recycle", async () => {
    const claim = (session: string) =>
      new Promise<number>((resolve) =>
        spawn("bash", ["-c", claimRecycleScript(root), "jazz-claim-recycle", session]).on(
          "exit",
          (code) => resolve(code ?? -1),
        ),
      );
    const first = await Promise.all([1, 2, 3, 4, 5].map(() => claim("1000")));
    expect(first.filter((code) => code === 0)).toHaveLength(1);
    expect(await claim("1000")).toBe(1);
    // The next session is claimed afresh, and the earlier claim dropped.
    expect(await claim("2000")).toBe(0);
    expect(await claim("2000")).toBe(1);
    expect(existsSync(join(root, "tmp/jazz-recycled-1000"))).toBe(false);
    // A claim given back after a failed stop can be claimed again.
    spawnSync("bash", ["-c", releaseRecycleScript(root), "jazz-release-recycle", "2000"]);
    expect(await claim("2000")).toBe(0);
  });

  // uutils' mkdir (Ubuntu's coreutils since 25.10) exits 0 when it loses the
  // race to a concurrent mkdir of the same path, as if it had made it: a claim
  // must not rest on mkdir failing. This mkdir does what that race does, every time.
  it("keeps a recycle claim exclusive with a mkdir that succeeds on an existing directory", () => {
    writeFileSync(join(root, "fakebin/mkdir"), '#!/bin/bash\nexec /bin/mkdir -p "$@"\n');
    chmodSync(join(root, "fakebin/mkdir"), 0o755);
    const env = { ...process.env, PATH: `${join(root, "fakebin")}:${process.env.PATH}` };
    const claim = (session: string) =>
      spawnSync("bash", ["-c", claimRecycleScript(root), "jazz-claim-recycle", session], { env })
        .status;
    expect(claim("1000")).toBe(0);
    expect(claim("1000")).toBe(1);
    // A claim an earlier release made as a directory still holds its session.
    mkdirSync(join(root, "tmp/jazz-recycled-3000"));
    expect(claim("3000")).toBe(1);
    // And is dropped, like any other, once the next session is claimed.
    expect(claim("4000")).toBe(0);
    expect(existsSync(join(root, "tmp/jazz-recycled-3000"))).toBe(false);
  });
});

// The launcher the start script execs, in this machine's Node, with a
// stand-in for the core addon whose store takes a moment to open.
describe("vercel() core launcher", () => {
  let dir: string;
  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), "jazz-launcher-"));
  });
  afterEach(() => rmSync(dir, { recursive: true, force: true }));

  /** Run the launcher with an addon whose `serveCore` is `body`; resolves when it exits. */
  function launch(body: string) {
    const addon = join(dir, "addon.cjs");
    writeFileSync(addon, `exports.serveCore = () => {\n${body}\n};\n`);
    const child = spawn(process.execPath, ["-e", CORE_LAUNCHER, addon, "app", "{}"], {
      env: { ...process.env, MARK: join(dir, "opening") },
    });
    let stderr = "";
    child.stderr.on("data", (chunk) => (stderr += chunk));
    const exited = new Promise<{ code: number | null; signal: string | null; stderr: string }>(
      (resolve) => child.on("exit", (code, signal) => resolve({ code, signal, stderr })),
    );
    return { child, exited };
  }

  // Like `jazz_server::run_until`: a stop asked for while the store opens
  // takes effect once it has opened.
  const opensIn = (ms: number) => `
    let stop = false, open = false, done;
    const closed = new Promise((resolve) => (done = resolve));
    require("node:fs").writeFileSync(process.env.MARK, "");
    setTimeout(() => { open = true; if (stop) { console.error("stopped once open"); done(); } }, ${ms});
    return { stop() { stop = true; if (open) done(); }, closed: () => closed };`;

  it("logs a stop that arrives while the core opens its store", async () => {
    const { child, exited } = launch(opensIn(1_000));
    const deadline = Date.now() + 5_000;
    while (!existsSync(join(dir, "opening")) && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 20));
    }
    child.kill("SIGTERM");
    const { code, stderr } = await exited;
    expect(stderr).toMatch(
      /^\d{4}-\d\d-\d\dT\S+ jazz: SIGTERM \d+ s after the core launched; asking it to stop \(a core still opening its store stops once it has opened\)$/m,
    );
    expect(stderr).toContain("stopped once open");
    expect(code).toBe(0);
  });

  it("catches a stop that arrives before the core has even started opening", async () => {
    // The signal lands while `serveCore` runs: the handlers are already in place.
    const { exited } = launch(`process.kill(process.pid, "SIGTERM");${opensIn(200)}`);
    const { code, signal, stderr } = await exited;
    expect({ code, signal }).toEqual({ code: 0, signal: null });
    expect(stderr).toMatch(/jazz: SIGTERM \d+ s after the core launched/);
    expect(stderr).toContain("stopped once open");
  });
});

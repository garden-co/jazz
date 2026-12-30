#!/usr/bin/env python3
"""Builds and compares the Blood and Rust versions. Run sqlite/build.sh first.

    bench.py [speed] [wasm] [size] [compile]     default: all of them

Every run also checks that both languages compute the same thing.
"""
import gzip, json, os, shutil, statistics, subprocess, sys, tempfile, time
from pathlib import Path

HERE = Path(__file__).resolve().parent
OUT = HERE / "out"
BLOOD = os.environ.get("BLOOD") or shutil.which("blood") or str(Path.home() / ".blood/bin/blood")
RUST_NATIVE = HERE / "rust/target/release/minijazz"
RUST_WASM = HERE / "rust/target/wasm32-unknown-unknown/release/minijazz.wasm"
WASM_ENV = {"BLOOD_WASM_LD": str(HERE / "sqlite/wasm-ld.sh"), "RUSTFLAGS": "-C target-feature=+simd128"}
WASM_TARGET = ["--target", "wasm32-unknown-unknown"]


def run(cmd, cwd=HERE, **env):
    done = subprocess.run([str(c) for c in cmd], cwd=cwd, env={**os.environ, **env}, capture_output=True, text=True)
    if done.returncode:
        sys.exit(f"{cmd}\n{done.stdout}{done.stderr}")
    return done.stdout


def build():
    OUT.mkdir(exist_ok=True)
    run([BLOOD, "build", "--release", "-o", OUT / "blood"], HERE / "blood")
    run(["cargo", "build", "--release"], HERE / "rust")
    run([BLOOD, "build", "minijazz", "--release", "--emit", "cdylib", *WASM_TARGET, "-o", OUT / "blood.wasm"], HERE / "blood", **WASM_ENV)
    run(["cargo", "build", "--release", "--lib", *WASM_TARGET], HERE / "rust", **WASM_ENV)


def row(name, blood, rust, unit="ms"):
    b, r = statistics.median(blood), statistics.median(rust)
    spread = lambda xs: f"{min(xs):.1f}-{max(xs):.1f}"
    print(f"{name:22} blood {b:8.1f} ({spread(blood)})   rust {r:8.1f} ({spread(rust)}) {unit}   {b / r:.2f}x", flush=True)


def turns(rounds):
    """Blood and Rust in alternating order."""
    for i in range(rounds):
        yield from [("blood", OUT / "blood"), ("rust", RUST_NATIVE)][:: 1 if i % 2 else -1]


def same(name, sums):
    assert len(sums) == 1, f"{name}: the two differ: {sums}"


def speed():
    times, sums = {}, {}
    for lang, exe in turns(4):
        for line in run([exe, "memory", 60000, 3]).splitlines():
            name, ns, checksum = line.split()
            sums.setdefault(name, set()).add(checksum)
            times.setdefault(name, {}).setdefault(lang, []).append(int(ns) / 1e6)
    for name in sums:
        same(name, sums[name])
        if name not in ("check", "state"):
            row(name, times[name]["blood"], times[name]["rust"])
    for mode in "plain", "durable":
        times, sums = {}, set()
        for lang, exe in turns(5):
            with tempfile.TemporaryDirectory(dir="/var/tmp") as d:
                out = run([exe, mode, f"{d}/db"]).split()
            sums.add(out[7])
            for i in 0, 2, 4:
                times.setdefault(out[i], {}).setdefault(lang, []).append(int(out[i + 1]) / 1e6)
        same(mode, sums)
        for part, t in times.items():
            if any(t["blood"]):
                row(f"{mode} {part}", t["blood"], t["rust"])


def wasm():
    out = run(["node", HERE / "bench.mjs", 20000, 9, f"blood={OUT / 'blood.wasm'}", f"rust={RUST_WASM}"])
    for name, t in json.loads(out).items():
        row(f"wasm {name}", t["blood"], t["rust"])


def size():
    for name, blood, rust in ("native", OUT / "blood", RUST_NATIVE), ("wasm", OUT / "blood.wasm", RUST_WASM):
        kb = lambda f: f"{f.stat().st_size / 1000:.0f} KB ({len(gzip.compress(f.read_bytes(), 9)) / 1000:.0f} gzipped)"
        print(f"{name} size: blood {kb(blood)}, rust {kb(rust)}")


def compile():
    """From nothing, then after an edit to the core. SQLite is built already for both."""
    # The copies are outside the repo, so name its Rust version.
    toolchain = run(["rustup", "show", "active-toolchain"], HERE / "rust").split()[0]
    skip = shutil.ignore_patterns("target", "out", ".blood")
    for lang, cmds in {
        "blood": {"release": [BLOOD, "build", "--release", "-o", "app"]},
        "rust": {
            "default-release": ["cargo", "build", "--offline", "--profile", "default-release"],
            "release": ["cargo", "build", "--offline", "--release"],
        },
    }.items():
        for profile, cmd in cmds.items():
            cold, edit = [], []
            for _ in range(3):
                with tempfile.TemporaryDirectory(dir="/var/tmp") as d:
                    for part in "blood", "rust":
                        shutil.copytree(HERE / part, f"{d}/{part}", ignore=skip)
                    # Blood caches what it built under the home directory.
                    env = {"HOME": d} if lang == "blood" else {"RUSTUP_TOOLCHAIN": toolchain}
                    timed = lambda: (t := time.time(), run(cmd, f"{d}/{lang}", **env), time.time() - t)[2]
                    cold.append(timed())
                    core = Path(d, lang, "core.blood" if lang == "blood" else "src/core.rs")
                    before = core.read_text()
                    core.write_text(before.replace("(lo + hi) / 2", "lo + (hi - lo) / 2"))
                    assert core.read_text() != before
                    edit.append(timed())
            print(f"compile {lang} {profile}: cold {statistics.median(cold):.2f} s, edit {statistics.median(edit):.2f} s", flush=True)


if __name__ == "__main__":
    build()
    for part in sys.argv[1:] or ["speed", "wasm", "size", "compile"]:
        {"speed": speed, "wasm": wasm, "size": size, "compile": compile}[part]()

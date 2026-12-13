#!/usr/bin/env python3
"""One-command benchmark: croc over the TCP relay versus QUIC, under loss and delay.

Topology (all Docker containers, see src/docs/TESTING.md):

    sender (net A) --- router (netimpair: delay/loss/rate) --- net B: relay, receiver

Every packet between the two networks crosses the router, so both the TCP
relay path (sender -> relay) and the direct QUIC path (sender <-> receiver)
cross the same impaired link exactly once. The relay and receiver share net B
and talk to each other without impairment.

Usage (from the repository root):

    python scripts/bench/bench.py                 # full matrix, writes results/<time>/
    python scripts/bench/bench.py --quick         # smoke test, about two minutes
    python scripts/bench/report.py results/<time> # tables and SVG charts

Only the Python standard library, Go and Docker are needed.
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import os
import platform
import shlex
import statistics
import subprocess
import sys
import time
import uuid
from pathlib import Path

BENCH = Path(__file__).resolve().parent
ROOT = BENCH.parents[1]
IMAGE = "croc-bench"
NET_A, NET_B = "172.31.71.0/24", "172.31.72.0/24"
ROUTER_A, ROUTER_B = "172.31.71.254", "172.31.72.254"
SENDER_IP, RELAY_IP, RECEIVER_IP = "172.31.71.10", "172.31.72.10", "172.31.72.20"
RELAY = f"{RELAY_IP}:9009"
ROUTER, SENDER, RECEIVER, RELAYC = (f"crocbench-{n}" for n in ("router", "sender", "receiver", "relay"))
NETS = ("crocbench-a", "crocbench-b")

FIELDS = [
    "kind", "transport", "selected", "rtt_ms", "loss_pct", "rate", "rep", "size_bytes",
    "duration_s", "throughput_mbps", "ttff_ms", "latency_p50_ms", "latency_p95_ms",
    "stalls", "seek_ms", "ok", "error", "code",
]


def log(msg: str) -> None:
    print(f"[{dt.datetime.now():%H:%M:%S}] {msg}", flush=True)


def run(cmd: list[str], check: bool = True, timeout: float | None = None, env: dict | None = None) -> subprocess.CompletedProcess:
    res = subprocess.run(cmd, text=True, capture_output=True, timeout=timeout, env=env)
    if check and res.returncode != 0:
        raise RuntimeError(f"{shlex.join(cmd)} failed ({res.returncode}): {res.stderr.strip() or res.stdout.strip()}")
    return res


def exec_args(container: str, script: str, env: dict | None = None, detach: bool = False) -> list[str]:
    args = ["docker", "exec"]
    if detach:
        args.append("-d")
    for k, v in (env or {}).items():
        args += ["-e", f"{k}={v}"]
    return args + [container, "sh", "-c", script]


def dexec(container: str, script: str, env: dict | None = None, timeout: float | None = 60, check: bool = True) -> subprocess.CompletedProcess:
    return run(exec_args(container, script, env), check=check, timeout=timeout)


def dexec_bg(container: str, script: str, env: dict | None = None) -> subprocess.Popen:
    return subprocess.Popen(exec_args(container, script, env), stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def read_json(container: str, path: str) -> dict:
    return json.loads(dexec(container, f"cat {path}").stdout)


def parse_size(s: str) -> int:
    s = s.strip().upper()
    for suffix, mult in (("G", 10**9), ("M", 10**6), ("K", 10**3)):
        if s.endswith(suffix):
            return int(float(s[:-1]) * mult)
    return int(s)


def docker_arch() -> str:
    arch = run(["docker", "info", "--format", "{{.Architecture}}"]).stdout.strip()
    return {"x86_64": "amd64", "aarch64": "arm64"}.get(arch, arch)


def build() -> None:
    out = BENCH / ".build"
    out.mkdir(exist_ok=True)
    env = dict(os.environ, GOOS="linux", GOARCH=docker_arch(), CGO_ENABLED="0")
    log(f"building linux/{env['GOARCH']} binaries")
    subprocess.run(["go", "build", "-trimpath", "-o", str(out / "croc"), "."], cwd=ROOT, env=env, check=True)
    for tool in ("netimpair", "benchtool"):
        subprocess.run(["go", "build", "-trimpath", "-o", str(out / tool), f"./{tool}"], cwd=BENCH / "tools", env=env, check=True)
    log("building Docker image")
    subprocess.run(["docker", "build", "-q", "-t", IMAGE, str(BENCH)], check=True, stdout=subprocess.DEVNULL)


def teardown() -> None:
    run(["docker", "rm", "-f", ROUTER, SENDER, RECEIVER, RELAYC], check=False)
    run(["docker", "network", "rm", *NETS], check=False)


def setup() -> None:
    teardown()
    log("creating networks and containers")
    run(["docker", "network", "create", "--subnet", NET_A, NETS[0]])
    run(["docker", "network", "create", "--subnet", NET_B, NETS[1]])
    run(["docker", "run", "-d", "--init", "--name", ROUTER, "--privileged", "--network", NETS[0], "--ip", ROUTER_A, IMAGE, "sleep", "infinity"])
    run(["docker", "network", "connect", "--ip", ROUTER_B, NETS[1], ROUTER])
    common = ["docker", "run", "-d", "--init", "--cap-add", "NET_ADMIN"]
    run(common + ["--name", SENDER, "--network", NETS[0], "--ip", SENDER_IP, IMAGE, "sh", "-c",
                  f"ip route add {NET_B} via {ROUTER_A} && mkdir -p /data && exec sleep infinity"])
    run(common + ["--name", RECEIVER, "--network", NETS[1], "--ip", RECEIVER_IP, IMAGE, "sh", "-c",
                  f"ip route add {NET_A} via {ROUTER_B} && mkdir -p /out && exec sleep infinity"])
    run(common + ["--name", RELAYC, "--network", NETS[1], "--ip", RELAY_IP, IMAGE, "sh", "-c",
                  f"ip route add {NET_A} via {ROUTER_B} && exec croc relay"])
    time.sleep(1.5)


def set_link(rtt_ms: float, loss: float, rate: str) -> float | None:
    dexec(ROUTER, f"router.sh {NET_A} -delay {rtt_ms / 2}ms -loss {loss} -rate {rate}", timeout=30)
    # Measured RTT, for the record. With loss some pings are dropped.
    res = dexec(SENDER, f"ping -c 5 -i 0.2 -W 2 -q {RECEIVER_IP}", timeout=30, check=False)
    for line in res.stdout.splitlines():
        if "min/avg/max" in line:
            return float(line.split("=")[1].split("/")[1])
    return None


def kill_clients() -> None:
    for c in (SENDER, RECEIVER):
        dexec(c, "pkill -INT croc; sleep 0.5; pkill -KILL croc; true", check=False, timeout=30)


def selected_transport(code: str, log_path: str) -> str:
    res = dexec(SENDER, f"grep -o 'transport selected: [a-z]*' {log_path} | head -1", check=False)
    word = res.stdout.strip().split(": ")[-1]
    return word or "relay"


def sha256(container: str, path: str) -> str:
    return dexec(container, f"sha256sum {path}", timeout=120).stdout.split()[0]


def row(kind: str, transport: str, rtt: float, loss: float, rate: str, rep: int, size: int, code: str) -> dict:
    return {"kind": kind, "transport": transport, "selected": "", "rtt_ms": rtt, "loss_pct": loss, "rate": rate,
            "rep": rep, "size_bytes": size, "ok": False, "error": "", "code": code}


def file_run(r: dict, src: str, src_hash: str, timeout: float) -> dict:
    code, out = r["code"], f"/out/{r['code']}"
    env = {"CROC_SECRET": code}
    recv = dexec_bg(RECEIVER, f"mkdir -p {out} && benchtool time -o /tmp/{code}.recv.json -- "
                              f"croc --yes --overwrite --relay {RELAY} --out {out} > /tmp/{code}.recv.log 2>&1", env)
    time.sleep(1.0)
    try:
        dexec(SENDER, f"benchtool time -o /tmp/{code}.send.json -- croc --debug --relay {RELAY} send --no-local "
                      f"--transport {r['transport']} {src} > /tmp/{code}.send.log 2>&1", env, timeout=timeout, check=False)
        recv.wait(timeout=60)
    except subprocess.TimeoutExpired:
        kill_clients()
        recv.kill()
        r["error"] = "timeout"
        return r
    send, rcv = read_json(SENDER, f"/tmp/{code}.send.json"), read_json(RECEIVER, f"/tmp/{code}.recv.json")
    r["selected"] = selected_transport(code, f"/tmp/{code}.send.log")
    if send["exit"] or rcv["exit"]:
        r["error"] = f"exit send={send['exit']} recv={rcv['exit']}"
        return r
    got = sha256(RECEIVER, f"{out}/{Path(src).name}")
    duration = (rcv["end_ns"] - send["start_ns"]) / 1e9
    r.update(duration_s=round(duration, 3), throughput_mbps=round(r["size_bytes"] * 8 / duration / 1e6, 2),
             ok=got == src_hash, error="" if got == src_hash else "hash mismatch")
    return r


def stream_run(r: dict, duration: float, interval_ms: int, timeout: float) -> dict:
    code = r["code"]
    env = {"CROC_SECRET": code}
    recv = dexec_bg(RECEIVER, f"croc --relay {RELAY} stream --receive 2>/tmp/{code}.srecv.log | "
                              f"benchtool recv-stats -interval {interval_ms}ms -o /tmp/{code}.stream.json", env)
    time.sleep(1.0)
    inner = (f"benchtool gen -interval {interval_ms}ms -duration {duration}s | "
             f"croc --debug --relay {RELAY} stream --transport {r['transport']} 2>/tmp/{code}.ssend.log")
    try:
        dexec(SENDER, f"benchtool time -o /tmp/{code}.ssend.json -- sh -c {shlex.quote(inner)}", env, timeout=timeout, check=False)
        recv.wait(timeout=60)
    except subprocess.TimeoutExpired:
        kill_clients()
        recv.kill()
        r["error"] = "timeout"
        return r
    send = read_json(SENDER, f"/tmp/{code}.ssend.json")
    r["selected"] = selected_transport(code, f"/tmp/{code}.ssend.log")
    try:
        stats = read_json(RECEIVER, f"/tmp/{code}.stream.json")
    except (RuntimeError, json.JSONDecodeError):
        r["error"] = f"no receiver stats (send exit {send['exit']})"
        return r
    expected = int(duration * 1000 / interval_ms) + 1
    r.update(size_bytes=stats["bytes"], duration_s=round((send["end_ns"] - send["start_ns"]) / 1e9, 3),
             ttff_ms=round((stats["first_byte_ns"] - send["start_ns"]) / 1e6, 1) if stats["first_byte_ns"] else "",
             latency_p50_ms=round(stats["latency_p50_ms"], 1), latency_p95_ms=round(stats["latency_p95_ms"], 1),
             stalls=stats["stalls"])
    r["ok"] = send["exit"] == 0 and stats["lines"] == expected
    if not r["ok"]:
        r["error"] = f"send exit {send['exit']}, lines {stats['lines']}/{expected}"
    return r


def play_run(r: dict, src: str, src_hash: str, timeout: float) -> dict:
    code, out = r["code"], f"/out/{r['code']}"
    env = {"CROC_SECRET": code}
    # Detached: --play keeps serving after the download until it is interrupted.
    run(exec_args(RECEIVER, f"mkdir -p {out} && exec croc --yes --overwrite --relay {RELAY} --out {out} receive --play "
                            f"> /tmp/{code}.play.out 2> /tmp/{code}.play.log", env, detach=True))
    time.sleep(1.0)
    send = dexec_bg(SENDER, f"benchtool time -o /tmp/{code}.psend.json -- croc --debug --relay {RELAY} send --no-local "
                            f"--transport {r['transport']} {src} > /tmp/{code}.psend.log 2>&1", env)
    try:
        probe = dexec(RECEIVER, f"benchtool http-probe -log /tmp/{code}.play.log -size {r['size_bytes']} "
                                f"-timeout {int(timeout)}s -o /tmp/{code}.probe.json", timeout=timeout + 10, check=False)
        send.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        send.kill()
        kill_clients()
        r["error"] = "timeout"
        return r
    sres = read_json(SENDER, f"/tmp/{code}.psend.json")
    r["selected"] = selected_transport(code, f"/tmp/{code}.psend.log")
    # The receiver verifies the hash after the last chunk, then keeps serving.
    deadline = time.time() + 30
    while time.time() < deadline:
        if "Download verified" in dexec(RECEIVER, f"cat /tmp/{code}.play.log", check=False).stdout:
            break
        time.sleep(0.5)
    dexec(RECEIVER, "pkill -INT croc; true", check=False)
    if probe.returncode != 0:
        r["error"] = f"probe failed: {probe.stderr.strip()[:200]}"
        return r
    p = read_json(RECEIVER, f"/tmp/{code}.probe.json")
    got = sha256(RECEIVER, f"{out}/{Path(src).name}")
    r.update(duration_s=round((sres["end_ns"] - sres["start_ns"]) / 1e9, 3),
             ttff_ms=round((p["first_chunk_ns"] - sres["start_ns"]) / 1e6, 1),
             seek_ms=round((p["seek_done_ns"] - p["seek_start_ns"]) / 1e6, 1))
    r["ok"] = sres["exit"] == 0 and got == src_hash
    if not r["ok"]:
        r["error"] = f"send exit {sres['exit']}, hash {'ok' if got == src_hash else 'mismatch'}"
    return r


def summarize(rows: list[dict], path: Path) -> None:
    metrics = ["duration_s", "throughput_mbps", "ttff_ms", "latency_p50_ms", "latency_p95_ms", "stalls", "seek_ms"]
    groups: dict[tuple, list[dict]] = {}
    for r in rows:
        groups.setdefault((r["kind"], r["transport"], r["rtt_ms"], r["loss_pct"]), []).append(r)
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["kind", "transport", "rtt_ms", "loss_pct", "runs", "ok_runs", "selected"] + [f"median_{m}" for m in metrics])
        for (kind, transport, rtt, loss), rs in sorted(groups.items()):
            ok = [r for r in rs if r["ok"]]
            meds = []
            for m in metrics:
                vals = [float(r[m]) for r in ok if r.get(m) not in (None, "")]
                meds.append(round(statistics.median(vals), 2) if vals else "")
            selected = "/".join(sorted({r["selected"] for r in ok if r["selected"]}))
            w.writerow([kind, transport, rtt, loss, len(rs), len(ok), selected] + meds)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--rtt", default="20,100", help="RTTs in ms (comma separated)")
    ap.add_argument("--loss", default="0,1,3,5", help="loss percentages, applied in each direction")
    ap.add_argument("--rate", default="100mbit", help="bottleneck bandwidth per direction")
    ap.add_argument("--transports", default="relay,quic")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--size", default="20M", help="file size for throughput runs")
    ap.add_argument("--stream-duration", type=float, default=10.0, help="seconds of live input per stream run")
    ap.add_argument("--stream-interval", type=int, default=40, help="ms between stream writes (40 ms = 25 fps)")
    ap.add_argument("--play-size", default="20M", help="file size for --play runs")
    ap.add_argument("--play-reps", type=int, default=1)
    ap.add_argument("--kinds", default="file,stream,play")
    ap.add_argument("--timeout", type=float, default=400, help="seconds before a run is abandoned")
    ap.add_argument("--quick", action="store_true", help="smoke test: rtt 20, loss 0 and 3, one rep, small files")
    ap.add_argument("--no-build", action="store_true", help="reuse the existing croc-bench image")
    ap.add_argument("--keep", action="store_true", help="leave containers running afterwards")
    ap.add_argument("--out", help="output directory (default scripts/bench/results/<timestamp>)")
    a = ap.parse_args()
    if a.quick:
        a.rtt, a.loss, a.reps, a.play_reps, a.size, a.play_size, a.stream_duration = "20", "0,3", 1, 1, "10M", "30M", 5.0

    rtts = [float(x) for x in a.rtt.split(",")]
    losses = [float(x) for x in a.loss.split(",")]
    transports = a.transports.split(",")
    kinds = a.kinds.split(",")
    size, play_size = parse_size(a.size), parse_size(a.play_size)
    outdir = Path(a.out) if a.out else BENCH / "results" / dt.datetime.now().strftime("%Y%m%d-%H%M%S")
    outdir.mkdir(parents=True, exist_ok=True)

    if not a.no_build:
        build()
    setup()
    env = {
        "started": dt.datetime.now().isoformat(timespec="seconds"),
        "args": vars(a),
        "croc_commit": run(["git", "-C", str(ROOT), "rev-parse", "--short", "HEAD"], check=False).stdout.strip(),
        "host": {"os": platform.platform(), "cpu_count": os.cpu_count(), "python": platform.python_version()},
        "docker": json.loads(run(["docker", "info", "--format",
                                  '{"server":"{{.ServerVersion}}","kernel":"{{.KernelVersion}}",'
                                  '"os":"{{.OperatingSystem}}","cpus":{{.NCPU}},"mem":{{.MemTotal}}}']).stdout),
        "topology": {"sender": SENDER_IP, "relay": RELAY_IP, "receiver": RECEIVER_IP, "router": [ROUTER_A, ROUTER_B]},
        "measured_rtt_ms": {},
    }

    log("creating test files")
    dexec(SENDER, f"head -c {size} /dev/urandom > /data/file.bin && head -c {play_size} /dev/urandom > /data/play.bin", timeout=600)
    file_hash, play_hash = sha256(SENDER, "/data/file.bin"), sha256(SENDER, "/data/play.bin")

    rows: list[dict] = []
    raw = (outdir / "raw.csv").open("w", newline="")
    writer = csv.DictWriter(raw, fieldnames=FIELDS)
    writer.writeheader()
    total = len(rtts) * len(losses) * len(transports) * (
        ("file" in kinds) * a.reps + ("stream" in kinds) * a.reps + ("play" in kinds) * a.play_reps)
    done = 0
    try:
        for rtt in rtts:
            for loss in losses:
                measured = set_link(rtt, loss, a.rate)
                env["measured_rtt_ms"][f"{rtt}/{loss}"] = measured
                log(f"link rtt={rtt}ms loss={loss}% rate={a.rate} (ping avg {measured} ms)")
                plan = []
                for rep in range(1, a.reps + 1):
                    for t in transports:
                        if "file" in kinds:
                            plan.append(("file", t, rep))
                        if "stream" in kinds:
                            plan.append(("stream", t, rep))
                for rep in range(1, a.play_reps + 1):
                    for t in transports:
                        if "play" in kinds:
                            plan.append(("play", t, rep))
                for kind, t, rep in plan:
                    code = f"bench-{uuid.uuid4().hex[:12]}"
                    r = row(kind, t, rtt, loss, a.rate, rep, play_size if kind == "play" else size, code)
                    try:
                        if kind == "file":
                            file_run(r, "/data/file.bin", file_hash, a.timeout)
                        elif kind == "stream":
                            stream_run(r, a.stream_duration, a.stream_interval, a.timeout)
                        else:
                            play_run(r, "/data/play.bin", play_hash, a.timeout)
                    except Exception as e:  # keep the matrix going; the row records the failure
                        r["error"] = f"{type(e).__name__}: {e}"[:300]
                        kill_clients()
                    done += 1
                    rows.append(r)
                    writer.writerow(r)
                    raw.flush()
                    extra = {"file": f"{r.get('throughput_mbps', '')} Mbit/s",
                             "stream": f"ttff {r.get('ttff_ms', '')} ms, p50 {r.get('latency_p50_ms', '')} ms, stalls {r.get('stalls', '')}",
                             "play": f"ttff {r.get('ttff_ms', '')} ms, seek {r.get('seek_ms', '')} ms"}[kind]
                    log(f"[{done}/{total}] {kind:6} {t:5} -> {r['selected'] or '?':5} rep {rep}: "
                        f"{'ok' if r['ok'] else 'FAIL ' + r['error']} {extra}")
                    time.sleep(0.5)
    finally:
        raw.close()
        env["finished"] = dt.datetime.now().isoformat(timespec="seconds")
        (outdir / "env.json").write_text(json.dumps(env, indent=2))
        summarize(rows, outdir / "summary.csv")
        if not a.keep:
            teardown()
    failed = sum(not r["ok"] for r in rows)
    log(f"done: {len(rows)} runs, {failed} failed -> {outdir}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

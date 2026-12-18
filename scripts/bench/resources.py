#!/usr/bin/env python3
"""Fairness and resource experiment: 4 TCP connections vs 1 TCP connection vs QUIC.

Reuses the topology and helpers of bench.py. Three transports for `croc send`:

    relay   TCP relay, default multiplexing (4 parallel data connections)
    relay1  TCP relay with --no-multi (1 data connection)
    quic    direct QUIC (1 connection, 4 streams, one congestion controller)

For every run it records, besides throughput:

    * sender / receiver croc process: user+sys CPU seconds and peak RSS (busybox time -v)
    * relay container: CPU seconds (cgroup cpuacct.usage delta) and eth0 rx/tx bytes
    * sender / receiver container: eth0 rx/tx bytes
    * docker stats (streamed in the background): peak CPU % and peak memory per container

Usage (from the repository root, after bench.py has built the croc-bench image once):

    python scripts/bench/resources.py --out scripts/bench/results/resources
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import re
import statistics
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import bench  # noqa: E402

CONTAINERS = {"sender": bench.SENDER, "receiver": bench.RECEIVER, "relay": bench.RELAYC}
TRANSPORT_FLAGS = {"relay": "--transport relay", "relay1": "--transport relay --no-multi", "quic": "--transport quic"}
FIELDS = ["transport", "rtt_ms", "loss_pct", "rep", "ok", "error", "data_conns", "duration_s", "throughput_mbps",
          "send_cpu_s", "send_maxrss_mb", "recv_cpu_s", "recv_maxrss_mb", "relay_cpu_s",
          "relay_rx_mb", "relay_tx_mb", "send_tx_mb", "recv_rx_mb",
          "ds_send_cpu_peak", "ds_recv_cpu_peak", "ds_relay_cpu_peak",
          "ds_send_mem_peak_mb", "ds_recv_mem_peak_mb", "ds_relay_mem_peak_mb"]

ANSI = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
UNITS = {"B": 1, "KiB": 2**10, "MiB": 2**20, "GiB": 2**30, "kB": 1e3, "MB": 1e6, "GB": 1e9}


def to_mb(s: str) -> float:
    m = re.match(r"([\d.]+)\s*([A-Za-z]+)", s.strip())
    return float(m.group(1)) * UNITS.get(m.group(2), 1) / 2**20 if m else 0.0


class DockerStats:
    """Streams `docker stats` and keeps (time, container, cpu %, mem MiB) samples."""

    def __init__(self) -> None:
        self.samples: list[tuple[float, str, float, float]] = []
        self.lock = threading.Lock()
        self.proc = subprocess.Popen(
            ["docker", "stats", "--format", "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}", *CONTAINERS.values()],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, bufsize=1)
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self) -> None:
        for line in self.proc.stdout:
            parts = ANSI.sub("", line).strip().split("|")
            if len(parts) != 3 or not parts[1].endswith("%"):
                continue
            try:
                cpu = float(parts[1].rstrip("%"))
            except ValueError:
                continue
            with self.lock:
                self.samples.append((time.time(), parts[0], cpu, to_mb(parts[2].split("/")[0])))

    def peaks(self, t0: float, t1: float) -> dict:
        out = {}
        with self.lock:
            window = [s for s in self.samples if t0 <= s[0] <= t1 + 1.0]
        for role, name in CONTAINERS.items():
            rows = [s for s in window if s[1] == name]
            out[role] = (max((s[2] for s in rows), default=""), max((s[3] for s in rows), default=""))
        return out

    def stop(self) -> None:
        self.proc.terminate()


def counters(container: str) -> tuple[int, int, int]:
    """cpuacct usage (ns), eth0 rx bytes, eth0 tx bytes."""
    out = bench.dexec(container, "cat /sys/fs/cgroup/cpuacct/cpuacct.usage; grep eth0: /proc/net/dev").stdout.split("\n")
    cpu = int(out[0])
    fields = out[1].split(":", 1)[1].split()
    return cpu, int(fields[0]), int(fields[8])


def rusage(container: str, path: str) -> tuple[float, float]:
    """user+sys seconds and peak RSS (MiB) from busybox `time -v` output."""
    text = bench.dexec(container, f"cat {path}", check=False).stdout
    def grab(label: str) -> float:
        m = re.search(re.escape(label) + r"\s*:\s*([\d.]+)", text)
        return float(m.group(1)) if m else float("nan")
    return round(grab("User time (seconds)") + grab("System time (seconds)"), 2), round(grab("Maximum resident set size (kbytes)") / 1024, 1)


def file_run(r: dict, src: str, src_hash: str, size: int, timeout: float, ds: DockerStats) -> dict:
    code, out = f"res-{uuid.uuid4().hex[:12]}", f"/out/res"
    env = {"CROC_SECRET": code}
    before = {role: counters(c) for role, c in CONTAINERS.items()}
    t0 = time.time()
    recv = bench.dexec_bg(bench.RECEIVER, f"mkdir -p {out} && benchtool time -o /tmp/{code}.recv.json -- "
                                          f"busybox time -v -o /tmp/{code}.recv.rus "
                                          f"croc --yes --overwrite --relay {bench.RELAY} --out {out} > /tmp/{code}.recv.log 2>&1", env)
    time.sleep(1.0)
    try:
        bench.dexec(bench.SENDER, f"benchtool time -o /tmp/{code}.send.json -- busybox time -v -o /tmp/{code}.send.rus "
                                  f"croc --debug --relay {bench.RELAY} send --no-local {TRANSPORT_FLAGS[r['transport']]} "
                                  f"{src} > /tmp/{code}.send.log 2>&1", env, timeout=timeout, check=False)
        recv.wait(timeout=60)
    except subprocess.TimeoutExpired:
        bench.kill_clients()
        recv.kill()
        r["error"] = "timeout"
        return r
    t1 = time.time()
    after = {role: counters(c) for role, c in CONTAINERS.items()}
    send, rcv = bench.read_json(bench.SENDER, f"/tmp/{code}.send.json"), bench.read_json(bench.RECEIVER, f"/tmp/{code}.recv.json")
    if send["exit"] or rcv["exit"]:
        r["error"] = f"exit send={send['exit']} recv={rcv['exit']}"
        return r
    got = bench.sha256(bench.RECEIVER, f"{out}/{Path(src).name}")
    duration = (rcv["end_ns"] - send["start_ns"]) / 1e9
    conns = bench.dexec(bench.SENDER, f"grep -c 'connecting to .*:90' /tmp/{code}.send.log", check=False).stdout.strip()
    scpu, srss = rusage(bench.SENDER, f"/tmp/{code}.send.rus")
    rcpu, rrss = rusage(bench.RECEIVER, f"/tmp/{code}.recv.rus")
    d = {role: [a - b for a, b in zip(after[role], before[role])] for role in CONTAINERS}
    p = ds.peaks(t0, t1)
    mb = lambda n: round(n / 2**20, 2)
    r.update(ok=got == src_hash, error="" if got == src_hash else "hash mismatch", data_conns=conns,
             duration_s=round(duration, 3), throughput_mbps=round(size * 8 / duration / 1e6, 2),
             send_cpu_s=scpu, send_maxrss_mb=srss, recv_cpu_s=rcpu, recv_maxrss_mb=rrss,
             relay_cpu_s=round(d["relay"][0] / 1e9, 3), relay_rx_mb=mb(d["relay"][1]), relay_tx_mb=mb(d["relay"][2]),
             send_tx_mb=mb(d["sender"][2]), recv_rx_mb=mb(d["receiver"][1]),
             ds_send_cpu_peak=p["sender"][0], ds_recv_cpu_peak=p["receiver"][0], ds_relay_cpu_peak=p["relay"][0],
             ds_send_mem_peak_mb=p["sender"][1], ds_recv_mem_peak_mb=p["receiver"][1], ds_relay_mem_peak_mb=p["relay"][1])
    bench.dexec(bench.RECEIVER, f"rm -rf {out}", check=False)
    return r


def summarize(rows: list[dict], path: Path) -> None:
    metrics = FIELDS[7:]
    groups: dict[tuple, list[dict]] = {}
    for r in rows:
        groups.setdefault((r["rtt_ms"], r["loss_pct"], r["transport"]), []).append(r)
    order = {t: i for i, t in enumerate(TRANSPORT_FLAGS)}
    with path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["rtt_ms", "loss_pct", "transport", "runs", "ok_runs", "data_conns"] + [f"median_{m}" for m in metrics])
        for (rtt, loss, t), rs in sorted(groups.items(), key=lambda kv: (kv[0][0], kv[0][1], order[kv[0][2]])):
            ok = [r for r in rs if r["ok"]]
            meds = []
            for m in metrics:
                vals = [float(r[m]) for r in ok if r.get(m) not in (None, "")]
                meds.append(round(statistics.median(vals), 2) if vals else "")
            conns = "/".join(sorted({str(r["data_conns"]) for r in ok}))
            w.writerow([rtt, loss, t, len(rs), len(ok), conns] + meds)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--points", default="20/0,20/1,20/3,100/0,100/1", help="RTT_ms/loss_pct pairs")
    ap.add_argument("--transports", default="relay,relay1,quic")
    ap.add_argument("--rate", default="100mbit")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--size", default="20M")
    ap.add_argument("--timeout", type=float, default=400)
    ap.add_argument("--build", action="store_true", help="rebuild binaries and image first")
    ap.add_argument("--keep", action="store_true")
    ap.add_argument("--out", default=str(bench.BENCH / "results" / "resources"))
    a = ap.parse_args()

    points = [tuple(float(x) for x in p.split("/")) for p in a.points.split(",")]
    transports = a.transports.split(",")
    size = bench.parse_size(a.size)
    outdir = Path(a.out)
    outdir.mkdir(parents=True, exist_ok=True)
    if a.build:
        bench.build()
    bench.setup()
    env = {"started": dt.datetime.now().isoformat(timespec="seconds"), "args": vars(a),
           "croc_commit": bench.run(["git", "-C", str(bench.ROOT), "rev-parse", "--short", "HEAD"], check=False).stdout.strip(),
           "image": bench.run(["docker", "images", bench.IMAGE, "--format", "{{.ID}} {{.CreatedAt}}"]).stdout.strip(),
           "docker": json.loads(bench.run(["docker", "info", "--format",
                                           '{"server":"{{.ServerVersion}}","kernel":"{{.KernelVersion}}","cpus":{{.NCPU}},"mem":{{.MemTotal}}}']).stdout),
           "measured_rtt_ms": {}}
    bench.log("creating test file")
    bench.dexec(bench.SENDER, f"head -c {size} /dev/urandom > /data/file.bin", timeout=600)
    src_hash = bench.sha256(bench.SENDER, "/data/file.bin")
    ds = DockerStats()
    rows: list[dict] = []
    raw = (outdir / "raw.csv").open("w", newline="")
    writer = csv.DictWriter(raw, fieldnames=FIELDS)
    writer.writeheader()
    total, done = len(points) * len(transports) * a.reps, 0
    try:
        for rtt, loss in points:
            measured = bench.set_link(rtt, loss, a.rate)
            env["measured_rtt_ms"][f"{rtt}/{loss}"] = measured
            bench.log(f"link rtt={rtt}ms loss={loss}% (ping avg {measured} ms)")
            for rep in range(1, a.reps + 1):
                for t in transports:
                    r = {"transport": t, "rtt_ms": rtt, "loss_pct": loss, "rep": rep, "ok": False, "error": ""}
                    try:
                        file_run(r, "/data/file.bin", src_hash, size, a.timeout, ds)
                    except Exception as e:
                        r["error"] = f"{type(e).__name__}: {e}"[:300]
                        bench.kill_clients()
                    done += 1
                    rows.append(r)
                    writer.writerow(r)
                    raw.flush()
                    bench.log(f"[{done}/{total}] {t:6} rep {rep}: {'ok' if r['ok'] else 'FAIL ' + r['error']} "
                              f"conns={r.get('data_conns', '')} {r.get('throughput_mbps', '')} Mbit/s "
                              f"cpu send={r.get('send_cpu_s', '')}s recv={r.get('recv_cpu_s', '')}s relay={r.get('relay_cpu_s', '')}s "
                              f"relay rx={r.get('relay_rx_mb', '')}MiB")
                    time.sleep(0.5)
    finally:
        ds.stop()
        raw.close()
        env["finished"] = dt.datetime.now().isoformat(timespec="seconds")
        (outdir / "env.json").write_text(json.dumps(env, indent=2))
        summarize(rows, outdir / "summary.csv")
        if not a.keep:
            bench.teardown()
    failed = sum(not r["ok"] for r in rows)
    bench.log(f"done: {len(rows)} runs, {failed} failed -> {outdir}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())

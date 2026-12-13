#!/usr/bin/env python3
"""Turn a bench.py result directory into Markdown tables and SVG charts.

    python scripts/bench/report.py scripts/bench/results/<run>

Writes <run>/report.md and <run>/charts/*.svg. Standard library only.
"""

from __future__ import annotations

import csv
import json
import sys
from html import escape
from pathlib import Path

COLORS = {"relay": "#E8871E", "quic": "#1F5F7A"}
LABELS = {"relay": "TCP relay", "quic": "QUIC"}

CHARTS = [
    # (kind, metric column, title, y label, file name)
    ("file", "median_throughput_mbps", "File transfer throughput", "Mbit/s (higher is better)", "file_throughput"),
    ("file", "median_duration_s", "File transfer time", "seconds (lower is better)", "file_duration"),
    ("stream", "median_ttff_ms", "croc stream: time to first byte", "ms (lower is better)", "stream_ttff"),
    ("stream", "median_latency_p95_ms", "croc stream: p95 end-to-end latency", "ms (lower is better)", "stream_latency_p95"),
    ("play", "median_ttff_ms", "receive --play: time to first 1 MiB", "ms (lower is better)", "play_ttff"),
    ("play", "median_seek_ms", "receive --play: seek to 50% (1 MiB)", "ms (lower is better)", "play_seek"),
]


def num(v: str) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def nice_max(v: float) -> float:
    if v <= 0:
        return 1
    mag = 10 ** (len(str(int(v))) - 1)
    for step in (1, 2, 2.5, 5, 10):
        if step * mag >= v:
            return step * mag
    return 10 * mag


def line_chart(title: str, ylabel: str, xs: list[float], series: list[tuple[str, str, bool, list]]) -> str:
    """series: (label, color, dashed, ys aligned with xs; None = missing)."""
    w, h, left, right, top, bottom = 640, 380, 70, 170, 50, 55
    pw, ph = w - left - right, h - top - bottom
    ymax = nice_max(max((y for *_, ys in series for y in ys if y is not None), default=1) * 1.05)
    xmin, xmax = min(xs), max(xs)
    sx = lambda x: left + (x - xmin) / ((xmax - xmin) or 1) * pw
    sy = lambda y: top + ph - y / ymax * ph
    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" font-family="Segoe UI, Helvetica, Arial, sans-serif" font-size="13">',
           f'<rect width="{w}" height="{h}" fill="white"/>',
           f'<text x="{left}" y="28" font-size="16" font-weight="600" fill="#222">{escape(title)}</text>']
    for i in range(6):
        y = ymax * i / 5
        out.append(f'<line x1="{left}" x2="{left + pw}" y1="{sy(y):.1f}" y2="{sy(y):.1f}" stroke="#e5e5e5"/>')
        out.append(f'<text x="{left - 8}" y="{sy(y) + 4:.1f}" text-anchor="end" fill="#555">{y:g}</text>')
    for x in xs:
        out.append(f'<text x="{sx(x):.1f}" y="{top + ph + 20}" text-anchor="middle" fill="#555">{x:g}%</text>')
    out.append(f'<line x1="{left}" x2="{left + pw}" y1="{top + ph}" y2="{top + ph}" stroke="#999"/>')
    out.append(f'<text x="{left + pw / 2}" y="{h - 10}" text-anchor="middle" fill="#333">packet loss per direction</text>')
    out.append(f'<text transform="translate(18 {top + ph / 2}) rotate(-90)" text-anchor="middle" fill="#333">{escape(ylabel)}</text>')
    for idx, (label, color, dashed, ys) in enumerate(series):
        pts = [(sx(x), sy(y)) for x, y in zip(xs, ys) if y is not None]
        dash = ' stroke-dasharray="6 4"' if dashed else ""
        if len(pts) > 1:
            out.append(f'<polyline fill="none" stroke="{color}" stroke-width="2.5"{dash} points="{" ".join(f"{a:.1f},{b:.1f}" for a, b in pts)}"/>')
        for a, b in pts:
            out.append(f'<circle cx="{a:.1f}" cy="{b:.1f}" r="3.5" fill="{color}"/>')
        ly = top + 10 + idx * 22
        out.append(f'<line x1="{left + pw + 15}" x2="{left + pw + 45}" y1="{ly}" y2="{ly}" stroke="{color}" stroke-width="2.5"{dash}/>')
        out.append(f'<text x="{left + pw + 52}" y="{ly + 4}" fill="#333">{escape(label)}</text>')
    out.append("</svg>")
    return "\n".join(out)


def main() -> int:
    if len(sys.argv) != 2:
        print(__doc__)
        return 2
    run = Path(sys.argv[1])
    rows = list(csv.DictReader((run / "summary.csv").open()))
    env = json.loads((run / "env.json").read_text()) if (run / "env.json").exists() else {}
    charts = run / "charts"
    charts.mkdir(exist_ok=True)
    losses = sorted({float(r["loss_pct"]) for r in rows})
    rtts = sorted({float(r["rtt_ms"]) for r in rows})
    transports = [t for t in ("relay", "quic") if any(r["transport"] == t for r in rows)]

    def value(kind, transport, rtt, loss, col):
        for r in rows:
            if (r["kind"], r["transport"], float(r["rtt_ms"]), float(r["loss_pct"])) == (kind, transport, rtt, loss):
                return num(r[col])
        return None

    made = []
    for kind, col, title, ylabel, name in CHARTS:
        if not any(r["kind"] == kind for r in rows):
            continue
        series = [(f"{LABELS[t]}, RTT {rtt:g} ms", COLORS[t], i > 0, [value(kind, t, rtt, l, col) for l in losses])
                  for i, rtt in enumerate(rtts) for t in transports]
        (charts / f"{name}.svg").write_text(line_chart(title, ylabel, losses, series), encoding="utf-8")
        made.append((title, name))

    md = ["# QUIC vs TCP relay: benchmark results", ""]
    a = env.get("args", {})
    if env:
        d = env.get("docker", {})
        md += [f"- Run: {env.get('started', '?')} → {env.get('finished', '?')}, croc commit `{env.get('croc_commit', '?')}`",
               f"- Host: {env['host']['os']}, {env['host']['cpu_count']} CPUs; Docker {d.get('server')} on {d.get('os')} "
               f"(kernel {d.get('kernel')}, {d.get('cpus')} CPUs, {int(d.get('mem', 0)) / 2**30:.1f} GiB)",
               f"- Link: bottleneck {a.get('rate')} per direction, RTT {a.get('rtt')} ms, loss {a.get('loss')} % in each direction (netimpair)",
               f"- File runs: {a.get('size')} random data, {a.get('reps')} repetitions per point, median reported",
               f"- Stream runs: {a.get('stream_duration')} s of {a.get('stream_interval')} ms writes; "
               f"--play runs: {a.get('play_size')} file, {a.get('play_reps')} repetition(s)",
               ""]
    sections = [
        ("file", "File transfer (`croc send --transport X`)",
         [("Throughput Mbit/s", "median_throughput_mbps"), ("Time s", "median_duration_s")]),
        ("stream", "Live stream (`croc stream`)",
         [("TTFB ms", "median_ttff_ms"), ("p50 latency ms", "median_latency_p50_ms"),
          ("p95 latency ms", "median_latency_p95_ms"), ("stalls", "median_stalls")]),
        ("play", "Receive and play (`croc receive --play`)",
         [("first 1 MiB ms", "median_ttff_ms"), ("seek ms", "median_seek_ms"), ("full transfer s", "median_duration_s")]),
    ]
    for kind, heading, cols in sections:
        if not any(r["kind"] == kind for r in rows):
            continue
        md += [f"## {heading}", "", "| RTT ms | loss % | " + " | ".join(f"{LABELS[t]} {c}" for c, _ in cols for t in transports) + " | runs ok |",
               "|" + "---|" * (2 + len(cols) * len(transports) + 1)]
        for rtt in rtts:
            for loss in losses:
                cells = []
                for _, col in cols:
                    for t in transports:
                        v = value(kind, t, rtt, loss, col)
                        cells.append("" if v is None else f"{v:g}")
                ok = []
                for t in transports:
                    for r in rows:
                        if (r["kind"], r["transport"], float(r["rtt_ms"]), float(r["loss_pct"])) == (kind, t, rtt, loss):
                            ok.append(f"{r['ok_runs']}/{r['runs']}")
                md.append(f"| {rtt:g} | {loss:g} | " + " | ".join(cells) + f" | {' '.join(ok)} |")
        md.append("")
    md += ["## Charts", ""] + [f"![{t}](charts/{n}.svg)" for t, n in made] + [""]
    (run / "report.md").write_text("\n".join(md), encoding="utf-8")
    print(f"wrote {run / 'report.md'} and {len(made)} charts")
    return 0


if __name__ == "__main__":
    sys.exit(main())

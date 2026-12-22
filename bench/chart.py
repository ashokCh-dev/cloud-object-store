#!/usr/bin/env python3
"""Draw docs/tiering.svg from the output of tiering_sim.py --json.

    python bench/tiering_sim.py --json bench/results/tiering.json && python bench/chart.py
"""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
rows = json.loads((ROOT / "bench/results/tiering.json").read_text())["results"]["How long to wait before coding (from 3 copies)"]
DEFAULT = "7 days"
PANELS = [("Disk used per byte stored", "disk_per_byte", 3.2, "{:.2f}", [(3.0, "always 3 copies")]),
          ("Reads served from coded data", "reads_coded", 0.16, "{:.1%}", []),
          ("Data moved per byte uploaded", "moved_per_uploaded_byte", 16, "{:.1f}", [])]
W, H, TOP, BASE, PW, GAP = 960, 300, 84, 244, 292, 30

out = [f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" role="img" aria-label="Effect of the waiting time before an unread object is erasure coded: disk use, reads from coded data, and data moved">
<style>
 text {{ font: 12px system-ui, sans-serif; fill: #52514e }} .title {{ font-size: 13px; font-weight: 600; fill: #0b0b0b }} .head {{ font-size: 15px; font-weight: 600; fill: #0b0b0b }}
 .value {{ fill: #0b0b0b }} .bg {{ fill: #fcfcfb }} .bar {{ fill: #9ec5f4 }} .chosen {{ fill: #257de0 }} .axis {{ stroke: #c3c2b7 }} .ref {{ stroke: #898781; stroke-dasharray: 3 3 }}
 @media (prefers-color-scheme: dark) {{ text {{ fill: #c3c2b7 }} .title, .head, .value {{ fill: #fff }} .bg {{ fill: #1a1a19 }} .bar {{ fill: #1c5cab }} .chosen {{ fill: #6da7ec }} .axis {{ stroke: #52514e }} }}
</style>
<rect class="bg" width="{W}" height="{H}"/>
<text class="head" x="16" y="26">How long should an object go unread before it is erasure coded?</text>
<text x="16" y="46">Simulated, 90 days, starting from 3 copies. The default, 7 days, is the darker bar.</text>''']
for p, (title, key, top, fmt, refs) in enumerate(PANELS):
    x0 = 16 + p * (PW + GAP)
    out.append(f'<text class="title" x="{x0}" y="{TOP - 8}">{title}</text>')
    y = lambda v: BASE - (BASE - TOP - 14) * v / top
    slot = PW / len(rows)
    for i, r in enumerate(rows):
        x, bw, t = x0 + i * slot + 6, slot - 12, y(r[key])
        rad = min(4, (BASE - t) / 2)
        out.append(f'<path class="{"chosen" if r["policy"] == DEFAULT else "bar"}" d="M{x:.1f},{BASE} V{t + rad:.1f} q0,{-rad:.1f} {rad:.1f},{-rad:.1f} H{x + bw - rad:.1f} q{rad:.1f},0 {rad:.1f},{rad:.1f} V{BASE} Z"/>')
        out.append(f'<text class="value" x="{x + bw / 2:.1f}" y="{t - 5:.1f}" text-anchor="middle">{fmt.format(r[key])}</text>')
        out.append(f'<text x="{x + bw / 2:.1f}" y="{BASE + 17}" text-anchor="middle">{r["policy"].split()[0]}</text>')
    for v, name in refs:
        out.append(f'<line class="ref" x1="{x0}" x2="{x0 + PW}" y1="{y(v):.1f}" y2="{y(v):.1f}"/>')
        out.append(f'<text x="{x0 + 2}" y="{y(v) - 4:.1f}">{name}</text>')
    out.append(f'<line class="axis" x1="{x0}" x2="{x0 + PW}" y1="{BASE}" y2="{BASE}"/>')
    out.append(f'<text x="{x0 + PW / 2}" y="{BASE + 36}" text-anchor="middle">days without a read</text>')
(ROOT / "docs/tiering.svg").write_text("\n".join(o for o in out) + "\n</svg>\n")

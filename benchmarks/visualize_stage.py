#!/usr/bin/env python3
"""Render the complete stage-granularity sweep from benchmarks/stage.py."""
import argparse
import json
from pathlib import Path


def render(source, output):
    data = json.loads(source.read_text())
    chunks = (1,4,16,32)
    times = data["results"]
    series = [
        ("whole_lease","Whole-process lease","#9aaabc",""),
        ("parallel","Unregulated parallel","#8eb8f6","7 5"),
        ("stage_lease","Direct stage lease","#54d7b9",""),
        ("broker_stage","Cooperative broker","#e9ad70",""),
    ]
    def x(i):return 95+i*173
    def y(v):return 315-(v-100)*1.20
    parts = ['''<svg xmlns="http://www.w3.org/2000/svg" width="1000" height="420" viewBox="0 0 1000 420" role="img" aria-labelledby="title desc">
<title id="title">Metal command buffer granularity benchmark</title>
<desc id="desc">Measured completion times for two synthetic Metal and CPU jobs, comparing whole-process locks, unregulated parallel, direct stage locks, and the cooperative broker.</desc>
<rect width="1000" height="420" rx="13" fill="#101820"/>
<g font-family="-apple-system,BlinkMacSystemFont,Segoe UI,Arial,sans-serif">
<text x="28" y="30" fill="#9cafbf" font-size="12" font-weight="600" letter-spacing="1.6">M1 MAX / 32 GiB · 100 TRIALS</text>
<text x="28" y="62" fill="#eff5fa" font-size="26" font-weight="700">GPU coordination at different granularities</text>
<text x="28" y="86" fill="#9cafbf" font-size="14">Two synthetic Metal + CPU jobs · median of 5 runs per point · lower is better</text>
<text x="28" y="115" fill="#9cafbf" font-size="12">TIME (ms)</text>''']
    for tick in (100,140,180,220,260):
        yy=y(tick)
        parts.append(f'<line x1="68" y1="{yy}" x2="630" y2="{yy}" stroke="#304352"/>')
        parts.append(f'<text x="56" y="{yy+4}" text-anchor="end" fill="#9cafbf" font-size="13">{tick}</text>')
    for i,chunk in enumerate(chunks):
        parts.append(f'<text x="{x(i)}" y="338" text-anchor="middle" fill="#eff5fa" font-size="14">{chunk}</text>')
    parts.append('<text x="350" y="358" text-anchor="middle" fill="#9cafbf" font-size="13">Dispatches per command buffer</text>')
    parts.append('<line x1="660" y1="109" x2="660" y2="359" stroke="#304352"/>')
    parts.append('<text x="685" y="119" fill="#9cafbf" font-size="12" font-weight="600">32 DISPATCHES / COMMAND BUFFER</text>')
    for i,(key,name,color,dash) in enumerate(series):
        values=[times[str(chunk)]["median_ms"][key] for chunk in chunks]
        points=" ".join(f"{x(j)},{y(v):.2f}" for j,v in enumerate(values))
        dash_attr=f' stroke-dasharray="{dash}"' if dash else ""
        parts.append(f'<polyline points="{points}" fill="none" stroke="{color}" stroke-width="3.2" stroke-linejoin="round"{dash_attr}/>')
        for j,v in enumerate(values):
            parts.append(f'<circle cx="{x(j)}" cy="{y(v):.2f}" r="4" fill="{color}" stroke="#101820" stroke-width="1.3"/>')
        yy=152+i*48
        parts.append(f'<line x1="686" y1="{yy-4}" x2="707" y2="{yy-4}" stroke="{color}" stroke-width="3"{dash_attr}/>')
        parts.append(f'<text x="717" y="{yy}" fill="{color}" font-size="15" font-weight="600">{name}</text>')
        parts.append(f'<text x="717" y="{yy+19}" fill="#eff5fa" font-size="15">{values[-1]:.2f} ms</text>')
    a=times["32"]["median_ms"]["whole_lease"]; b=times["32"]["median_ms"]["stage_lease"]
    pct=(1-b/a)*100
    parts.append('<line x1="28" y1="373" x2="972" y2="373" stroke="#304352"/>')
    parts.append(f'<text x="28" y="398" fill="#54d7b9" font-size="16" font-weight="700">{pct:.1f}% less time vs. whole-process lease at 32 dispatches</text>')
    parts.append('<text x="972" y="398" text-anchor="end" fill="#9cafbf" font-size="12">Synthetic workload, not AI inference speed.</text></g></svg>')
    output.write_text("\n".join(parts)+"\n")


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args()
    render(a.input,a.output)

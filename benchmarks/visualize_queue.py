#!/usr/bin/env python3
"""Render a recorded queue session, not a live GUI. Requires Pillow."""
import argparse
import json
from pathlib import Path
from PIL import Image, ImageDraw, ImageFont

W, H = 1000, 490
BG, PANEL, LINE = "#101820", "#18232e", "#304352"
WHITE, MUTED = "#eff5fa", "#9cafbf"
GREEN, BLUE, AMBER = "#5ad8bc", "#79a9ed", "#edb66d"
FONT = "/System/Library/Fonts/Helvetica.ttc"
MONO = "/System/Library/Fonts/Menlo.ttc"


def render(trace, artwork, output, final_preview=None):
    data = json.loads(trace.read_text())
    frames, jobs = data["frames"], data["jobs"]
    total = frames[-1]["t_ms"]
    final = {j["id"]:j for j in frames[-1]["jobs"]}
    fonts = {(size, mono):ImageFont.truetype(MONO if mono else FONT,size)
             for size in (13,14,15,16,18,19,21,25,30,32) for mono in (False,True)}
    starts, transitions = {}, {}
    for frame in frames:
        for job in frame["jobs"]:
            id_ = job["id"]
            starts.setdefault(id_, frame["t_ms"])
            changes = transitions.setdefault(id_, [])
            if not changes or changes[-1][1] != job["state"]:
                changes.append((frame["t_ms"], job["state"]))
    with Image.open(artwork) as im:
        art = im.convert("RGB").resize((234,351),Image.Resampling.LANCZOS)
    assert len(jobs)==3 and all(j["state"]=="succeeded" for j in final.values())
    def frame_image(frame):
        t = frame["t_ms"]
        state = {j["id"]:j for j in frame["jobs"]}
        im = Image.new("RGB",(W,H),BG); d = ImageDraw.Draw(im)
        def text(x,y,s,size=16,fill=WHITE,mono=False,anchor=None):
            d.text((x,y),s,font=fonts[(size,mono)],fill=fill,anchor=anchor)
        def rect(bounds,fill,r=5,outline=None):
            d.rounded_rectangle(bounds,r,fill=fill,outline=outline)
        text(28,22,"ai-runtime",30)
        text(28,61,"Recorded queue replay",18,BLUE)
        text(972,31,"M1 MAX / 32 GiB",14,MUTED,True,"ra")
        text(972,61,f"{t/1000:05.2f} / {total/1000:.2f} s",18,WHITE,True,"ra")
        d.line((28,90,972,90),fill=LINE)
        x0,x1=218,703
        def x(ms):return x0+int((x1-x0)*min(ms,total)/total)
        text(28,108,"JOB / RESOURCE",13,MUTED)
        for sec in (0,3,6,9,12):
            xx=x(sec*1000)
            text(xx,108,f"{sec}s",13,MUTED,True,"ma")
            d.line((xx,133,xx,323),fill=LINE)
        for i,job in enumerate(jobs):
            id_=job["id"]; y=143+i*64; row=state.get(id_)
            text(28,y,job["name"],19)
            text(28,y+25,"GPU" if job["resource"]=="gpu" else "CPU · sleep control",14,MUTED)
            rect((x0,y+5,x1,y+26),PANEL)
            changes=transitions.get(id_,[])
            for k,(a,kind) in enumerate(changes):
                b=changes[k+1][0] if k+1<len(changes) else t
                if a>t or kind not in ("queued","running"):continue
                b=min(t,b)
                if b>a:
                    color=AMBER if kind=="queued" else (BLUE if job["resource"]=="cpu" else GREEN)
                    rect((x(a),y+5,max(x(a)+2,x(b)),y+26),color,3)
            if row:
                label={"queued":"WAITING","running":"RUNNING","succeeded":"DONE"}[row["state"]]
                value=(row["queue_ms"] if row["state"]=="queued" else row["run_ms"] or 0)/1000
                text(x0,y+31,f"{label}  {value:.2f}s",14,AMBER if label=="WAITING" else GREEN if label=="DONE" else WHITE,True)
            else:text(x0,y+31,"NOT SUBMITTED",13,MUTED,True)
        d.line((x(t),130,x(t),323),fill="#eff5fa",width=2)
        for x_,c,label in [(28,AMBER,"GPU wait"),(167,GREEN,"GPU job"),(293,BLUE,"CPU job")]:
            rect((x_,351,x_+14,365),c,3);text(x_+22,348,label,14,MUTED)
        d.line((28,381,703,381),fill=LINE)
        done=sum(row["state"]=="succeeded" for row in state.values())
        text(28,397,f"{done} / 3 jobs complete",25,GREEN)
        if done==3:
            text(28,434,"Image + text encoder finished. CPU task overlapped.",15,MUTED)
        elif state.get(2,{}).get("state")=="queued":
            text(28,434,"Text encoder waits; CPU work can run independently.",15,MUTED)
        else:text(28,434,"Default GPU admission: one job at a time.",15,MUTED)
        text(28,462,"Recorded states / 160 ms polling · synthetic CPU control",13,MUTED)
        # The actual result appears only when the image generation job completes.
        rect((732,104,972,468),PANEL,8)
        if state.get(1,{}).get("state")=="succeeded":
            im.paste(art,(735,108))
        else:
            text(852,255,"Image generation",18,WHITE,False,"mm")
            text(852,286,"1024 × 1536 · 4 steps",15,MUTED,False,"mm")
            # No invented denoise progress: use broker state only.
            text(852,323,"Output pending",15,BLUE,False,"mm")
        rect((735,429,969,460),"#101820",4)
        text(852,443,"1024 × 1536  /  4 steps",13,WHITE,True,"mm")
        return im
    # Downsample recorded observations without inventing in-between states.
    selected = frames[::2]
    if selected[-1] != frames[-1]:selected.append(frames[-1])
    images = [frame_image(f) for f in selected]
    # Hold the completed result; actual elapsed time remains visible.
    durations=[max(90,min(350,round((b["t_ms"]-a["t_ms"])*.72))) for a,b in zip(selected,selected[1:])] + [2500]
    # A single global palette prevents text/colour flickering.
    palette = images[-1].quantize(colors=192,method=Image.Quantize.MEDIANCUT)
    indexed=[im.quantize(palette=palette,dither=Image.Dither.NONE) for im in images]
    indexed[-1].save(output,save_all=True,append_images=indexed,duration=[1800]+durations,loop=0,optimize=True,disposal=1)
    if final_preview:images[-1].save(final_preview)


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--trace",type=Path,required=True)
    p.add_argument("--image",type=Path,required=True)
    p.add_argument("--output",type=Path,required=True)
    p.add_argument("--preview",type=Path)
    a=p.parse_args()
    render(a.trace,a.image,a.output,a.preview)

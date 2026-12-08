#!/usr/bin/env python3
"""Repeat homogeneous engine cohorts through the live broker, without editing policy."""
import argparse
import json
from pathlib import Path
import random
import tempfile

from engine import LiveTrialError, live_case, validate_jobs


def sweep(runtime, job, sizes, repeats, timeout, output):
    validate_jobs([{**job,"id":"0","arrival_ms":0}],["broker_parallel"])
    if output.exists():
        raise FileExistsError(output)
    data={"label":job["label"],"sizes":sizes,"repeats":repeats,"trials":[],
          "external_gpu_load_controlled":False,"stopped_reason":None}
    rng=random.Random(17)
    digest=None
    for _ in range(repeats):
        order=list(sizes)
        rng.shuffle(order)
        for n in order:
            jobs=[{**job,"id":str(i),"arrival_ms":0} for i in range(n)]
            try:
                with tempfile.TemporaryDirectory(prefix="air-cohort-") as tmp:
                    row=live_case(runtime,jobs,Path(tmp),"broker_parallel",timeout)
            except LiveTrialError as e:
                data["stopped_reason"]=str(e);break
            hashes={j["sha256"] for j in row["jobs"]}
            if len(hashes)!=1 or (digest is not None and digest not in hashes):
                data["stopped_reason"]="artifact_mismatch";break
            digest=next(iter(hashes))
            data["trials"].append(row)
            output.write_text(json.dumps(data,indent=2)+"\n")
            if not row["clean_endpoints"]:
                data["stopped_reason"]="memory_risk";break
        if data["stopped_reason"]:break
    output.write_text(json.dumps(data,indent=2)+"\n")
    return data


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runtime",type=Path,required=True)
    p.add_argument("--manifest",type=Path,required=True)
    p.add_argument("--sizes",type=int,nargs="+",required=True)
    p.add_argument("--repeats",type=int,default=3)
    p.add_argument("--timeout",type=int,default=120)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args()
    jobs=json.loads(a.manifest.read_text())["jobs"]
    if not isinstance(jobs,list) or len(jobs)!=1 or not 1<=a.repeats<=10 or not 1<=a.timeout<=3600 or not all(1<=n<=8 for n in a.sizes):
        p.error("one job, sizes 1..8, repeats 1..10, timeout 1..3600 required")
    job=jobs[0]
    try:
        validate_jobs(jobs,["broker_parallel"])
    except ValueError as e:
        p.error(str(e))
    if a.output.exists():
        p.error("output already exists; choose a new evidence file")
    result=sweep(str(a.runtime.resolve(strict=True)),job,list(dict.fromkeys(a.sizes)),a.repeats,a.timeout,a.output)
    print(json.dumps({"trials":len(result["trials"]),"stopped_reason":result["stopped_reason"]}))
    if result["stopped_reason"]:raise SystemExit(1)


if __name__=="__main__":
    main()

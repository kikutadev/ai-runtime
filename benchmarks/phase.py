#!/usr/bin/env python3
"""Validate live phase reservations using real synchronized Metal buffers."""
import argparse
import json
import os
from pathlib import Path
import tempfile
import time

from broker import server, rpc, metrics, clean
from engine import file_digest


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runtime", type=Path, required=True)
    p.add_argument("--probe", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--repeats", type=int, default=3, choices=range(1,6))
    a=p.parse_args()
    if os.environ.get("AI_RUNTIME_GPU_LEASE_HELD")!="1":
        p.error("use ai-run")
    if a.output.exists():
        p.error("output exists")
    runtime=str(a.runtime.resolve(strict=True))
    probe=str(a.probe.resolve(strict=True))
    policy={"admission":"memory_first","memory_budget_mib":1024,
            "max_gpu_jobs":2,"reserve_free_mib":256,"cache_credit_pct":25,
            "profiles":{"owner":{"solo_ms":1000,"peak_mib":768,"max_cohort_jobs":2},
                        "peer":{"solo_ms":1000,"peak_mib":512,"max_cohort_jobs":2}}}
    data={"workload":"real_metal_buffers_not_model_inference","policy":policy,
          "trials":[],"stopped_reason":None,"runtime_sha256":file_digest(Path(runtime)),
          "probe_sha256":file_digest(Path(probe))}
    def save():
        a.output.write_text(json.dumps(data,indent=2)+"\n")
    for repeat in range(a.repeats):
        pre=metrics(runtime)
        if pre["memory_pressure_raw"]!=1:
            data["stopped_reason"]="memory_pressure"
            save()
            return
        with tempfile.TemporaryDirectory(prefix="air-phase-probe-") as tmp, server(runtime,policy) as (sock,_,_):
            root=Path(tmp)
            def submit(role):
                return rpc(sock,{"op":"submit","argv":[probe,str(root),role],"cwd":str(root),
                                 "resource":"cooperative","priority":0,"class":role,"record":"phase-"+role})["id"]
            def job(id_):
                return rpc(sock,{"op":"job","id":id_})
            def mark(name):
                (root/name).touch()
            def wait_marker(name,id_):
                deadline=time.monotonic()+20
                while not (root/name).exists():
                    row=job(id_)
                    if row["state"] in ("failed","cancelled","succeeded"):
                        raise RuntimeError(name+": "+Path(row["stderr"]).read_text()[:200])
                    if time.monotonic()>=deadline:
                        raise TimeoutError(name)
                    time.sleep(.025)
            def wait(id_):
                row=rpc(sock,{"op":"wait","id":id_})
                if row["state"]!="succeeded":
                    raise RuntimeError(Path(row["stderr"]).read_text()[:200])
                return row
            ids=[]
            try:
                owner=submit("owner"); ids.append(owner)
                wait_marker("owner-ready",owner)
                peer=submit("peer"); ids.append(peer)
                blocked=job(peer)
                assert blocked["state"]=="queued" and blocked["wait_reason"]=="memory_budget", blocked
                mark("release-owner")
                wait_marker("owner-small",owner)
                wait_marker("peer-ready",peer)
                assert job(owner)["broker_evidence"]["phase_reservation"]["current_mib"]==256
                mark("expand-owner")
                wait_marker("owner-denied",owner)
                assert job(owner)["broker_evidence"]["phase_reservation"]["last_denial"]=="memory_budget"
                mark("release-peer")
                second=wait(peer)
                mark("restore-owner")
                first=wait(owner)
                evidence=first["broker_evidence"]["phase_reservation"]
                assert evidence["changes"]==2 and evidence["denials"]>=2 and not evidence["overrun"],evidence
                assert first["broker_evidence"]["peak_gpu_children"]==2
                outputs=[json.loads(Path(r["stdout"]).read_text()) for r in (first,second)]
                assert outputs[0]["after_release_bytes"]<outputs[0]["before_release_bytes"]
                assert all(r["output_verified"] for r in outputs)
                post=metrics(runtime)
                records=[json.loads(f.read_text()) for f in (sock.parent/"history").glob("*.json")]
                row={"repeat":repeat+1,"allocations":outputs,"reservation":evidence,
                     "peer_queue_ms":second["queue_ms"],"peak_gpu_children":2,
                     "owner_run_ms":first["run_ms"],"peer_run_ms":second["run_ms"],
                     "clean":all(clean(pre,post,r) for r in records),
                     "metrics_before":pre,"metrics_after":post}
                data["trials"].append(row)
                if not row["clean"]:
                    data["stopped_reason"]="memory_risk"
                save()
                print("phase",repeat+1,evidence,flush=True)
                if data["stopped_reason"]:
                    return
            except Exception as exc:
                data["stopped_reason"]=type(exc).__name__+": "+str(exc)[:300]
                data["failed_jobs"]=[]
                for id_ in ids:
                    row=job(id_)
                    data["failed_jobs"].append({
                        "state":row["state"],"wait_reason":row["wait_reason"],
                        "phase_reservation":row["broker_evidence"].get("phase_reservation"),
                        "peak_gpu_children":row["broker_evidence"].get("peak_gpu_children")})
                save()
                for id_ in ids:
                    try:
                        rpc(sock,{"op":"cancel","id":id_})
                    except (OSError,RuntimeError):
                        pass
                raise

if __name__=="__main__":
    main()

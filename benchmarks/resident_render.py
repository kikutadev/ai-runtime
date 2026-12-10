#!/usr/bin/env python3
"""Exercise bounded resident sessions with real image requests.

Run inside the ordinary ai-run lease. The inner isolated broker owns the
worker and its lease; compare output bytes against the fixed render reference.
No model copies, unrelated commands, or persistent test server.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
from broker import server, rpc, metrics, clean
from engine import file_digest

PROMPTS = ("A blue ceramic cup beside a window", "A red fox in a forest")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("runtime", "engine", "components", "checkpoint", "latent", "reference", "output"):
        p.add_argument("--" + name, required=True, type=Path)
    p.add_argument("--qualified", action="store_true", help="Keep the full qualified reservation while admitting a compatible independent GPU job")
    a = p.parse_args()
    if os.environ.get("AI_RUNTIME_GPU_LEASE_HELD") != "1":
        p.error("use ai-run LABEL -- python3 ...")
    if a.output.exists():
        p.error("output already exists")
    runtime, engine, components, checkpoint, source = (
        str(getattr(a, name).resolve(strict=True)) for name in
        ("runtime", "engine", "components", "checkpoint", "latent"))
    ref = json.loads(a.reference.read_text())["trials"][0]["output_sha256"]
    os.environ.update(P_IMAGE_HALF_PREPARED="cpu8", P_IMAGE_Q4_CPU="1",
                      P_IMAGE_Q4_DIRECT="5", P_IMAGE_HALF_QK="0",
                      P_IMAGE_TEXT_PREFETCH="1", P_IMAGE_TEXT_PIPELINE="0",
                      P_IMAGE_VAE_PREFETCH="1", P_IMAGE_VAE_HALF="8",
                      P_IMAGE_VAE_BATCH="4", P_IMAGE_VAE_OVERLAP="64",
                      P_IMAGE_RESIDENT_BLOCKS="0", P_IMAGE_COMMAND_TIMING="1")
    data = {"engine_sha256":file_digest(Path(engine)), "runtime_sha256":file_digest(Path(runtime)),
            "external_gpu_load_controlled":False, "trials":[], "stopped_reason":None}
    def save():
        a.output.write_text(json.dumps(data,indent=2)+"\n")
    with tempfile.TemporaryDirectory(prefix="air-resident-render-") as tmp:
        root = Path(tmp)
        latent = root/"input.f32"
        subprocess.run([engine,"resize-latent",source,"1664","2432","416","608",str(latent)],
                       check=True,stdout=subprocess.DEVNULL)
        def request(mode,i):
            return dict(prompt=PROMPTS[i],width=416,height=608,seed=(42,123)[i],
                        output=str(root/f"{mode}-{i}.png"),
                        latent_output=str(root/f"{mode}-{i}.f32"),
                        refinement=dict(input=str(latent),steps=1))
        def wait_progress(sock, id_, count):
            deadline = time.monotonic()+180
            while time.monotonic()<deadline:
                row=rpc(sock,{"op":"job","id":id_})
                progress=row["broker_evidence"].get("request_progress") or {}
                if len(progress.get("completed",[]))==count:
                    return row
                if row["state"] not in ("queued","running"):
                    raise RuntimeError(f"worker ended before request {count}: {row['state']}")
                time.sleep(.05)
            raise TimeoutError("request completion")
        def wait(sock,id_):
            return json.loads(subprocess.check_output([runtime,"wait",str(id_)],
                          env=dict(os.environ,AI_RUNTIME_STATE_DIR=str(sock.parent)),timeout=180))
        trials = (("qualified", 2),) if a.qualified else (("competing",2),("idle",1))
        for mode,n in trials:
            pre=metrics(runtime)
            if pre["memory_pressure_raw"]!=1:
                data["stopped_reason"]="memory_pressure"
                save()
                return
            policy = None
            if a.qualified:
                # Full lifetime reservation; based on the earlier 880 MiB Metal
                # peak and ~1 GiB footprint, with conservative margins.
                policy = {"admission":"memory_first","memory_budget_mib":3072,
                          "max_gpu_jobs":2,"reserve_free_mib":512,"cache_credit_pct":25,
                          "live_reservation_credit_pct":25,
                          "profiles":{"resident":{"solo_ms":10000,"peak_mib":2048,"max_cohort_jobs":2},
                                      "condition":{"solo_ms":2000,"peak_mib":1024,"max_cohort_jobs":2},
                                      "blocked":{"solo_ms":2000,"peak_mib":2048,"max_cohort_jobs":2}}}
                data["policy"]=policy
            with server(runtime,policy) as (sock,_,_):
                row=rpc(sock,{"op":"submit","argv":[engine,"render-session",components,checkpoint],
                              "cwd":str(root),"resource":"gpu","priority":0,"record":"resident-"+mode,
                              "class":"resident" if a.qualified else None,
                              "resident_session":{"capacity":4,"idle_ms":3000 if mode=="idle" else 10000,
                                                  "first":request(mode,0)}})
                id_=row["id"]
                first=wait_progress(sock,id_,1)
                pid=first["broker_evidence"]["request_progress"]["pid"]
                resident=metrics(runtime)
                first_submit=first["submitted_us"]
                second=None
                next_id=None
                independent=None
                if n==2:
                    if a.qualified:
                        # Admit a known job while the renderer holds the full
                        # session reservation. It may finish while idle; send
                        # the second real request on the same worker regardless.
                        other=rpc(sock,{"op":"submit","argv":[engine,"condition",components,
                                  "A red cup",str(root/"independent.f32")],"cwd":str(root),
                                  "resource":"gpu","priority":0,"record":"resident-compatible",
                                  "class":"condition"})["id"]
                        independent=wait(sock,other)
                        live=rpc(sock,{"op":"job","id":id_})
                        if live["state"]!="running" or independent["broker_evidence"]["peak_gpu_children"]!=2:
                            data["stopped_reason"]="qualified_overlap_not_admitted"
                            data["independent"]={k:independent[k] for k in ("state","queue_ms","run_ms","broker_evidence")}
                            save()
                            if live["state"]=="running":
                                rpc(sock,{"op":"session_close","id":id_})
                                wait(sock,id_)
                            return
                        assert live["broker_evidence"]["resident_session"]["close_reason"] is None
                    rpc(sock,{"op":"session_send","id":id_,"payload":request(mode,1)})
                    second=wait_progress(sock,id_,2)
                    assert second["broker_evidence"]["request_progress"]["pid"]==pid
                    next_id=rpc(sock,{"op":"submit","argv":[engine,"condition",components,
                              "A red cup",str(root/"next.f32")],"cwd":str(root),
                              "resource":"gpu","priority":0,"record":"resident-competing-condition",
                              "class":"blocked" if a.qualified else None})["id"]
                final=wait(sock,id_)
                follow=wait(sock,next_id) if next_id else None
                post=metrics(runtime)
                records=[json.loads(f.read_text()) for f in (sock.parent/"history").glob("*.json")]
                e=final["broker_evidence"]
                progress=e["request_progress"]
                reason=e["resident_session"]["close_reason"]
                assert reason==("competing_gpu_job" if next_id else "idle_timeout"),reason
                assert e["request_progress_status"]=="complete"
                assert len(progress["completed"])==n
                assert e.get("automatic_key") is None
                assert not Path(final["stdout"]).parent.joinpath("session-request.json").exists()
                if follow:
                    assert follow["started_us"]>=final["ended_us"],"competing GPU admitted before worker exit"
                # No resident worker remains after the broker reaps its process group.
                try:
                    os.kill(pid,0)
                except ProcessLookupError:
                    pass
                else:
                    raise RuntimeError("worker PID still exists")
                hashes=[[file_digest(Path(request(mode,i)[k])) for k in ("output","latent_output")]
                        for i in range(n)]
                response=[(final["started_us"]-first_submit+c["elapsed_us"]-
                           e["resident_session"]["submitted_us"][c["index"]])/1000
                          for c in progress["completed"]]
                row={"mode":mode,"completed":n,"outputs_exact":hashes==ref[:n],"output_sha256":hashes,
                     "same_worker":True,"worker_exited":True,"close_reason":reason,
                     "response_ms":response,"worker_wall_ms":final["run_ms"],"queue_ms":final["queue_ms"],
                     "competing_queue_ms":follow["queue_ms"] if follow else None,
                     "metrics_before":pre,"metrics_resident":resident,"metrics_after":post,
                     "engine_allocation":e.get("engine_allocation"),"clean":all(clean(pre,post,r) for r in records),
                     "declared_peak_mib":e.get("declared_peak_mib"),
                     "compatible_job":None if independent is None else {"queue_ms":independent["queue_ms"],"run_ms":independent["run_ms"],"peak_gpu_children":independent["broker_evidence"]["peak_gpu_children"],"output_sha256":file_digest(root/"independent.f32")},
                     "blocked_job_queue_reasons":None if follow is None else follow["broker_evidence"].get("queue_reason_us") }
                data["trials"].append(row)
                if not row["outputs_exact"] or not row["clean"]:
                    data["stopped_reason"]="output_mismatch" if not row["outputs_exact"] else "memory_risk"
                save()
                print(mode, n, reason, response, row["outputs_exact"], row["clean"],flush=True)
                if data["stopped_reason"]:
                    return

if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Real Qwen chat with the broker-owned llama adapter, full history and tools.

Runs under ai-run, using an isolated broker for a controlled serial comparison.
Only numeric measurements and artifact hashes are persisted.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
from broker import server, rpc, metrics, clean
from engine import file_digest


def decode(path):
    text = reasoning = ""
    calls = {}
    finish = None
    for line in path.open():
        row = json.loads(line)
        for choice in row.get("choices", []):
            d = choice.get("delta", {})
            text += d.get("content") or ""
            reasoning += d.get("reasoning_content") or ""
            finish = choice.get("finish_reason") or finish
            for tool in d.get("tool_calls", []):
                item = calls.setdefault(tool.get("index", 0),
                     {"id": "", "type": "function", "function": {"name": "", "arguments": ""}})
                item["id"] += tool.get("id") or ""
                for key, value in tool.get("function", {}).items():
                    item["function"][key] += value or ""
    return {"role": "assistant", "content": text,
            **({"tool_calls": list(calls.values())} if calls else {})}, reasoning, finish


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("runtime", "adapter", "server", "libs", "qwen", "model", "mtp", "output"):
        p.add_argument("--"+name, required=True, type=Path)
    p.add_argument("--production", action="store_true")
    a = p.parse_args()
    if not a.production and os.environ.get("AI_RUNTIME_GPU_LEASE_HELD") != "1":
        p.error("run through ai-run or use --production")
    if a.output.exists():
        p.error("output exists")
    for name in ("runtime", "adapter", "server", "libs", "qwen", "model", "mtp"):
        setattr(a, name, getattr(a, name).resolve(strict=True))
    sys.path.insert(0, str(a.qwen/"research"))
    from scoped_workload import prepare, actual_result, WANT, TOOL_QUESTION, RESULT_QUESTION
    from chat_workload import TOOLS
    from pack_workload import parse_answer
    project = a.qwen.parent.parent
    refs = [a.qwen/"benchmarks"/n for n in ("chat-speed-20261209.md",
        "partition-prefill-20261209.md", "long-context-20261209.md")]
    messages, manifest = prepare([("AGENTS.md",project/"AGENTS.md"),
                                 ("apps/AGENTS.md",project/"apps/AGENTS.md")], refs, "scoped")
    result = actual_result(refs)
    data = {"adapter_sha256":file_digest(a.adapter),"runtime_sha256":file_digest(a.runtime),"workload":"actual project policy, scoped reference documents, six tool schemas, full conversation",
            "context_capacity":16384, "requests":[], "manifest":manifest,
            "stopped_reason":None, "external_gpu_load_controlled":False}
    def save():
        a.output.write_text(json.dumps(data, indent=2, ensure_ascii=False)+"\n")
    with tempfile.TemporaryDirectory(prefix="air-llama-") as temp:
        root = Path(temp)
        # Pin exactly the executables and libraries used in this run, without
        # copying the model or modifying the other developer's build.
        bin_dir = root/"bin"
        bin_dir.mkdir()
        for src in (a.server.parent, a.libs):
            for path in src.glob("*.dylib"):
                dest = bin_dir/path.name
                if dest.exists() or dest.is_symlink():
                    dest.unlink()
                if path.is_symlink():
                    dest.symlink_to(os.readlink(path))
                else:
                    shutil.copy2(path,dest)
        exe = bin_dir/"llama-server"
        shutil.copy2(a.server,exe)
        data["engine_sha256"]={f.name:file_digest(f) for f in sorted(bin_dir.iterdir())
                                if f.is_file() and not f.is_symlink()}
        env=dict(os.environ,DYLD_LIBRARY_PATH=str(bin_dir),PYTHONDONTWRITEBYTECODE="1")
        for key,value in {
            "LLAMA_ARG_CACHE_TYPE_K":"f16","LLAMA_ARG_CACHE_TYPE_V":"f16",
            "LLAMA_ARG_SPEC_DRAFT_CACHE_TYPE_K":"f16","LLAMA_ARG_SPEC_DRAFT_CACHE_TYPE_V":"f16",
            "LLAMA_ARG_SPEC_DRAFT_N_UBATCH":"512",
            "QWEN4_METAL_DIRECT_BANK":"1","QWEN4_DIRECT_PREFILL":"1","QWEN4_DIRECT_PLE":"1",
            "QWEN4_BOUNDED_PREFILL":"1","QWEN4_REPOOL_ONLY":"0","QWEN4_FAST_ROUTER":"1",
            "QWEN4_IO_THREADS":"16","QWEN4_PLE_PACKED":"1","QWEN4_PLE_COMPACT":"1",
            "QWEN4_PLE_SHARED":"1","QWEN4_PLE_SPANS":"1","QWEN4_COMPACT_MAP":"1",
            "QWEN4_F16_INDEXER":"1","QWEN4_COMPACT_POOLS":"1","QWEN4_DIRECT_QSA_ROWS":"1",
            "QWEN4_WIDE_PREFILL":"1","QWEN4_GROUPED_MAP":"1","QWEN4_EXPERT_SPAN_SLOTS":"1",
            "QWEN4_QSA_PREFIX_MASK":"1","QWEN4_QSA_QUERY_TILE":"512","QWEN4_OUTER_PREFILL":"4096",
            "QWEN4_PLE_DIRECT_CONV":"1","QWEN4_ARENA_SEARCH":"1","QWEN4_HC_RESIDUAL_ALIAS":"1",
            "QWEN4_EXPERT_ACT_TILE":"512","QWEN4_EXPERT_TILE_BALANCE":"1","QWEN4_DEMAND_POLICY":"1",
            "QWEN4_EXPLICIT_MOE_REDUCE":"0","QWEN4_FUSED_GATE_UP":"0","QWEN4_FIXED_PROJECTION":"0",
            "QWEN4_DIRECT_REPLAY":"0","QWEN4_GDN_STRIDED_CONV":"0","QWEN4_DELAY_Z":"0",
            "QWEN4_PLE_BROADCAST_VIEW":"0","QWEN4_SEGMENTED_CONV":"0"
        }.items():
            env[key]=value
        argv=[sys.executable,str(a.adapter),"--",str(exe),"-m",str(a.model),
              "--fit","off","--load-mode","mmap","--lazy-mode","on","--n-cpu-moe","40",
              "--no-repack","--moe-cache-mib","960","-ngl","all","-c","16384","-b","4096",
              "-ub","4096","-t","6","-tb","6","--parallel","1","--no-warmup",
              "--no-context-shift","--jinja","--ctx-checkpoints","2","--cache-ram","0",
              "--spec-type","draft-mtp","--spec-draft-model",str(a.mtp),
              "--spec-draft-ngl","all","--spec-draft-n-max","7"]
        pre=metrics(str(a.runtime))
        if pre["memory_pressure_raw"]!=1:
            data["stopped_reason"]="memory_pressure"
            save()
            return
        from contextlib import nullcontext
        state=Path.home()/".ai-runtime"
        if a.production:
            context=nullcontext((state/"broker.sock",{},None))
        else:
            context=server(str(a.runtime))
        with context as (sock,_,_):
            job_id=None
            first_pid=None
            def run(name,msgs,cache,choice="auto"):
                nonlocal job_id,first_pid
                inp=root/(name+".json")
                out=root/(name+".jsonl")
                body={"messages":msgs,"tools":TOOLS,"tool_choice":choice,"stream":True,
                      "stream_options":{"include_usage":True},"temperature":0,"seed":42,
                      "max_tokens":128,"cache_prompt":cache,
                      "chat_template_kwargs":{"enable_thinking":False}}
                inp.write_text(json.dumps(body,ensure_ascii=False))
                payload={"input":str(inp),"output":str(out),"timeout_seconds":600}
                sent=time.monotonic()
                if job_id is None:
                    row=rpc(sock,{"op":"submit","argv":argv,"cwd":str(root),
                                  "resource":"gpu","priority":0,"record":"resident-qwen4",
                                  "environment":env,"resident_session":{"capacity":8,"idle_ms":10000,
                                  "first":payload}})
                    job_id=row["id"]
                else:
                    row=rpc(sock,{"op":"session_send","id":job_id,"payload":payload})
                count=len(data["requests"])+1
                visible=None
                deadline=time.monotonic()+900
                partial=out.with_name(out.name+".partial")
                # The request wait uses the same broker connection as a job wait.
                # Inspect only the caller's live stream, not the broker in a polling loop.
                wait_env=dict(os.environ,AI_RUNTIME_STATE_DIR=str(sock.parent))
                with subprocess.Popen([str(a.runtime),"session-wait",str(job_id),str(count-1)],
                                      env=wait_env,stdout=subprocess.PIPE,stderr=subprocess.PIPE) as waiter:
                    try:
                        while time.monotonic()<deadline:
                            if visible is None:
                                try:
                                    with partial.open("rb") as f:
                                        for line in f:
                                            if not line.endswith(b"\n"):
                                                break
                                            event=json.loads(line)
                                            if any(any(c.get("delta",{}).get(k) for k in
                                                       ("content","reasoning_content","tool_calls"))
                                                   for c in event.get("choices",[])):
                                                visible=(time.monotonic()-sent)*1000
                                                break
                                except FileNotFoundError:
                                    pass
                            try:
                                stdout,stderr=waiter.communicate(timeout=.05)
                            except subprocess.TimeoutExpired:
                                continue
                            if waiter.returncode:
                                raise RuntimeError("request wait failed")
                            row=json.loads(stdout)
                            break
                        else:
                            raise TimeoutError("LLM request")
                    finally:
                        if waiter.poll() is None:
                            waiter.kill()
                            waiter.wait()
                progress=row["broker_evidence"]["request_progress"]
                assert len(progress["completed"])==count
                pid=progress["pid"]
                if first_pid is None:
                    first_pid=pid
                assert pid==first_pid
                # Metrics are emitted just after the progress update.
                deadline=time.monotonic()+3
                while True:
                    reports=[json.loads(line) for line in Path(row["stdout"]).read_text().splitlines()]
                    if len(reports)>=count:
                        break
                    if time.monotonic()>deadline:
                        raise TimeoutError("missing engine metrics")
                    time.sleep(.025)
                report=reports[count-1]
                e=row["broker_evidence"]["resident_session"]
                response_ms=(row["started_us"]-row["submitted_us"]+progress["completed"][-1]["elapsed_us"]-
                             e["submitted_us"][count-1])/1000
                msg,reason,finish=decode(out)
                item={"name":name,"cache_prompt":cache,"response_ms":response_ms,
                      "visible_from_submission_ms":visible,"metrics":report,
                      "answer_sha256":hashlib.sha256(json.dumps([msg.get("content"),msg.get("tool_calls"),
                            reason,finish],ensure_ascii=False).encode()).hexdigest()}
                data["requests"].append(item)
                save()
                print(name,report["timings"],"ttft",round(report["ttft_ms"],1),
                      "response",round(response_ms,1),flush=True)
                return msg,reason,finish,item
            try:
                msg,_,_,item=run("first",messages,False)
                item["correct"]=parse_answer(msg["content"])==WANT and not msg.get("tool_calls")
                messages.append(msg)
                messages.append({"role":"user","content":TOOL_QUESTION+" 実行済みと述べず、ツール呼び出しだけを返してください。"})
                choice={"type":"function","function":{"name":"read_benchmark"}}
                msg,_,_,item=run("tool",messages,True,choice)
                calls=msg.get("tool_calls") or []
                item["correct"]=len(calls)==1 and calls[0]["function"]["name"]=="read_benchmark" and parse_answer(calls[0]["function"]["arguments"])=={"run":"chat-speed-20261209","fields":["mean_ple_gather_s"]}
                item["tool_only"]=item["correct"] and not msg["content"].strip()
                if not item["correct"]:
                    raise RuntimeError("model returned invalid tool arguments")
                messages.extend([msg,{"role":"tool","tool_call_id":calls[0]["id"],"content":json.dumps(result)},
                                 {"role":"user","content":RESULT_QUESTION}])
                msg,reason,finish,item=run("result-warm",messages,True)
                expected={"serial":result["Serial PLE"],"batched":result["Batched PLE"]}
                item["correct"]=parse_answer(msg["content"])==expected and not msg.get("tool_calls")
                cold,cr,cf,item2=run("result-cold",messages,False)
                item2["correct"]=parse_answer(cold["content"])==expected and not cold.get("tool_calls")
                data["warm_cold_equal"]=(msg,reason,finish)==(cold,cr,cf)
                # A queued GPU job must reclaim the idle LLM worker before launch.
                following=rpc(sock,{"op":"submit","argv":["/usr/bin/true"],"cwd":str(root),
                                   "resource":"gpu","priority":0,"record":"resident-qwen4-yield"})["id"]
                final=json.loads(subprocess.check_output([str(a.runtime),"wait",str(job_id)],
                         env=dict(os.environ,AI_RUNTIME_STATE_DIR=str(sock.parent)),timeout=180))
                follow=rpc(sock,{"op":"wait","id":following})
                assert follow["started_us"]>=final["ended_us"]
                assert final["broker_evidence"]["resident_session"]["close_reason"]=="competing_gpu_job"
                assert final["broker_evidence"]["request_progress_status"]=="complete"
                try:
                    os.kill(first_pid,0)
                except ProcessLookupError:
                    pass
                else:
                    raise RuntimeError("worker still exists")
                data.update(worker_exit=True,close_reason="competing_gpu_job",
                            competing_queue_ms=follow["queue_ms"],queue_ms=final["queue_ms"],
                            worker_wall_ms=final["run_ms"],same_worker=True)
                # Use only matching records (production may have unrelated jobs).
                records=[json.loads(f.read_text()) for f in (sock.parent/"history").glob("*.json")]
                candidates=[r for r in records if r["label"]=="resident-qwen4" and r["state"]=="succeeded"]
                record=max(candidates,key=lambda r:r.get("submitted_unix_ms",0))
                post=metrics(str(a.runtime))
                data.update(clean=clean(pre,post,record),metrics_before=pre,metrics_after=post,
                            tree_observation=record.get("tree_footprint"),runtime_revision=record.get("runtime_revision"))
            except Exception as e:
                data["stopped_reason"]=type(e).__name__+": "+str(e)
                if job_id is not None:
                    try:
                        rpc(sock,{"op":"cancel","id":job_id})
                    except (OSError,RuntimeError):
                        pass
                raise
            finally:
                save()


if __name__=="__main__":
    main()

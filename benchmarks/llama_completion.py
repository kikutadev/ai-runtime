#!/usr/bin/env python3
"""Capture deterministic llama.cpp completion plus numeric phase timings.

The first visible output is measured at the pipe, not at a token callback.
It includes process startup, model loading and prompt evaluation, but not
broker queueing. Do not interpret it as exact server-side TTFT.
"""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

PROMPT = "Write a short explanation of why the sky appears blue. Then explain how rainbows form. Use clear complete sentences."


def parse_perf(stderr):
    result = {}
    for line in stderr.splitlines():
        for key, label in (("prompt", "prompt eval time"), ("decode", "eval time")):
            m = re.search(r":\s*" + label + r"\s*=\s*([0-9.]+)\s*ms\s*/\s*(\d+)\s*(?:tokens|runs)", line)
            if m:
                result[key + "_ms"] = float(m.group(1))
                result[key + "_tokens" if key == "prompt" else key + "_runs"] = int(m.group(2))
        m = re.search(r":\s*load time\s*=\s*([0-9.]+)\s*ms", line)
        if m:
            result["load_ms"] = float(m.group(1))
    for key, count in (("prompt", "prompt_tokens"), ("decode", "decode_runs")):
        if result.get(key + "_ms", 0) > 0 and result.get(count, 0) > 0:
            result[key + "_per_second"] = result[count] * 1000 / result[key + "_ms"]
    if not all(result.get(k, 0) > 0 for k in ("prompt_tokens", "decode_runs", "prompt_ms", "decode_ms")):
        raise ValueError("missing llama.cpp phase counters")
    return result


def gpu_offload(stderr):
    matches = re.findall(r"offloaded (\d+)/(\d+) layers to GPU", stderr)
    if not matches or int(matches[-1][0]) == 0 or matches[-1][0] != matches[-1][1]:
        raise ValueError("full GPU layer offload not confirmed")
    return {"offloaded_layers":int(matches[-1][0]),"total_layers":int(matches[-1][1])}


def capture(argv, output, require_gpu=False):
    start = time.perf_counter()
    first = None
    with tempfile.TemporaryFile() as log, output.open("wb") as out:
        with subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=log) as proc:
            try:
                while chunk := os.read(proc.stdout.fileno(), 4096):
                    if first is None and chunk.strip():
                        first = (time.perf_counter() - start) * 1000
                    out.write(chunk)
                code = proc.wait()
            finally:
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=2)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait()
        wall = (time.perf_counter() - start) * 1000
        log.seek(0)
        if code or first is None:
            raise RuntimeError(f"completion failed: exit={code}, visible_output={first is not None}")
        stderr = log.read().decode("utf-8", errors="replace")
        result = parse_perf(stderr)
        if require_gpu:
            result.update(gpu_offload(stderr))
    result.update(first_visible_ms=first, process_wall_ms=wall)
    Path(str(output) + ".metrics.json").write_text(json.dumps(result) + "\n")
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--llama", type=Path, required=True)
    p.add_argument("--model", type=Path, required=True)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--tokens", type=int, default=128, choices=range(8, 257))
    p.add_argument("--qwen-chat", action="store_true", help="Use a fixed Qwen ChatML system and user message")
    p.add_argument("--cpu", action="store_true", help="CPU-only diagnostic, not comparable to GPU")
    a = p.parse_args()
    prompt = PROMPT
    if a.qwen_chat:
        system = ("You are a science tutor. Answer the user's question accurately, in plain language. "
                  "Explain the underlying mechanism, distinguish observations from explanations, "
                  "and avoid unsupported claims. Use short paragraphs and concrete examples. "
                  "Define unfamiliar scientific terms before using them. Keep the answer focused "
                  "on the question and do not add an unrelated introduction or conclusion.")
        prompt = f"<|im_start|>system\n{system}<|im_end|>\n<|im_start|>user\n{PROMPT}<|im_end|>\n<|im_start|>assistant\n"
    argv = [str(a.llama.resolve(strict=True)), "-m", str(a.model.resolve(strict=True)),
            "-p", prompt, "-n", str(a.tokens), "-c", "512", "-t", "2", "-tb", "2",
            "--seed", "42", "--temp", "0", "--ignore-eos", "--no-display-prompt",
            "--no-conversation", "--simple-io", "--color", "off", "--log-colors", "off",
            "--no-warmup", "--perf", "--log-verbosity", "4", "-ngl", "0" if a.cpu else "99"]
    if a.cpu:
        argv += ["--device", "none", "--no-op-offload", "--no-kv-offload"]
    capture(argv, a.output, require_gpu=not a.cpu)


if __name__ == "__main__":
    main()

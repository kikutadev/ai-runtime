#!/usr/bin/env python3
"""Bounded llama-server worker for ai-runtime session-open/send/close.

The broker owns the process group and GPU lease. Use only a private UNIX
socket; the caller owns chat input and streaming output files. No prompt or
generated text is written to the broker's logs.
"""
import argparse
import http.client
import json
import os
from pathlib import Path
import signal
import socket
import stat
import subprocess
import tempfile
import time

MAILBOX_LIMIT = 64 * 1024
INPUT_LIMIT = 8 * 1024 * 1024
OUTPUT_LIMIT = 64 * 1024 * 1024
LINE_LIMIT = 1024 * 1024


def bounded_json(path, limit):
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as f:
        if not stat.S_ISREG(os.fstat(f.fileno()).st_mode):
            raise ValueError("JSON input must be a regular file")
        raw = f.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("JSON input exceeds limit")
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("expected JSON object")
    return data


def atomic_json(path, value):
    fd, name = tempfile.mkstemp(dir=path.parent, prefix=".progress-")
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(value, f, separators=(",", ":"))
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


class Mailbox:
    def __init__(self):
        self.root = Path(os.environ["AI_RUNTIME_SESSION_DIR"])
        self.report = Path(os.environ["AI_RUNTIME_REQUEST_REPORT"])
        m = self.root.stat()
        if not self.root.is_absolute() or not stat.S_ISDIR(m.st_mode) or m.st_uid != os.getuid() or m.st_mode & 0o077 or self.report.parent != self.root:
            raise ValueError("expected private broker session directory")
        self.capacity = int(os.environ["AI_RUNTIME_SESSION_CAPACITY"])
        self.idle_ms = int(os.environ["AI_RUNTIME_SESSION_IDLE_MS"])
        if not 1 <= self.capacity <= 128 or not 1000 <= self.idle_ms <= 30000:
            raise ValueError("invalid session limits")
        self.start = time.monotonic_ns()
        self.completed = []
        self.publish()

    def publish(self):
        atomic_json(self.report, {"version": 1, "pid": os.getpid(),
                    "total_requests": self.capacity, "completed": self.completed})

    def complete(self, index):
        self.completed.append({"index": index,
                               "elapsed_us": (time.monotonic_ns()-self.start)//1000})
        self.publish()

    def next(self, index):
        path = self.root/"session-request.json"
        deadline = time.monotonic() + self.idle_ms/1000 + 2
        while True:
            try:
                message = bounded_json(path, MAILBOX_LIMIT)
            except FileNotFoundError:
                if (self.root/"session-close.json").exists() or time.monotonic() >= deadline:
                    return None
                time.sleep(.025)
                continue
            path.unlink()
            if set(message) != {"index", "payload"} or message["index"] != index:
                raise ValueError("unexpected session request index")
            return message["payload"]


class UnixHTTP(http.client.HTTPConnection):
    def __init__(self, path, timeout):
        super().__init__("localhost", timeout=timeout)
        self.path = path

    def connect(self):
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            sock.settimeout(self.timeout)
            sock.connect(str(self.path))
        except BaseException:
            sock.close()
            raise
        self.sock = sock


class Server:
    def __init__(self, argv, root, startup_timeout):
        if not argv:
            raise ValueError("server executable required")
        # Put the last listener and logging options under worker ownership.
        # Refuse ambiguous/repeated bindings instead of accepting an extra TCP
        # endpoint. Environment aliases are cleared for the same reason.
        reserved = {"--host", "--port", "--api-key", "--api-key-file",
                    "--ssl-key-file", "--ssl-cert-file", "--log-file", "--verbose",
                    "--verbose-prompt", "-v", "--log-verbose", "--webui", "--ui",
                    "--api-prefix", "--models-dir", "--models-preset"}
        if any(x.split("=", 1)[0] in reserved for x in argv[1:]):
            raise ValueError("listener and logging options are worker-owned")
        self.path = root/"llama.sock"
        if len(os.fsencode(self.path)) >= 104 or self.path.exists():
            raise ValueError("invalid or occupied UNIX socket path")
        self.start = time.monotonic()
        env = {k: v for k, v in os.environ.items()
               if not k.startswith(("AI_RUNTIME_SESSION_", "LLAMA_ARG_HOST",
                                    "LLAMA_ARG_PORT", "LLAMA_ARG_API_KEY",
                                    "LLAMA_ARG_LOG", "LLAMA_ARG_SSL",
                                    "LLAMA_ARG_WEBUI", "LLAMA_ARG_UI",
                                    "LLAMA_ARG_MODELS", "LLAMA_ARG_API_PREFIX"))
               and k not in ("AI_RUNTIME_REQUEST_REPORT", "AI_RUNTIME_METAL_REPORT")}
        # Keep inherited lease across wrapper death. No setsid/new process group.
        # Never emit server logs or request content to the persistent broker log.
        self.proc = subprocess.Popen([*argv, "--host", str(self.path),
                                     "--no-webui", "--log-disable"],
                                    env=env, stdout=subprocess.DEVNULL,
                                    stderr=subprocess.DEVNULL, close_fds=False)
        try:
            deadline = time.monotonic()+startup_timeout
            while time.monotonic()<deadline:
                if self.proc.poll() is not None:
                    raise RuntimeError("llama-server exited during startup")
                try:
                    conn = UnixHTTP(self.path, 2)
                    try:
                        conn.request("GET", "/health")
                        r = conn.getresponse()
                        if r.status == 200 and json.loads(r.read(65536)).get("status") == "ok":
                            break
                    finally:
                        conn.close()
                except (OSError, http.client.HTTPException, ValueError):
                    pass
                time.sleep(.1)
            else:
                raise TimeoutError("server startup deadline")
        except BaseException:
            self.close()
            raise
        self.startup_ms = (time.monotonic()-self.start)*1000

    def close(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=1)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.path.unlink(missing_ok=True)

    def chat(self, payload):
        if not isinstance(payload, dict) or set(payload)-{"input", "output", "timeout_seconds"}:
            raise ValueError("expected input/output paths and optional timeout_seconds")
        timeout = payload.get("timeout_seconds", 180)
        if type(timeout) is not int or not 1 <= timeout <= 1800:
            raise ValueError("invalid request timeout")
        body = bounded_json(Path(payload["input"]), INPUT_LIMIT)
        if body.get("stream") is not True or not isinstance(body.get("messages"), list):
            raise ValueError("request must contain messages and stream:true")
        # One accepted request, one response. No silent multi-choice expansion.
        if body.get("n", 1) != 1:
            raise ValueError("only one choice per request")
        out = Path(payload["output"])
        if out.exists() or out.is_symlink():
            raise ValueError("output already exists")
        partial = out.with_name(out.name+".partial")
        fd = os.open(partial, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        start = time.monotonic()
        first = None
        done = False
        finish = False
        size = 0
        usage = None
        timings = None
        conn = UnixHTTP(self.path, timeout)
        # A socket inactivity timeout alone does not bound a trickling stream.
        # This worker is single-threaded and owns its request deadline.
        def expired(signum, frame):
            raise TimeoutError("chat request deadline")
        previous = signal.signal(signal.SIGALRM, expired)
        try:
            with os.fdopen(fd, "wb", buffering=0) as f:
                signal.setitimer(signal.ITIMER_REAL, timeout)
                conn.request("POST", "/v1/chat/completions",
                             body=json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode(),
                             headers={"Content-Type": "application/json"})
                response = conn.getresponse()
                if response.status != 200:
                    raise RuntimeError(f"chat HTTP status {response.status}")
                while time.monotonic()-start < timeout:
                    line = response.readline(LINE_LIMIT+1)
                    if not line:
                        break
                    if len(line) > LINE_LIMIT:
                        raise ValueError("oversized SSE line")
                    if not line.startswith(b"data: "):
                        continue
                    raw = line[6:].strip()
                    if raw == b"[DONE]":
                        done = True
                        break
                    event = json.loads(raw)
                    if event.get("error"):
                        raise RuntimeError("chat server reported an error")
                    choices = event.get("choices", [])
                    if any(c.get("finish_reason") is not None for c in choices):
                        finish = True
                    visible = any(any(c.get("delta", {}).get(k)
                                      for k in ("content", "reasoning_content", "tool_calls"))
                                  for c in choices)
                    usage = event.get("usage") or usage
                    timings = event.get("timings") or timings
                    size += len(raw)+1
                    if size > OUTPUT_LIMIT:
                        raise ValueError("chat result exceeds limit")
                    # The caller can tail this private file before completion.
                    f.write(raw+b"\n")
                    if visible and first is None:
                        first = (time.monotonic()-start)*1000
                if not done or not finish or first is None:
                    raise RuntimeError("incomplete chat stream")
            # Complete-file publication; never overwrite an existing result.
            os.link(partial, out)
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, previous)
            conn.close()
            partial.unlink(missing_ok=True)
        # Whitelist numeric fields. A server must not smuggle chat content
        # through an arbitrary object into the persistent broker logs.
        def counters(obj, keys):
            return {k: obj[k] for k in keys if isinstance(obj, dict)
                    and type(obj.get(k)) in (int, float)}
        return {"ttft_ms": first, "request_wall_ms": (time.monotonic()-start)*1000,
                "startup_ms": self.startup_ms,
                "usage": counters(usage, ("prompt_tokens", "completion_tokens", "total_tokens")),
                "timings": counters(timings, ("cache_n", "prompt_n", "prompt_ms",
                    "prompt_per_second", "predicted_n", "predicted_ms", "predicted_per_second"))}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--startup-timeout", type=int, default=180)
    p.add_argument("server", nargs=argparse.REMAINDER)
    a = p.parse_args()
    if not 1 <= a.startup_timeout <= 1800:
        p.error("invalid startup timeout")
    argv = a.server[1:] if a.server[:1] == ["--"] else a.server
    mailbox = Mailbox()
    first = mailbox.next(0)
    if first is None:
        raise RuntimeError("missing first request")

    def stop(signum, frame):
        raise SystemExit(128+signum)

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    server = Server(argv, mailbox.root, a.startup_timeout)
    try:
        for i in range(mailbox.capacity):
            payload = first if i == 0 else mailbox.next(i)
            if payload is None:
                break
            metrics = server.chat(payload)
            mailbox.complete(i)
            print(json.dumps({"request_index": i, **metrics}), flush=True)
    finally:
        server.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        # Do not echo input, output paths, or response bodies on failure.
        print("llama-session: "+type(e).__name__, file=__import__("sys").stderr)
        raise SystemExit(1)

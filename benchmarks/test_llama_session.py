"""Exercise the resident LLM transport without loading a model."""
import http.server
import json
import os
from pathlib import Path
import socketserver
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]/"adapters"))
from llama_session import Mailbox, Server, atomic_json, bounded_json


def fake_server():
    path = sys.argv[sys.argv.index("--host")+1]
    class Handler(http.server.BaseHTTPRequestHandler):
        def address_string(self):
            return "unix"
        def log_message(self, *args):
            pass
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"status":"ok"}')
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            mode = body.get("fixture_mode")
            self.send_response(200)
            self.end_headers()
            if mode == "timeout":
                time.sleep(3)
                return
            def event(data):
                self.wfile.write(b"data: "+json.dumps(data).encode()+b"\n\n")
                self.wfile.flush()
            event({"choices":[{"delta":{"content":"hello"}}]})
            if mode == "error":
                event({"error":{"message":"private request content"}})
                return
            if mode == "incomplete":
                return
            event({"choices":[{"delta":{},"finish_reason":"stop"}],
                   "timings":{"cache_n":17,"prompt_n":2,"private":"do not log"},
                   "usage":{"prompt_tokens":19,"completion_tokens":1}})
            self.wfile.write(b"data: [DONE]\n\n")
    with socketserver.UnixStreamServer(path, Handler) as server:
        server.serve_forever()


class AdapterTests(unittest.TestCase):
    def test_mailbox_uses_private_directory_and_index(self):
        with tempfile.TemporaryDirectory(dir="/tmp") as tmp:
            root=Path(tmp)
            with patch.dict(os.environ, AI_RUNTIME_SESSION_DIR=str(root),
                            AI_RUNTIME_REQUEST_REPORT=str(root/"request-progress.json"),
                            AI_RUNTIME_SESSION_CAPACITY="4", AI_RUNTIME_SESSION_IDLE_MS="1000"):
                box=Mailbox()
                atomic_json(root/"session-request.json", {"index":0,"payload":{"input":"x"}})
                self.assertEqual(box.next(0),{"input":"x"})
                self.assertFalse((root/"session-request.json").exists())
                box.complete(0)
                report=bounded_json(root/"request-progress.json",8192)
                self.assertEqual(report["completed"][0]["index"],0)
                self.assertEqual((root/"request-progress.json").stat().st_mode & 0o777,0o600)
                atomic_json(root/"session-request.json", {"index":2,"payload":{}})
                with self.assertRaises(ValueError):
                    box.next(1)
                atomic_json(root/"session-close.json", {"close":True})
                self.assertIsNone(box.next(1))

    def test_stream_publication_deadline_and_failure(self):
        with tempfile.TemporaryDirectory(dir="/tmp") as tmp:
            root=Path(tmp)
            server=Server([sys.executable,str(Path(__file__).resolve()),"--fake-server"],root,5)
            try:
                inp=root/"request.json"
                out=root/"output.jsonl"
                payload={"input":str(inp),"output":str(out),"timeout_seconds":1}
                for mode, exc in [("error",RuntimeError),("incomplete",RuntimeError),("timeout",TimeoutError)]:
                    inp.write_text(json.dumps({"messages":[],"stream":True,"fixture_mode":mode}))
                    with self.assertRaises(exc):
                        server.chat(payload)
                    self.assertFalse(out.exists())
                    self.assertFalse(out.with_name(out.name+".partial").exists())
                    # Timeout occupies the fake server. Restart it before testing success.
                    if mode=="timeout":
                        server.close()
                        server=Server([sys.executable,str(Path(__file__).resolve()),"--fake-server"],root,5)
                inp.write_text(json.dumps({"messages":[],"stream":True}))
                metrics=server.chat(payload)
                self.assertEqual(metrics["timings"],{"cache_n":17,"prompt_n":2})
                self.assertGreaterEqual(metrics["ttft_ms"],0)
                self.assertEqual(json.loads(out.read_text().splitlines()[0])["choices"][0]["delta"]["content"],"hello")
                self.assertEqual(out.stat().st_mode & 0o777,0o600)
                with self.assertRaises(ValueError):
                    server.chat(payload)
                self.assertFalse(out.with_name(out.name+".partial").exists())
                self.assertEqual(json.loads(out.read_text().splitlines()[0])["choices"][0]["delta"]["content"],"hello")
            finally:
                server.close()
            self.assertIsNotNone(server.proc.poll())
            self.assertFalse((root/"llama.sock").exists())

    def test_oversize_and_fifo_rejected(self):
        with tempfile.TemporaryDirectory(dir="/tmp") as tmp:
            path=Path(tmp)/"input"
            path.write_bytes(b"x"*32)
            with self.assertRaises(ValueError):
                bounded_json(path,16)
            path.unlink()
            os.mkfifo(path)
            with self.assertRaises(ValueError):
                bounded_json(path,16)


if __name__=="__main__":
    if "--fake-server" in sys.argv:
        fake_server()
    else:
        unittest.main()

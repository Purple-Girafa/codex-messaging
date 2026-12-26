import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import threading
from websockets.sync.server import unix_serve
import unittest

from plugins.nats.bridge import NOTICE


class StdioBridgeTest(unittest.TestCase):
    def test_incoming_notification_is_queued_and_read_through_mcp(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory) / ".codex-nats/fleet"
            state.mkdir(mode=0o700, parents=True)
            cfg = state / "config.json"
            cfg.write_text(
                json.dumps(
                    dict(
                        hub=True,
                        agent_name="agent-a",
                        authentik_username="agent-a",
                        auth="authentik",
                        e2e=dict(enabled=True),
                    )
                )
            )
            cfg.chmod(0o600)
            peers_file = Path(directory) / "peers.json"
            peers_file.write_text(json.dumps({"peers": ["peer-a"]}))
            endpoint = str(Path(directory) / "c.sock")
            ready = threading.Event()

            def serve(conn):
                for line in conn:
                    msg = json.loads(line)
                    if "id" not in msg:
                        continue
                    result = {}
                    if msg["method"] == "thread/loaded/list":
                        result = {"data": ["11111111-1111-1111-1111-111111111111"]}
                    if msg["method"] == "mcpServerStatus/list":
                        if not ready.wait(6):
                            return
                        result = {"data": [{"name": "nats", "toolListMeta": catalog}]}
                    conn.send(json.dumps({"id": msg["id"], "result": result}))

            server = unix_serve(serve, endpoint)
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.addCleanup(server.shutdown)
            wire = Path(directory) / "bun"
            wire.write_text(
                f"#!{sys.executable}\n"
                "import sys, json, os\n"
                "assert sys.argv[1:] == ['codex-server.ts']\n"
                "open('wire.pid','w').write(str(os.getpid()))\n"
                "for line in sys.stdin:\n"
                "    req = json.loads(line)\n"
                "    print(json.dumps({'jsonrpc':'2.0','method':'notifications/claude/channel',"
                "'params':{'meta':{'subject':'agents.peer-a.dm.agent-a.test','msg_id':'test-id','ts':'now','from_path':'host-a/main'},"
                "'content':'fixture'}}), flush=True)\n"
                "    print(json.dumps({'jsonrpc':'2.0','id':req['id'],"
                "'result':{'tools':[]}}), flush=True)\n"
            )
            wire.chmod(0o700)
            queue_receipt = Path(directory) / "queue.json"
            codex = Path(directory) / "codex"
            codex.write_text(
                f"#!{sys.executable}\nimport sys, json, pathlib\n"
                f"attempts=pathlib.Path({str(Path(directory) / 'attempts')!r})\n"
                "with attempts.open('a') as f: f.write('1')\n"
                "if len(attempts.read_text()) == 1: sys.exit(1)\n"
                f"with open({str(queue_receipt)!r}, 'w') as f: json.dump(sys.argv[1:], f)\n"
            )
            codex.chmod(0o700)

            env = dict(
                os.environ,
                PATH=directory + os.pathsep + os.environ["PATH"],
                HOME=directory,
                NATS_STATE_DIR=str(state),
                CODEX_NATS_AGENT="agent-a",
                CODEX_NATS_PEERS_FILE=str(peers_file),
                CODEX_NATS_SOCKET=endpoint,
                CODEX_NATS_WIRE=directory,
            )
            request = [
                {"id": 1, "method": "tools/list"},
                {
                    "id": 4,
                    "method": "tools/call",
                    "params": {
                        "name": "codex_nats_inbox",
                        "_meta": {"threadId": "22222222-2222-2222-2222-222222222222"},
                    },
                },
                {
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": "codex_nats_inbox",
                        "_meta": {"threadId": "11111111-1111-1111-1111-111111111111"},
                    },
                },
            ]
            with subprocess.Popen(
                [sys.executable, "plugins/nats/bridge.py"],
                env=env,
                stdin=-1,
                stdout=-1,
                stderr=-1,
                text=True,
            ) as child:
                try:
                    child.stdin.write(
                        json.dumps(
                            {
                                "jsonrpc": "2.0",
                                "method": "tools/call",
                                "params": {"name": "codex_nats_inbox"},
                            }
                        )
                        + "\n"
                    )
                    for req in request:
                        child.stdin.write(json.dumps({"jsonrpc": "2.0", **req}) + "\n")
                        child.stdin.flush()
                        result = json.loads(child.stdout.readline())["result"]
                        if req["id"] == 1:
                            self.assertEqual(
                                result["tools"][0]["name"], "codex_nats_inbox"
                            )
                            time.sleep(2.2)
                            self.assertFalse((Path(directory) / "attempts").exists())
                            catalog = result["_meta"]
                            ready.set()
                            deadline = time.monotonic() + 8
                            while (
                                not queue_receipt.exists()
                                and time.monotonic() < deadline
                            ):
                                time.sleep(0.05)
                            invocation = json.loads(queue_receipt.read_text())
                            self.assertEqual(
                                invocation[:6],
                                [
                                    "queue",
                                    "--remote",
                                    "unix://" + endpoint,
                                    "--thread",
                                    "11111111-1111-1111-1111-111111111111",
                                    "--message",
                                ],
                            )
                            self.assertEqual(invocation[6], NOTICE)
                            time.sleep(2.2)
                            self.assertEqual(
                                (Path(directory) / "attempts").read_text(), "11"
                            )

                        elif req["id"] == 4:
                            self.assertTrue(result["isError"])
                        else:
                            self.assertEqual(
                                json.loads(result["content"][0]["text"])[0]["content"],
                                "fixture",
                            )
                            self.assertEqual(
                                json.loads(result["content"][0]["text"])[0]["meta"],
                                {
                                    "msg_id": "test-id",
                                    "ts": "now",
                                    "from_path": "host-a/main",
                                },
                            )
                    time.sleep(2.2)
                    self.assertEqual((Path(directory) / "attempts").read_text(), "11")
                    wire_pid = int((Path(directory) / "wire.pid").read_text())
                    child.terminate()
                    child.wait(timeout=5)
                    with self.assertRaises(ProcessLookupError):
                        os.kill(wire_pid, 0)
                finally:
                    child.stdin.close()
                    child.wait(timeout=5)

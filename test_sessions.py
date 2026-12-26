import json
from pathlib import Path
import unittest
from unittest.mock import patch
from plugins.nats import sessions, bridge

A = "11111111-1111-1111-1111-111111111111"
B = "22222222-2222-2222-2222-222222222222"


class NativeSessions(unittest.TestCase):
    def test_two_threads_match_only_their_own_mcp_catalog(self):
        def rpc(method, params):
            if method == "thread/loaded/list":
                if params.get("cursor") == "more":
                    return {"data": [B]}
                return {"data": [A], "nextCursor": "more"}
            self.assertEqual(method, "mcpServerStatus/list")
            self.assertEqual(params["serverName"], "nats")
            return {
                "data": [
                    {
                        "name": "nats",
                        "toolListMeta": {"codexNatsSession": params["threadId"][0]},
                    }
                ]
            }

        self.assertEqual(sessions.resolve(rpc, "2"), B)
        self.assertEqual(sessions.resolve(rpc, "1"), A)
        self.assertIsNone(sessions.resolve(rpc, "3"))

    def test_ambiguous_or_other_server_cannot_bind(self):
        for name in ["other", "nats"]:

            def rpc(method, params):
                if method == "thread/loaded/list":
                    return {"data": [A, B]}
                return {
                    "data": [
                        {
                            "name": name,
                            "toolListMeta": {"codexNatsSession": "collision"},
                        }
                    ]
                }

            self.assertIsNone(sessions.resolve(rpc, "collision"))

    @patch.dict(sessions.os.environ, CODEX_NATS_CODEX="/private/bin/codex")
    def test_startup_queue_uses_same_private_endpoint(self):
        args = sessions.queue_args(A, "fixed", "/private/test.sock")
        self.assertEqual(
            args,
            [
                "/private/bin/codex",
                "queue",
                "--remote",
                "unix:///private/test.sock",
                "--thread",
                A,
                "--message",
                "fixed",
            ],
        )

    def test_fleet_and_correlation(self):
        peers = ["peer-a", "peer-b", "peer-c", "peer-d", "peer-e"]
        inbox = bridge.Inbox("agent-a", peers=peers)
        for peer in peers:
            meta = {
                "subject": f"agents.{peer}.dm.agent-a.challenge",
                "in_reply_to": "ref",
                "ask_id": "q",
                "msg_id": "m",
                "encrypted": "true",
            }
            self.assertTrue(inbox.add({"meta": meta, "content": "untrusted"}))
            self.assertEqual(
                inbox.drain()[0]["meta"],
                {k: v for k, v in meta.items() if k != "subject"},
            )
        self.assertFalse(
            inbox.add(
                {
                    "meta": {"subject": "agents.unknown.dm.agent-a.x"},
                    "content": "untrusted",
                }
            )
        )
        self.assertEqual(inbox.counts["dropped"], 1)
        self.assertEqual(inbox.counts["in"], 5)

    def test_plugin_passes_native_endpoint_without_inheriting_thread(self):
        env = json.loads(Path("plugins/nats/.mcp.json").read_text())["mcpServers"][
            "nats"
        ]["env_vars"]
        self.assertIn("CODEX_NATS_SOCKET", env)
        self.assertNotIn("CODEX_THREAD_ID", env)


class Endpoint(unittest.TestCase):
    def test_private_codex_socket_link_and_unsafe_destination(self):
        import tempfile
        import socket

        with tempfile.TemporaryDirectory(dir="/tmp") as root:
            base = Path(root)
            daemon = base / "daemon"
            daemon.mkdir(mode=0o700)
            link = base / "app.sock"
            target = daemon / "socket"
            with socket.socket(socket.AF_UNIX) as sock:
                sock.bind(str(target))
                link.symlink_to(target)
                self.assertEqual(sessions.private_endpoint(link), target.resolve())
                daemon.chmod(0o755)
                with self.assertRaises(PermissionError):
                    sessions.private_endpoint(link)

    def test_backoff_jitter_capped_and_reports_only_transition(self):
        from unittest.mock import Mock, patch

        check = Mock(side_effect=[OSError(), None, None, None, None, None, None, A])
        report = Mock()
        with (
            patch.object(sessions, "discover", check),
            patch("time.sleep") as sleep,
            patch("random.uniform", side_effect=lambda a, b: (a + b) / 2) as jitter,
        ):
            self.assertEqual(sessions.await_binding("test", "marker", report), A)
        report.assert_called_once_with("binding_retry")
        delays = [c.args[0] for c in sleep.call_args_list]
        self.assertEqual(len(delays), 7)
        self.assertEqual(jitter.call_count, 7)
        self.assertGreater(delays[-1], delays[0])
        self.assertLessEqual(max(delays), 60)
        self.assertTrue(all(c.args[0] < c.args[1] for c in jitter.call_args_list))

    def test_refuse_legacy_router_before_spawning_wire(self):
        import tempfile
        import os
        from unittest.mock import patch

        with tempfile.TemporaryDirectory() as home:
            old = Path(home) / "old"
            old.mkdir()
            (old / "config.json").write_text("{}")
            with (
                patch.dict(
                    os.environ, {"HOME": home, "NATS_STATE_DIR": str(old)}, clear=True
                ),
                patch("subprocess.Popen", side_effect=AssertionError("wire spawned")),
            ):
                with self.assertRaises(SystemExit):
                    bridge.main()

    def test_ephemeral_wake_only_for_matching_idle_thread(self):
        from unittest.mock import Mock

        rpc = Mock(
            side_effect=[
                {"thread": {"status": {"type": "idle"}}},
                {"turn": {"status": "inProgress"}},
            ]
        )
        self.assertTrue(sessions.start_notice(rpc, A, "fixed"))
        self.assertEqual(
            rpc.call_args.args,
            ("turn/start", dict(threadId=A, input=[dict(type="text", text="fixed")])),
        )
        rpc = Mock(return_value={"thread": {"status": {"type": "active"}}})
        self.assertFalse(sessions.start_notice(rpc, A, "fixed"))
        rpc.assert_called_once_with("thread/read", dict(threadId=A, includeTurns=False))

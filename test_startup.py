"""Each guard is exercised with every other startup check satisfied."""

import json
import os
from pathlib import Path
import socket
import tempfile
import unittest
from unittest.mock import patch

from plugins.nats import bridge


class Startup(unittest.TestCase):
    def setUp(self):
        root = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(root.cleanup)
        self.home = Path(root.name)
        self.state = self.home / ".codex-nats/fleet"
        self.state.mkdir(parents=True, mode=0o700)
        self.cfg = self.state / "config.json"
        self.socket = self.home / "c.sock"
        sock = socket.socket(socket.AF_UNIX)
        self.addCleanup(sock.close)
        sock.bind(str(self.socket))
        self.valid = dict(
            hub=True,
            auth="authentik",
            authentik_username="agent-a",
            agent_name="agent-a",
            e2e=dict(enabled=True),
        )
        self.cfg.write_text(json.dumps(self.valid))
        self.cfg.chmod(0o600)
        self.env = dict(
            HOME=str(self.home),
            CODEX_NATS_SOCKET=str(self.socket),
            CODEX_NATS_AGENT="agent-a",
            NATS_STATE_DIR=str(self.state),
        )

    def refused(self):
        with (
            patch.dict(os.environ, self.env, clear=True),
            patch("subprocess.Popen", side_effect=AssertionError("wire spawned")),
        ):
            with self.assertRaises(SystemExit):
                bridge.main()

    def test_each_identity_and_hub_guard_before_spawn(self):
        for delta in (
            dict(hub=False),
            dict(auth="static"),
            dict(authentik_username="other"),
            dict(agent_name="other"),
            dict(e2e=dict(enabled=False)),
            dict(e2e=["bad"]),
        ):
            with self.subTest(delta=delta):
                self.cfg.write_text(json.dumps(self.valid | delta))
                self.refused()

    def test_bad_modes_and_links(self):
        self.cfg.chmod(0o644)
        self.refused()
        self.cfg.chmod(0o600)
        self.state.chmod(0o755)
        self.refused()
        self.state.chmod(0o700)
        other = self.cfg.rename(self.state / "other")
        self.cfg.symlink_to(other)
        self.refused()

    def test_endpoint_and_state_separately(self):
        self.env["NATS_STATE_DIR"] = str(self.home / "legacy")
        self.refused()
        self.env["NATS_STATE_DIR"] = str(self.state)
        self.env["CODEX_NATS_SOCKET"] = str(self.cfg)
        self.refused()

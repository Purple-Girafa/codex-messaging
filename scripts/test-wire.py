"""Exercise the installer against an isolated pinned checkout in CI."""

import os
from pathlib import Path
import runpy
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

root = Path(os.environ["CODEX_NATS_WIRE"]).resolve()
generator = Path(__file__).with_name("extend-wire.py")


class Integration(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name)
        for name in (
            "server.ts",
            "hub-client.ts",
            "hub-server.ts",
            "hub-protocol.ts",
            "nats-ask.ts",
        ):
            if (root / name).exists():
                (self.out / name).write_bytes((root / name).read_bytes())

    def generate(self):
        return subprocess.run(
            [sys.executable, generator, self.out], capture_output=True, text=True
        )

    def test_bad_pin(self):
        for name in ("server.ts", "hub-client.ts", "nats-ask.ts"):
            path = self.out / name
            source = path.read_bytes()
            path.write_bytes(source + b" ")
            result = self.generate()
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("wire source mismatch", result.stderr)
            path.write_bytes(source)

    def test_symlink(self):
        target = self.out / "untouched"
        (self.out / "codex-server.ts").symlink_to(target)
        result = self.generate()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("unsafe output", result.stderr)
        self.assertFalse(target.exists())

    def test_gate_and_exact_replacements(self):
        saved = sys.argv
        try:
            sys.argv = [str(generator), str(self.out)]
            replace = runpy.run_path(str(generator))["replace"]
        finally:
            sys.argv = saved
        for source in ("none", "xx"):
            with self.assertRaisesRegex(SystemExit, "integration point missing"):
                replace(source, "x", "y")
        generated = (self.out / "codex-server.ts").read_text()
        gate = """case 'codex_nats_chunk': {
      if (!caller.clientId || !config.files_object_store) return errText('object transfer disabled')
      const file = transfers.add(caller.clientId, args)"""
        self.assertEqual(generated.count(gate), 1)
        self.assertEqual(generated, (root / "codex-server.ts").read_text())
        self.assertIn("} from './codex-asks'", generated)
        self.assertEqual(
            (self.out / "codex-asks.ts").read_bytes(),
            (root / "codex-asks.ts").read_bytes(),
        )


if __name__ == "__main__":
    unittest.main()

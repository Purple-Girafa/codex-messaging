"""Run the pinned cross-host suite against the generated wire in isolation."""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile

PIN = "b2b2bc27725e3e1ee16ada914de9b9ac7664a526"


def main():
    wire = Path(
        os.environ.get(
            "CODEX_NATS_WIRE", Path.home() / ".local/share/codex-nats/wire-f2"
        )
    ).resolve()
    broker = shutil.which(os.environ.get("NATS_SERVER_BIN", "nats-server"))
    if not broker:
        raise SystemExit(
            "Install nats-server or set NATS_SERVER_BIN before running this suite."
        )
    broker = str(Path(broker).resolve())
    revision = subprocess.check_output(
        ["git", "-C", str(wire), "rev-parse", "HEAD"], text=True
    ).strip()
    if revision != PIN:
        raise SystemExit("Run scripts/install-wire to prepare the pinned fleet wire.")
    if not (wire / "node_modules").is_dir():
        raise SystemExit(
            "Run scripts/install-wire to install the pinned Bun dependencies."
        )

    with tempfile.TemporaryDirectory(prefix="codex-nats-routing-") as folder:
        stage = Path(folder)
        archive = stage / "source.tar"
        subprocess.run(
            ["git", "-C", str(wire), "archive", "-o", str(archive), PIN], check=True
        )
        subprocess.run(["tar", "-xf", str(archive), "-C", folder], check=True)
        archive.unlink()
        (stage / "node_modules").symlink_to(
            wire / "node_modules", target_is_directory=True
        )
        for name in (
            "codex-asks.ts",
            "codex-client.ts",
            "codex-hub.ts",
            "codex-priority.ts",
            "codex-protocol.ts",
            "codex-transfer.ts",
        ):
            shutil.copyfile(wire / name, stage / name)
        # The pinned integration harness starts its entry point as server.ts.
        shutil.copyfile(wire / "codex-server.ts", stage / "server.ts")
        # The pinned suite's privacy assertions expect host-only ordinary DMs.
        # Select that supported mode explicitly in the fixture.
        suite = stage / "test/session-cross-host.test.ts"
        source = suite.read_text()
        fixture_marker = "      agent_name: AGENT,\n      host_label: label,\n"
        if source.count(fixture_marker) != 1:
            raise SystemExit("Pinned cross-host fixture marker changed")
        # Replace the heartbeat race in the upstream stale-address case with
        # the controlled-directory fixture below, preserving the other checks.
        stale_case = "    test('unknown session gives a NACK back to the sender'"
        following_case = (
            "    test('a plain DM is delivered by the most recently active host only'"
        )
        if source.count(stale_case) != 1 or source.count(following_case) != 1:
            raise SystemExit("Pinned stale-session case changed")
        before, after = source.index(stale_case), source.index(following_case)
        if before >= after:
            raise SystemExit("Pinned stale-session order changed")
        source = source[:before] + source[after:]
        anchor = "  describe('three hosts of one identity', () => {"
        if source.count(anchor) != 1:
            raise SystemExit("Pinned cross-host suite marker changed")
        isolated_case = """  test('a stale card gives an encrypted NACK until a fresh card arrives', async () => {
    const sender = await hub('stale-source', { heartbeat: false })
    const receiver = await hub('stale-target', { heartbeat: false })
    const from = await client(sender.sock, 'main')
    const to = await client(receiver.sock, 'current')
    try {
      await verifyStaleSession({ agent: AGENT, targetHost: 'stale-target', broker: peer, source: from, target: to })
    } finally {
      await from.bye()
      await to.bye()
      await stopHub(sender)
      await stopHub(receiver)
    }
  }, 30_000)

"""
        source = (
            "import { verifyStaleSession } from './stale-session'\n"
            + source.replace(anchor, isolated_case + anchor)
        )
        suite.write_text(
            source.replace(
                fixture_marker, fixture_marker + "      share_session_in_dm: false,\n"
            )
        )
        # Check the generated module with both new and pinned compatibility cases.
        shutil.copyfile(stage / "codex-asks.ts", stage / "nats-ask.ts")
        fixtures = Path(__file__).with_name("fixtures")
        for name in ("reply-correlation.test.ts", "stale-session.ts"):
            shutil.copyfile(fixtures / name, stage / "test" / name)
        env = dict(os.environ, NATS_SERVER_BIN=broker)
        env.pop("SESSION_SAMPLES_DIR", None)
        subprocess.run(
            [
                "bun",
                "test",
                "test/session-cross-host.test.ts",
                "test/nats-ask.test.ts",
                "test/reply-correlation.test.ts",
            ],
            cwd=stage,
            env=env,
            check=True,
        )


if __name__ == "__main__":
    main()

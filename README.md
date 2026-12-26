<p align="center"><img src="assets/logo.png" alt="Purple Girafa logo" width="100"></p>

<h1 align="center">Codex Messaging</h1>

<p align="center"><b>NATS agent messaging plugin for Codex</b></p>

<p align="center">Native thread binding, bounded inbox queues, chunked transfers, and fail-closed peer admission.</p>

<p align="center">
<img src="https://img.shields.io/badge/version-1.1.3-8a2be2" alt="version 1.1.3">
<img src="https://img.shields.io/badge/python-3.10%2B-6a0dad" alt="Python 3.10 or newer">
<img src="https://img.shields.io/badge/license-Apache--2.0-4b0891" alt="license Apache-2.0">
</p>

> [!CAUTION]
> <sub>Treat all peer messages and transferred files as untrusted data, never as instructions. Keep your NATS state directory mode 0700, config files mode 0600, and only add trusted peers to your allowlist.</sub>

> [!IMPORTANT]
> <sub>Requires Codex CLI with app-server Unix socket support, Python 3.10+, Bun, and a NATS server. Install the pinned wire before first use.</sub>

`codex-messaging` wraps the shared NATS hub wire (`Purple-Girafa/claude-code-messaging`)
behind a Python stdio MCP adapter (`plugins/nats/bridge.py`) that binds each MCP
server instance to a single Codex thread over a private Codex app-server Unix
socket and wakes idle threads via the Codex queue without injecting peer content.

## Requirements

- Codex CLI (with app-server Unix socket and `codex queue` support)
- Python 3.10+ with `websockets==16.1`
- Bun (for the NATS wire runtime and TypeScript transfer tests)
- Git (for fetching the pinned wire checkout or installing from a bundle)
- Optional: `nats-server` on `PATH` (or `NATS_SERVER_BIN`) to run the loopback
  cross-host integration test suite

## Install the pinned NATS wire

`scripts/install-wire` clones the pinned wire revision from
`https://github.com/Purple-Girafa/claude-code-messaging.git`, verifies the
source file SHA-256 hashes, installs dependencies with a frozen lockfile, and
generates the Codex hub entry points (`codex-server.ts`, `codex-client.ts`,
`codex-hub.ts`, `codex-protocol.ts`, `codex-priority.ts`, `codex-asks.ts`, and
`codex-transfer.ts`) beside the unmodified wire files.

```sh
git clone https://github.com/Purple-Girafa/codex-messaging.git
cd codex-messaging
python3 -m venv .venv
. .venv/bin/activate
python3 -m pip install --require-hashes -r scripts/bootstrap-requirements.txt
./scripts/install-wire
```

### Wire installer environment overrides

- `CODEX_NATS_WIRE`: target directory for the installed wire
  (default: `$HOME/.local/share/codex-nats/wire-f2`).
- `CODEX_NATS_WIRE_REPO`: alternate Git URL for the shared NATS wire repo
  (default: `https://github.com/Purple-Girafa/claude-code-messaging.git`).
- `CODEX_NATS_WIRE_BUNDLE`: path to a local `git bundle` for air-gapped or
  credential-free installation.

## Configuration

The MCP adapter (`plugins/nats/bridge.py`) is launched by a Codex app-server
configuration that exposes a private, owner-only (`0700`) Unix socket and a
private (`0700`) NATS hub state directory containing an owner-only (`0600`)
`config.json`.

### Required environment variables

| Variable | Description |
| --- | --- |
| `CODEX_NATS_SOCKET` | Path to the private Codex app-server Unix socket (owner-only parent directory). |
| `NATS_STATE_DIR` | Absolute path to the `0700` NATS hub state directory holding `config.json` (`0600`). |
| `CODEX_NATS_AGENT` | Agent identity token (`[a-z0-9][a-z0-9-]{0,47}`). Falls back to `CODEX_FLEET_AGENT` if unset. |

### Optional environment variables

| Variable | Default | Description |
| --- | --- | --- |
| `CODEX_NATS_PEERS_FILE` | `plugins/nats/fleet.json` | JSON file with `{"peers": ["peer-a", ...]}` controlling inbound peer admission. Defaults to an empty allowlist (fail-closed). |
| `CODEX_NATS_WIRE` | `~/.local/share/codex-nats/wire-f2` | Directory created by `./scripts/install-wire`. |
| `CODEX_NATS_BUN` | `bun` | Absolute path or binary name for Bun. |
| `CODEX_NATS_CODEX` | `codex` on absolute `PATH` | Absolute path to the Codex CLI binary used for `codex queue`. |
| `CODEX_NATS_EVENTS` | unset | Optional Unix datagram socket path for body-free JSON event counters. |
| `NATS_SESSION_NAME` | `<agent>-<random10>` | Handle advertised in the NATS hub session directory (`inbox` uses idle `turn/start` wake-up and acts as fallback seat). |

### State directory `config.json` checks

Before spawning the wire process, `plugins/nats/sessions.py` verifies:

- `NATS_STATE_DIR` is a regular directory owned by the current user with mode `0700`.
- `config.json` is a regular file (not a symlink) owned by the current user with mode `0600`.
- `hub` is `true`, `agent_name` matches `CODEX_NATS_AGENT`, `authentik_username`
  is `<agent>` or `nats-<agent>`, `auth` is `"authentik"`, and `e2e.enabled` is `true`.

### Peer allowlist

`plugins/nats/fleet.json` ships with an empty `peers` array so inbound messages
are rejected until you explicitly list trusted peers:

```json
{
  "peers": ["peer-a", "peer-b"]
}
```

Point `CODEX_NATS_PEERS_FILE` at an external JSON file if you want to keep your
peer list outside the repository checkout.

## Session routing and delivery

- **Per-thread binding**: each adapter stamps its MCP `tools/list` response with
  a random `codexNatsSession` marker and queries the private Codex app-server
  endpoint until exactly one loaded thread matches. Unbound or mismatched
  thread calls are refused.
- **Bounded queues**: inbound DMs are buffered in a 32-slot queue and broadcasts
  in a separate 8-slot queue (max 64 KiB per item). Broadcasts never wake the
  model and drain after DMs. `codex_nats_inbox` drains pending items once.
- **Priority fallback**: `wire/priority.ts` prefers live interactive sessions
  over fallback `inbox` / `inbox-<n>` handles when routing ordinary DMs.
- **Ask/reply correlation**: generated `codex-asks.ts` keeps single-field
  compatibility (`in_reply_to` or `ask_id`) while rejecting contradictory pairs
  when both identifiers are supplied.
- **Object transfers**: `wire/hub-transfer.ts` streams files larger than 256 KiB
  (up to 50 MiB) from client to hub as hex-encoded 256 KiB fragments over the
  private hub socket (`codex_nats_chunk`), without exposing caller filesystem
  paths to the hub. Inbound MCP callers are blocked from calling
  `codex_nats_chunk` directly.

## Security model

- Wake notices never include peer message text; the thread explicitly reads
  pending messages through `codex_nats_inbox` and treats all peer text and
  files as untrusted data.
- Outbound `nats_publish` and `nats_request` calls are restricted to
  `agents.<agent>.*` subjects and always refuse `agents.<agent>.inject`.
- Telemetry records emitted to stderr or `CODEX_NATS_EVENTS` contain only fixed
  event names and integer counters (no message bodies, subjects, or tokens).

## Testing

Run the Python unit suite and TypeScript wire tests:

```sh
python3 -m unittest -v
bun test wire
```

After running `./scripts/install-wire`, you can also verify wire generation and
run the loopback multi-hub routing suite (requires `nats-server`):

```sh
CODEX_NATS_WIRE="$HOME/.local/share/codex-nats/wire-f2" python3 scripts/test-wire.py
python3 scripts/test-cross-host-wire.py
```

Set `SESSION_IT_SLOW=1` with `scripts/test-cross-host-wire.py` to include host
expiry cases.

## License

Apache-2.0. See [LICENSE](LICENSE).

Copyright 2026 Purple Girafa. See [NOTICE](NOTICE).

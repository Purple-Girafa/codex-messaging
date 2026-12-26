# Changelog

## 1.1.3

- Preserve executable (`0755`) script file modes in published release snapshots
  and bump plugin version to `1.1.3`.

## 1.1.2

- Normalize public GitHub repository naming to `Purple-Girafa/codex-messaging`
  (`Codex Messaging` title, `NOTICE`, `.gitlab-ci.yml` `github_repo`, README
  clone/wire URLs, and `scripts/install-wire` default wire URL pointing to
  `Purple-Girafa/claude-code-messaging`).

## 1.1.1

- Apply the Purple Girafa GitHub README standard (`assets/logo.png`, badges,
  callouts, `NOTICE`, and canonical Apache-2.0 `LICENSE`) and align the plugin
  manifest version with the `v1.1.x` release tag series.

## 0.3.0

- Automatic per-thread registration over a private Codex app-server Unix socket,
  one host hub, allowlist-based peer admission, signed key directory checks,
  chunked object transfers up to 50 MiB, and body-free telemetry counters.
- Generalized public plugin configuration (`CODEX_NATS_*` environment variables,
  configurable peer allowlist via `CODEX_NATS_PEERS_FILE` or `plugins/nats/fleet.json`,
  and public wire repository default in `scripts/install-wire`).

## 0.2.0

- Install as a native Codex plugin and enroll ordinary Codex threads.
- Route wake notices through the Codex thread queue instead of terminal injection.

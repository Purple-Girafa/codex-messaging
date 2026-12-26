"""Match a private Codex app-server thread to its own MCP transport."""

import json
import os
from pathlib import Path
import re
import shutil
import stat
import itertools

UUID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")


def pages(rpc, method, **params):
    seen = set()
    while True:
        result = rpc(method, params)
        yield from result["data"]
        cursor = result.get("nextCursor")
        if not cursor:
            return
        if cursor in seen:
            raise ValueError("repeated native cursor")
        seen.add(cursor)
        params["cursor"] = cursor


def resolve(rpc, marker):
    matches = set()
    for tid in pages(rpc, "thread/loaded/list"):
        if not isinstance(tid, str) or not UUID.fullmatch(tid):
            continue
        for server in pages(
            rpc,
            "mcpServerStatus/list",
            threadId=tid,
            serverName="nats",
            detail="toolsAndAuthOnly",
        ):
            meta = server.get("toolListMeta") or {}
            if server["name"] == "nats" and meta.get("codexNatsSession") == marker:
                matches.add(tid)
    return matches.pop() if len(matches) == 1 else None


def private_endpoint(path):
    link = Path(path)
    target = link.resolve(strict=True)
    for parent in (link.parent, target.parent):
        directory = parent.lstat()
        if (
            not stat.S_ISDIR(directory.st_mode)
            or directory.st_mode & 0o077
            or directory.st_uid != os.getuid()
        ):
            raise PermissionError("unsafe native directory")
    endpoint = target.lstat()
    if (
        not stat.S_ISSOCK(endpoint.st_mode)
        or endpoint.st_uid != os.getuid()
        or link.lstat().st_uid != os.getuid()
    ):
        raise PermissionError("unsafe native endpoint")
    return target


def native(path, action):
    from websockets.sync.client import unix_connect

    path = str(private_endpoint(path))
    with unix_connect(path, proxy=None, open_timeout=3, close_timeout=1) as conn:
        ids = itertools.count(1)

        def rpc(method, params):
            seq = next(ids)
            conn.send(json.dumps(dict(id=seq, method=method, params=params)))
            while True:
                reply = json.loads(conn.recv(timeout=5))
                if "method" not in reply and reply.get("id") == seq:
                    return reply["result"]

        rpc("initialize", {"clientInfo": {"name": "codex_nats", "version": "1"}})
        conn.send('{"method":"initialized"}')
        return action(rpc)


def discover(path, marker):
    return native(path, lambda rpc: resolve(rpc, marker))


def start_notice(rpc, thread, notice):
    state = rpc("thread/read", dict(threadId=thread, includeTurns=False))
    if state["thread"]["status"]["type"] != "idle":
        return False
    result = rpc(
        "turn/start", dict(threadId=thread, input=[dict(type="text", text=notice)])
    )
    return result["turn"]["status"] in ("inProgress", "completed")


def wake_inbox(path, thread, notice):
    try:
        return native(path, lambda rpc: start_notice(rpc, thread, notice))
    except Exception:
        return False


def queue_args(thread, notice, path):
    remote = ["--remote", "unix://" + path] if path else []
    codex = os.environ.get("CODEX_NATS_CODEX", "")
    if not os.path.isabs(codex):
        # Standalone plugin installations have no launcher exports.
        entries = os.get_exec_path()
        path = os.pathsep.join(p for p in entries if os.path.isabs(p))
        codex = shutil.which("codex", path=path)
        if not codex:
            raise FileNotFoundError("Missing executable codex")
    return [codex, "queue", *remote, "--thread", thread, "--message", notice]


def check_state(state, agent):
    if not isinstance(agent, str) or not agent:
        raise ValueError("missing agent name")
    usernames = (agent, f"nats-{agent}")
    config = state / "config.json"
    for p, kind, mode in [(state, stat.S_ISDIR, 0o700), (config, stat.S_ISREG, 0o600)]:
        info = p.lstat()
        if (
            not kind(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != mode
        ):
            raise PermissionError("unsafe state file")
    data = json.loads(config.read_text())
    if (
        not isinstance(data, dict)
        or data.get("hub") is not True
        or data.get("agent_name") != agent
        or data.get("authentik_username") not in usernames
        or data.get("auth") != "authentik"
        or not isinstance(data.get("e2e"), dict)
        or data["e2e"].get("enabled") is not True
    ):
        raise ValueError("invalid hub configuration")


def await_binding(endpoint, marker, report):
    import time
    import random

    delay = 2
    while True:
        try:
            candidate = discover(endpoint, marker)
        except Exception:
            candidate = None
        if candidate:
            return candidate
        if delay == 2:
            report("binding_retry")
        time.sleep(random.uniform(delay / 2, delay))
        delay = min(60, delay * 2)


def steer(rpc, folder, thread, notice):
    if not UUID.fullmatch(thread):
        return False
    active = folder / ("turn-" + thread)
    if not active.is_file():
        return False
    turn = active.read_text()
    if not UUID.fullmatch(turn):
        return False
    answer = rpc(
        "turn/steer",
        dict(
            threadId=thread, expectedTurnId=turn, input=[dict(type="text", text=notice)]
        ),
    )
    return answer.get("turnId") == turn


def wake_exec(path, thread, notice):
    try:
        return native(path, lambda rpc: steer(rpc, Path(path).parent, thread, notice))
    except Exception as exc:
        import sys

        print("Headless notice failed", type(exc).__name__, file=sys.stderr)
        return False

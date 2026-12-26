"""Generate Codex NATS hub entry points beside an unmodified, pinned wire checkout."""

import hashlib
from pathlib import Path
import sys

root = Path(sys.argv[1])
source = Path(__file__).resolve().parent.parent / "wire"


def verified(name, sha):
    data = (root / name).read_bytes()
    if hashlib.sha256(data).hexdigest() != sha:
        raise SystemExit("wire source mismatch")
    return data.decode()


def replace(text, old, new):
    if text.count(old) != 1:
        raise SystemExit("wire integration point missing")
    return text.replace(old, new)


client = verified(
    "hub-client.ts", "9054dfbc28fdd8458b6158ae83edfc2d3feecc016240162bf27688a9b4b537eb"
)
server = verified(
    "server.ts", "8e6bf24943c7e7fae3af05ba32915a11c1326140a01bd26189ee6e448eb21c35"
)
client = (
    """import {checkSendPath,readFileBytes,parseObjectStoreConfig} from './file-transfer'
import {forward,limit,chunk} from './codex-transfer'
"""
    + client
)
client = replace(
    client, "const built = buildFrameFromPath(args.path, {", "const roots = {"
)
client = replace(
    client,
    """        })
        if (!built.ok) {""",
    """        }
        if (parseObjectStoreConfig((rawCfg as {files?: unknown}).files)) {
          const checked = checkSendPath(args.path, roots, limit)
          if (checked.ok && checked.stat.size > chunk) {
            const read = readFileBytes(checked, limit)
            if (!read.ok) throw new Error('file refused: ' + read.reason)
            return await forward((n,a) => session.call(n,a), args, read) as never
          }
        }
        const built = buildFrameFromPath(args.path, roots)
        if (!built.ok) {""",
)
server = """import {Transfer} from './codex-transfer'
const transfers = new Transfer()
""" + replace(server, "import('./hub-client')", "import('./codex-client')")
server = replace(
    server,
    "    checked: Parameters<typeof readFileBytes>[0],",
    "    checked: Parameters<typeof readFileBytes>[0] | {name: string; bytes: Buffer},",
)
server = replace(
    server,
    "const read = readFileBytes(checked, OBJECT_MAX_BYTES)",
    "const read = 'bytes' in checked ? {ok: true as const, ...checked} : readFileBytes(checked, OBJECT_MAX_BYTES)",
)
server = replace(
    server,
    "    case 'nats_send_file': {",
    """    case 'codex_nats_chunk': {
      if (!caller.clientId || !config.files_object_store) return errText('object transfer disabled')
      const file = transfers.add(caller.clientId, args)
      if (!file) return Object.assign({content: []}, {more: true})
      const parsed = parseSendFileArgs(args, config.agent_name)
      if (!parsed.ok) return errText(parsed.error)
      return sendObjectFile(parsed.value, file, caller)
    }
    case 'nats_send_file': {""",
)
server = replace(
    server,
    "asks.cancelClient(clientId)",
    "transfers.leave(clientId)\n      asks.cancelClient(clientId)",
)
# Keep one-field replies compatible with older peers, but never let one
# correct identifier override a contradictory second identifier.
asks = verified(
    "nats-ask.ts", "7966106dfa053c7f41bab1e4370e636b626eb21345b03af720b8228848e9944f"
)
asks = replace(
    asks,
    "    if (!inReplyTo && !askId) return false",
    """    if (!inReplyTo && !askId) return false
    if ((body.in_reply_to != null && !inReplyTo) || (body.ask_id != null && !askId)) return false""",
)
asks = replace(
    asks,
    "        if (p.toPath === undefined || p.peer !== peer || p.msgId !== inReplyTo) continue",
    """        if (p.toPath === undefined || p.peer !== peer || p.msgId !== inReplyTo) continue
        if (askId && askId !== p.askId) continue""",
)
asks = replace(
    asks,
    "      if (!byMsg && !byAsk) continue",
    """      if (!byMsg && !byAsk) continue
      if ((inReplyTo && !byMsg) || (askId && !byAsk)) continue""",
)
server = replace(server, "} from './nats-ask'", "} from './codex-asks'")

for name, text in {
    "codex-transfer.ts": (source / "hub-transfer.ts").read_text(),
    "codex-asks.ts": asks,
    "codex-client.ts": client,
    "codex-server.ts": server,
}.items():
    path = root / name
    if path.is_symlink():
        raise SystemExit("unsafe output")
    path.write_text(text)

protocol = verified(
    "hub-protocol.ts",
    "27c2c48b043bc894c78f77d84a720ffcd33c14653e441bb9b9561e26da72030d",
)
hub = verified(
    "hub-server.ts", "ac402eb439d6e0521faf0bebf41e5040acc9f7d389ccbcb9b7d37440870c01d8"
)
protocol = "import {pick} from './codex-priority'\n" + replace(
    protocol,
    """    let best: ClientEntry | undefined
    for (const e of this.clients.values()) if (!best || e.seq < best.seq) best = e
    return best""",
    "    return pick(this.clients.values())",
)
for name, text in {
    "codex-priority.ts": (source / "priority.ts").read_text(),
    "codex-protocol.ts": protocol,
    "codex-hub.ts": replace(hub, "from './hub-protocol'", "from './codex-protocol'"),
    "codex-server.ts": replace(server, "from './hub-server'", "from './codex-hub'"),
}.items():
    path = root / name
    if path.is_symlink():
        raise SystemExit("unsafe output")
    path.write_text(text)

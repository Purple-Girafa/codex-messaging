// Private client-to-hub calls only. No file path ever goes to the hub.
import { randomBytes } from 'node:crypto'

export const chunk = 256 * 1024
export const limit = 50 * 1024 * 1024
type Args = Record<string, unknown>
type FileData = {name: string; bytes: Buffer}

export async function forward(
  call: (tool: string, args: Args) => Promise<unknown>, args: Args, file: FileData,
) {
  const id = randomBytes(16).toString('hex')
  const size = file.bytes.length
  for (let offset = 0; offset < size; offset += chunk) {
    const last = offset + chunk >= size
    const result = await call('codex_nats_chunk', {
      id, offset, size, name: file.name,
      data: file.bytes.subarray(offset, offset + chunk).toString('hex'),
      ...(last ? {peer: args.peer, text: args.text, topic: args.topic} : {}),
    })
    if (last) return result
    if ((result as {more?: boolean})?.more !== true) throw new Error('hub upload interrupted')
  }
}

type Pending = FileData & {client: string; id: string; offset: number; timer: number}

export class Transfer {
  private pending?: Pending
  constructor(private clock: {set(fn:()=>void, ms:number):number; clear(id:number):void} = {
    set: (fn,ms) => Number(setTimeout(fn,ms)),
    clear: id => clearTimeout(id),
  }) {}

  leave(client: string) {
    if (this.pending?.client === client) {
      this.clock.clear(this.pending.timer)
      this.pending = undefined
    }
  }

  add(client: string, args: Args): FileData | undefined {
    const {id, size, offset, name, data} = args
    if (typeof id !== 'string' || !/^[0-9a-f]{32}$/.test(id) ||
        typeof name !== 'string' || !/^[^/\\\x00-\x1f]{1,255}$/.test(name) ||
        typeof size !== 'number' || !Number.isInteger(size) || size <= chunk || size > limit ||
        typeof offset !== 'number' || !Number.isInteger(offset) || offset < 0 || offset >= size ||
        typeof data !== 'string' || data.length > 2 * chunk) {
      throw new Error('invalid upload')
    }
    // Private RPC only. Avoid platform-specific base64 conversions for large buffers.
    const bytes = Buffer.from(data, 'hex')
    if (bytes.length !== Math.min(chunk, size - offset) || bytes.toString('hex') !== data) {
      throw new Error('invalid fragment')
    }
    if (!this.pending && offset === 0) {
      this.pending = {id, name, client, offset, bytes: Buffer.alloc(size),
        timer: 0}
    }
    const p = this.pending
    if (!p || p.client !== client || p.id !== id || p.name !== name ||
        p.bytes.length !== size || offset !== p.offset) throw new Error('hub busy or upload interrupted')
    if (p.offset) this.clock.clear(p.timer)
    p.timer = this.clock.set(() => this.leave(client), 30000)
    bytes.copy(p.bytes, offset)
    p.offset += bytes.length
    if (p.offset === size) {
      this.leave(client)
      return {name, bytes: p.bytes}
    }
  }
}

/** Leave an unattended session as fallback when no interactive seat exists. */
export function pick<T extends {handle: string; seq: number}>(sessions: Iterable<T>): T | undefined {
  let best: T | undefined
  const rank = (entry: T) => /^inbox(-[0-9]+)?$/.test(entry.handle) ? 1 : 0
  for (const entry of sessions) {
    if (!best || rank(entry) < rank(best) ||
        (rank(entry) === rank(best) && entry.seq < best.seq)) best = entry
  }
  return best
}

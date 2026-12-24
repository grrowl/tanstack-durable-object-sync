// SsrSnapshotTransport — the server-rendering half of ADR-0011 D2.
//
// Implements the same structural `Transport` the WebSocket transport does, so
// `doCollectionOptions` runs unchanged inside a per-request DbClient on the
// worker: each subscribe is ONE snapshot read (rows + durable cursor), synthesized
// as onSnap*/onSnapEnd. No socket, no timers, no live deltas — render, dehydrate,
// throw away.
//
// The reader is injected as a plain function so this file carries no Cloudflare
// types; the author passes `(req) => stub.readSyncSnapshot(req, request)` (the
// SyncDurableObject RPC), closing over the same claims-bearing Request the WS
// upgrade gets — parseAttachment is the ONE auth gate for both paths.
//
// SSR is read-only: mutations during render are a design error, not a queue —
// they throw. Create one transport (and one options object) PER REQUEST; a
// module-scope instance would leak cursor state across requests (the upstream
// hooks offer no per-instance identity — see ADR-0011 "Context").

import { decode, encode } from "../wire/codec.ts"
import type { ClientFrame, ReadErrorCode } from "../wire/frames.ts"
import { ReadRejectedError, type SubHandler, type Transport } from "./transport.ts"

/** TanStack's expression IR arrives as class instances (Func/Ref/Value), which
 *  structured clone — and therefore DO RPC — rejects. The wire tagged-value
 *  codec already flattens them to plain data preserving bigint/Date/±Inf, so a
 *  round-trip gives the reader a clone-safe request (same shape the WS frames
 *  carry). */
function plain(v: unknown): unknown {
  return v === undefined ? undefined : decode(encode(v))
}

export class SsrReadOnlyError extends Error {
  constructor(operation: string) {
    super(
      `${operation} during SSR: the snapshot transport is read-only. ` +
        `Mutations belong on the live client after hydration.`,
    )
    this.name = "SsrReadOnlyError"
  }
}

/** One snapshot read — rows plus the durable high-water cursor at one position, or
 *  why it could not be served. */
export type SnapshotRead = (req: {
  collection: string
  where?: unknown
  orderBy?: unknown
  limit?: number
}) => Promise<{ rows: Array<Record<string, unknown>>; cursor: string } | { error: ReadErrorCode }>

export class SsrSnapshotTransport<Api = unknown> implements Transport<Api> {
  /** phantom — carries `Api` so `doCollectionOptions` infers the collection set
   *  from the SSR transport exactly as it does from `WebSocketTransport<Api>`. */
  declare readonly __api?: Api
  /** MIN across reads — multiple subsets read at different positions can only
   *  safely resume from the EARLIEST one (replay is idempotent; skipping is
   *  not). Null until the first read. */
  private cursor: bigint | null = null

  /** `timeoutMs` bounds each read, like the socket's. Default 10 000. */
  constructor(private readonly opts: { read: SnapshotRead; timeoutMs?: number }) {}

  /** Lowest position across this render's reads (stringified bigint). */
  get appliedCursor(): string {
    return String(this.cursor ?? 0n)
  }

  /** True after ANY read — a read that returned cursor 0 (a DO with no
   *  history) is a REAL "no resume point" claim and must dehydrate as such;
   *  only a transport that never read holds no claim. */
  get hasPosition(): boolean {
    return this.cursor !== null
  }

  subscribe(
    _subId: string,
    collection: string,
    handler: SubHandler,
    where?: unknown,
    orderBy?: unknown,
    limit?: number,
    _since?: string,
  ): void {
    this.read(Date.now(), collection, where, orderBy, limit)
      .then((rows) => {
        // Key is derived by the adapter via getKey(row); snap keys are advisory.
        for (const row of rows) handler.onSnap(undefined, row)
        handler.onSnapEnd()
      })
      .catch((e) => handler.onError(e))
  }

  /** One snapshot read; its position joins the render's MIN cursor. */
  private async read(askedAt: number, collection: string, where: unknown, orderBy: unknown, limit?: number) {
    const { timeoutMs = 10_000 } = this.opts
    let timer: ReturnType<typeof setTimeout> | undefined
    const answer = await Promise.race([
      this.opts.read({ collection, where: plain(where), orderBy: plain(orderBy), limit }),
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`read of '${collection}' had no answer within ${timeoutMs} ms`)), askedAt + timeoutMs - Date.now())
      }),
    ]).finally(() => clearTimeout(timer))
    if ("error" in answer) throw new ReadRejectedError(answer.error)
    const { rows, cursor } = answer
    const c = BigInt(cursor)
    this.cursor = this.cursor === null || c < this.cursor ? c : this.cursor
    return rows
  }

  unsubscribe(): void {
    // One-shot reads hold nothing to release.
  }

  sendMut(_frame: Extract<ClientFrame, { t: "mut" }>): Promise<{ result?: unknown }> {
    return Promise.reject(new SsrReadOnlyError("mutation"))
  }

  /** A render refuses writes, never reads (ADR-0011 amendment 2026-11-17).
   *  A fetch without a cursor (a covered on-demand request, ADR-0023 D2) is the
   *  same where/orderBy/limit read a subscribe makes. A fetch with a cursor is
   *  the server's two reads (ADR-0003): the boundary ties, unbounded, then the
   *  next page, bounded. Here they are two reads at two positions; a render has
   *  no delta stream to slot them into, and both join the MIN cursor, so the
   *  hydration catch-up replays whatever changed between them. A row in both
   *  is written once (installPage). */
  async fetch(frame: Extract<ClientFrame, { t: "fetch" }>, askedAt = Date.now()): Promise<Array<unknown>> {
    const { collection, where, cursor, orderBy, limit } = frame
    if (cursor == null) return this.read(askedAt, collection, where, orderBy, limit)
    // As the server: without both halves the ties read would be an unbounded scan.
    if (cursor.whereCurrent == null || cursor.whereFrom == null) {
      throw new Error(`fetch on '${collection}' rejected during SSR: malformed cursor`)
    }
    const and = (a: unknown, b: unknown): unknown => (a == null ? b : { type: "func", name: "and", args: [plain(a), plain(b)] })
    const ties = await this.read(askedAt, collection, and(where, cursor.whereCurrent), orderBy)
    const page = await this.read(askedAt, collection, and(where, cursor.whereFrom), orderBy, limit)
    return [...ties, ...page]
  }

  seedCursor(): void {
    // Hydrating INTO a render is meaningless — reads define this cursor.
  }

  close(): void {
    // Nothing held.
  }
}

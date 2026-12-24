// SsrSnapshotTransport — what a server render reads through.
//
// Implements the same structural `Transport` the WebSocket transport does, so
// `doCollectionOptions` runs unchanged inside a per-request DbClient on the
// worker: each subscribe and each fetch is ONE read. No socket, no live changes, no
// position — render, dehydrate, throw away. The browser takes its own snapshot.
//
// The reader is injected as a plain function so this file carries no Cloudflare
// types; the author passes `(req) => stub.readSyncSnapshot(req, request)` (the
// SyncDurableObject RPC), closing over the same claims-bearing Request the WS
// upgrade gets — parseAttachment is the ONE auth gate for both paths.
//
// SSR is read-only: mutations during render are a design error, not a queue —
// they throw. Create one transport PER REQUEST: its reader carries that request's
// identity.

import { decode, encode } from "../wire/codec.ts"
import type { ClientFrame, ReadErrorCode } from "../wire/frames.ts"
import { type PageOptions, ReadRejectedError, type SubHandler, type Transport } from "./transport.ts"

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

/** One read at one moment, with a `cursor` both halves of the page, or why it could
 *  not be served. */
export type SnapshotRead = (req: {
  collection: string
  where?: unknown
  cursor?: { whereFrom: unknown; whereCurrent: unknown }
  orderBy?: unknown
  limit?: number
}) => Promise<{ rows: Array<Record<string, unknown>> } | { error: ReadErrorCode }>

export class SsrSnapshotTransport<Api = unknown> implements Transport<Api> {
  /** phantom — carries `Api` so `doCollectionOptions` infers the collection set
   *  from the SSR transport exactly as it does from `WebSocketTransport<Api>`. */
  declare readonly __api?: Api

  /** `timeoutMs` bounds each read, like the socket's. Default 10 000. */
  constructor(private readonly opts: { read: SnapshotRead; timeoutMs?: number }) {}

  subscribe(subId: string, collection: string, handler: SubHandler, where?: unknown, orderBy?: unknown, limit?: number): void {
    this.fetch({ t: "fetch", fetchId: subId, collection, where, orderBy, limit })
      .then((rows) => handler.onSnapshot(rows))
      .catch((e) => handler.onError(e))
  }

  async fetch(frame: Extract<ClientFrame, { t: "fetch" }>, { askedAt = Date.now() }: PageOptions = {}): Promise<Array<unknown>> {
    const { collection, where, cursor, orderBy, limit } = frame
    const { timeoutMs = 10_000 } = this.opts
    let timer: ReturnType<typeof setTimeout> | undefined
    const answer = await Promise.race([
      this.opts.read({ collection, where: plain(where), cursor: plain(cursor) as typeof cursor, orderBy: plain(orderBy), limit }),
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`read of '${collection}' had no answer within ${timeoutMs} ms`)), askedAt + timeoutMs - Date.now())
      }),
    ]).finally(() => clearTimeout(timer))
    if ("error" in answer) throw new ReadRejectedError(answer.error)
    return answer.rows
  }

  unsubscribe(): void {
    // One-shot reads hold nothing to release.
  }

  sendMut(_frame: Extract<ClientFrame, { t: "mut" }>): Promise<{ result?: unknown }> {
    return Promise.reject(new SsrReadOnlyError("mutation"))
  }

  close(): void {
    // Nothing held.
  }
}

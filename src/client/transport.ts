// WebSocketTransport — browser client, one per Durable Object.
//
// The single-cursor half of the inversion (ADR-0002 C1). It tracks exactly one
// position, `appliedSeq`, advanced only at commit boundaries (snap-end /
// uptodate / committed) — never on individual snap/d frames — so the cursor is
// always a contiguous applied prefix. There is no second ("acked") cursor.
//
// Confirmation rides the same stream: `sendMut`/`sendCall` resolve when the
// server's `committed` for that txId arrives, after the write's own deltas.
//
// The connection contract (docs/contract.md, "Connection"): every socket begins
// with a hello. Whatever is pending (a subscription, a write, a fetch) waits in
// one of three maps, and `install` sends all of it, in order, once per socket.
// Each has one time limit from the moment it was asked for, so each one ends:
// with its answer, with an error, or because its owner released it.
//
// The socket opener is injectable: the browser default is `new WebSocket(url)`;
// other runtimes (and tests) provide an already-connected socket.

import { createFrameCodec } from "../wire/frame-codec.ts"
import {
  type ClientFrame,
  POSITION,
  PROTOCOL_VERSION,
  type ReadErrorCode,
  type RowOp,
  type ServerFrame,
} from "../wire/frames.ts"

/** Minimal structural socket — satisfied by both browser WebSocket and a
 *  workerd accepted client socket, avoiding the DOM-vs-workers type clash. */
export interface WebSocketLike {
  send(data: string | ArrayBuffer | ArrayBufferView): void
  close(code?: number, reason?: string): void
  addEventListener(type: string, listener: (ev: { data?: unknown }) => void): void
  removeEventListener(type: string, listener: (ev: { data?: unknown }) => void): void
}

/** A collection adapter's view of one subscription's inbound frames. */
export interface SubHandler {
  onSnap(key: unknown, row: unknown): void
  onSnapEnd(): void
  onDelta(op: RowOp, key: unknown, cols: Record<string, unknown> | undefined): void
  /** `ownTerminal` is true only for a sub-scoped boundary addressed to THIS
   *  subscription (a catch-up's terminal, ADR-0011 D3) — a transient
   *  subscription may tear itself down on it, but never on a broadcast
   *  boundary, which can precede its own catch-up frames. */
  onUptodate(ownTerminal?: boolean): void
  onReset(): void
  /** The transport re-sent this subscription from scratch after a drop: it had
   *  not reached its first terminal, so it resubscribes without `since` and the
   *  snapshot that follows replaces whatever part of the first one arrived. */
  onRestart?(): void
  /** The subscription has ended: the server refused it, it had no answer in
   *  time, or the transport ended. It is no longer registered. Called at most
   *  once, and never from inside `subscribe()`. */
  onError(error: Error): void
}

/** The transport surface `doCollectionOptions` consumes — structural, so the
 *  WebSocket transport and the SSR snapshot transport are interchangeable
 *  (ADR-0011 D2). Generic + branded on `Api` so row/table typing survives the
 *  seam: `WebSocketTransport<Api>` and `SsrSnapshotTransport<Api>` both satisfy
 *  it, and `doCollectionOptions` still infers the collection set from `Api`. */
export interface Transport<Api = unknown> {
  /** phantom — carries `Api` through the structural interface so inference at
   *  `doCollectionOptions` recovers it (never `unknown`). */
  readonly __api?: Api
  /** Register a live read. Everything about it, failure included, reaches the
   *  handler. */
  subscribe(
    subId: string,
    collection: string,
    handler: SubHandler,
    where?: unknown,
    orderBy?: unknown,
    limit?: number,
    since?: string,
  ): void
  unsubscribe(subId: string): void
  sendMut(frame: Extract<ClientFrame, { t: "mut" }>): Promise<{ result?: unknown }>
  /** One page of rows. Its time limit counts from `askedAt` (default: now), so a
   *  request that first waited for something else has one limit in all. */
  fetch(frame: Extract<ClientFrame, { t: "fetch" }>, askedAt?: number): Promise<Array<unknown>>
  close(): void
  readonly appliedCursor: string
  /** True once this transport has established a stream position of its own —
   *  even position 0 (an SSR read against a DO with no history is a REAL
   *  claim: "no resume point", the honest-truncate route). False means no
   *  claim at all (a fresh browser transport) — exportSyncMeta then exports
   *  nothing rather than a spurious "0" that would win a MIN-merge against
   *  every real dehydrated cursor (ADR-0011 D3, merged-upstream semantics). */
  readonly hasPosition: boolean
  seedCursor(cursor: string): void
}

/** Cloudflare's inbound WebSocket edge cap, ~1 MiB (ADR-0018). An
 *  infrastructure FACT, not an application preference: both wire endpoints
 *  ship in this package and the only supported infra fixes the number, so it
 *  is a constant, not a knob — a knob could only lower it pointlessly or
 *  raise it into the edge cap's lie. If Cloudflare changes the cap, this
 *  constant changes with an ADR note. Mirrors the server's ADR-0012 default. */
const MAX_FRAME_BYTES = 1_048_576

const tooLarge = (bytes: number): string =>
  `frame too large (${bytes} bytes > the ${MAX_FRAME_BYTES}-byte inbound WebSocket edge cap)`

/** The largest position the server accepts as a `since`: 19 digits, the length
 *  of SQLite's largest INTEGER. The server drops a `since` past it with no
 *  reply (ADR-0012 amendment 2026-11-17), so a cursor past it is refused here. */
export const MAX_CURSOR = 9_999_999_999_999_999_999n

export class MutationRejectedError extends Error {
  constructor(
    message: string,
    readonly code?: string,
  ) {
    super(message)
    this.name = "MutationRejectedError"
  }
}

/** The server could not serve a read. The detail is in the server's log. */
export class ReadRejectedError extends Error {
  constructor(readonly code: ReadErrorCode) {
    super(`the server refused the read: ${code}`)
    this.name = "ReadRejectedError"
  }
}

/** The transport has ended for good: `close()`, a denial from the server, a
 *  reconnect policy that gave up, or a server that speaks another protocol
 *  version. Every pending read and write settled when it ended, and every later
 *  one gets this error. `cause` holds what ended it. */
export class TransportClosedError extends Error {
  constructor(message = "transport closed", options?: { cause?: unknown }) {
    super(message, options)
    this.name = "TransportClosedError"
  }
}

/** A write was sent and its outcome is not known: no receipt came in time, the
 *  transport ended, or the server's log is no longer the one it was sent to. The
 *  server may have applied it. An app can catch this to keep showing the write as
 *  pending until the rows converge, where a `MutationRejectedError` is a no. */
export class ConnectionLostError extends Error {
  constructor(
    message = "connection lost before the server's receipt arrived; outcome unknown",
    readonly txId?: string,
    options?: { cause?: unknown },
  ) {
    super(message, options)
    this.name = "ConnectionLostError"
  }
}

/** A socket closed. Carries what the close event said. */
class SocketClosedError extends Error {
  constructor(
    readonly code?: number,
    readonly reason?: string,
  ) {
    super(`socket closed (code ${code ?? "none"}${reason ? `: ${reason}` : ""})`)
  }
}

/** Reconnect delay policy (ADR-0016). Called once per reconnect attempt with
 *  the 1-based attempt number (back to 1 only after a connection has stayed
 *  open 5 s) and, when the drop came from a socket close, that close's
 *  code/reason (a failed `open()` has no close frame, so both are undefined).
 *  Return the delay in ms before the next attempt, or `null` to end the
 *  transport. Not asked about a denial (a close code from 4000 to 4999), which
 *  always ends the transport, nor about a dial made on demand during a backoff. */
export type ReconnectDelayFn = (attempt: number, closeCode?: number, closeReason?: string) => number | null

/** How long a connection must stay open before its loss resets the attempt
 *  counter (ADR-0016 §3, amendment 2026-11-17). A successful open is not proof
 *  of health: a server that accepts and then closes would otherwise hold every
 *  client at attempt 1 forever. The faults this guards against close within
 *  the first round trips, or leave a catch-up unanswered. Kept apart from `timeoutMs`, which apps tune for other
 *  reasons. Compared when the socket goes away: no timer. */
const HEALTHY_OPEN_MS = 5_000

/** The default pacing: capped exponential backoff with full jitter — a uniform
 *  delay in [0, min(cap, base·2^(attempt−1))], cap 30 s (never below the base). */
export function defaultReconnectDelay(baseMs: number, capMs = 30_000): ReconnectDelayFn {
  const cap = Math.max(capMs, baseMs)
  return (attempt) => Math.random() * Math.min(cap, baseMs * 2 ** (attempt - 1))
}

export interface TransportOptions {
  url: string
  /** Returns a CONNECTED socket. Default opens `new WebSocket(url)` and resolves
   *  on its `open` event. Tests/other runtimes inject a ready socket.
   *
   *  It runs for every dial, so it is the place to refresh a token. The
   *  `AbortSignal` is aborted when the dial is over before `open` resolved
   *  (`close()`, or the time limit): close the socket then, or one that is still
   *  connecting leaks. A socket that arrives late anyway is closed. */
  open?: (signal?: AbortSignal) => WebSocketLike | Promise<WebSocketLike>
  /** The time limit in ms for a dial with its hello, a first read, a page and a
   *  write. Each counts from the moment it was asked for, retries included, and
   *  is never restarted. Default 10 000. Raise it for a large eager collection. */
  timeoutMs?: number
  /** Reconnect pacing. A number is the base delay (ms) for the default
   *  jittered-backoff policy (`defaultReconnectDelay`) — the attempt-1 jitter
   *  ceiling. A function is the full policy; return `null` to end the
   *  transport. Default: `defaultReconnectDelay(250)`. A truly fixed delay
   *  is a policy too: `() => 500`. */
  reconnectDelay?: number | ReconnectDelayFn
  /** Called when the transport ended by itself: the server denied it with a
   *  4000-4999 close, `reconnectDelay` returned `null`, or the server speaks
   *  another protocol version. Everything pending has settled by
   *  then. Never called for `close()`. */
  onClosed?: (code: number | undefined, reason: string | undefined) => void
}

interface SeqWaiter {
  target: bigint
  resolve: () => void
  reject: (e: Error) => void
  timer: ReturnType<typeof setTimeout>
}

interface Subscription {
  handler: SubHandler
  frame: Extract<ClientFrame, { t: "sub" }>
  /** Sent on some socket, so rows may have arrived. */
  sent: boolean
  /** The sub reached its first terminal (`snap-end`, or its own catch-up
   *  `uptodate`). Only such a sub may resume from the shared cursor: the cursor
   *  says nothing about rows a sub never received — other subs may have advanced
   *  it. Until then a sub given an explicit `since` (SSR hydration) resumes from
   *  THAT, and any other restarts from a snapshot. */
  bootstrapped: boolean
  /** Runs while this sub waits for a terminal: a first read from its
   *  registration, a live one from the first socket that opened after a drop.
   *  Later sockets do not restart it. */
  timer: ReturnType<typeof setTimeout> | null
}

interface Page {
  frame: Uint8Array
  resolve: (rows: Array<unknown>) => void
  reject: (e: unknown) => void
  timer: ReturnType<typeof setTimeout>
}

interface Write {
  frame: Uint8Array
  resolve: (r: { result?: unknown }) => void
  reject: (e: unknown) => void
  timer: ReturnType<typeof setTimeout>
  /** The log it was first sent to; null while unsent. The server's dedup of the
   *  txId lives in that log, so a resend is safe there and nowhere else. */
  logId: string | null
}

/** Remove a pending entry and stop its clock. */
function take<T extends { timer: ReturnType<typeof setTimeout> | null }>(map: Map<string, T>, id: string): T | undefined {
  const entry = map.get(id)
  if (entry?.timer) clearTimeout(entry.timer)
  map.delete(id)
  return entry
}

function closeQuietly(ws: WebSocketLike | null): void {
  try {
    ws?.close()
  } catch {
    /* already closed */
  }
}

/** Run a handler callback that must not stop the others from being told. */
function guarded(fn: () => void): void {
  try {
    fn()
  } catch (e) {
    console.error("tanstack-durable-object-sync: a subscription handler threw", e)
  }
}

// --- Typed-command projection over the schema Api (`typeof schema`) ---------
// Structural-only: the client imports the Api *as a type*, so these recover the
// command map and each command's Args/Result from the phantom carriers the
// server's `CommandEntry` attaches — no server import, nothing at runtime.
type CommandsOf<Api> = Api extends { commands: infer C } ? C : Record<never, never>
/** Callable command names. `""` is excluded: `wellFormed` drops a call frame
 *  with an empty name, so a `""` command would hang on the wire; making it
 *  uncallable here turns that footgun into harmless dead code at no runtime cost. */
type CommandName<Api> = Exclude<keyof CommandsOf<Api> & string, "">
type ArgsOf<Entry> = Entry extends { __args?: infer A } ? A : never
type ResultOf<Entry> = Entry extends { __result?: infer R } ? R : never
/** The `transport.call.*` proxy: one method per command, args + result typed.
 *  `""` is remapped away for the same reason as `CommandName`. */
type CallProxy<Api> = {
  [K in keyof CommandsOf<Api> as K extends "" ? never : K]: (
    args: ArgsOf<CommandsOf<Api>[K]>,
  ) => Promise<ResultOf<CommandsOf<Api>[K]>>
}

export class WebSocketTransport<Api = unknown> {
  /** Phantom brand tying the transport to its schema `Api`, so a transport for
   *  one DO is not assignable where another DO's schema is expected. `declare`
   *  keeps it type-only — no runtime field. */
  declare readonly __api?: Api
  /** The current socket: open, and both sides have said hello. */
  private ws: WebSocketLike | null = null
  /** The log on the other end of `ws`. */
  private logId = ""
  /** The one dial in flight, and what aborts it. */
  private dialing: Promise<void> | null = null
  private abort: AbortController | null = null
  /** Why the transport is over. Final. */
  private ended: TransportClosedError | null = null
  private readonly codec = createFrameCodec()
  private readonly timeoutMs: number
  private readonly open: (signal?: AbortSignal) => WebSocketLike | Promise<WebSocketLike>

  /** Everything pending, by id. `install` sends it all. */
  private readonly subs = new Map<string, Subscription>()
  private readonly writes = new Map<string, Write>()
  private readonly pages = new Map<string, Page>()

  private appliedSeq = 0n
  private readonly seqWaiters: Array<SeqWaiter> = []
  private readonly reconnectDelay: ReconnectDelayFn
  private readonly onClosed?: (code: number | undefined, reason: string | undefined) => void
  /** Consecutive reconnect attempts since the last connection that stayed
   *  open `HEALTHY_OPEN_MS`; the 1-based value passed to the policy. */
  private reconnectAttempt = 0
  /** When the current socket was installed. */
  private wsOpenedAt = 0
  /** The one backoff timer. */
  private retryTimer: ReturnType<typeof setTimeout> | null = null
  /** What the last lost socket or failed dial said: the cause of a time limit. */
  private lastFailure: unknown

  constructor(opts: TransportOptions) {
    this.timeoutMs = opts.timeoutMs ?? 10_000
    this.reconnectDelay =
      typeof opts.reconnectDelay === "function" ? opts.reconnectDelay : defaultReconnectDelay(opts.reconnectDelay ?? 250)
    this.onClosed = opts.onClosed
    this.open =
      opts.open ??
      ((signal?: AbortSignal) =>
        new Promise<WebSocketLike>((resolve, reject) => {
          const ws = new (globalThis as unknown as { WebSocket: new (u: string) => WebSocketLike }).WebSocket(opts.url)
          const onAbort = (): void => {
            closeQuietly(ws)
            reject(new TransportClosedError())
          }
          if (signal) {
            if (signal.aborted) return onAbort()
            signal.addEventListener("abort", onAbort, { once: true })
          }
          ws.addEventListener("open", () => resolve(ws))
          ws.addEventListener("error", () => reject(new Error("websocket error")))
        }))
  }

  /** Highest committed position the client has applied (stringified bigint). */
  get appliedCursor(): string {
    return String(this.appliedSeq)
  }

  /** A live transport's position exists once anything has advanced (or seeded)
   *  the cursor — it can never claim position 0 (seedCursor("0") is a no-op),
   *  so 0 here honestly means "no claim yet". */
  get hasPosition(): boolean {
    return this.appliedSeq !== 0n
  }

  /**
   * Claim a cursor position on behalf of externally-applied state — SSR
   * hydration (ADR-0011 D3). The hydrated rows ARE the stream's prefix up to
   * the dehydrated cursor, so claiming it keeps a bootstrap-window reconnect
   * from re-snapshotting over them (a fresh snapshot carries no tombstones, so
   * a row deleted server-side meanwhile would never be removed).
   *
   * The claim only ever SHRINKS relative to live progress: claiming a shorter
   * applied prefix is always safe; claiming a longer one without data never
   * is. A seed below the current position (a late streamed chunk — upstream
   * has already applied its possibly-stale rows; there is no veto) regresses
   * the cursor and resubscribes, so the catch-up replay re-freshens exactly
   * the clobbered window. Replay is idempotent: latest-op-per-key, applied as
   * upserts/deletes.
   */
  seedCursor(cursor: string): void {
    const c = BigInt(cursor) // malformed cursor throws — fail loud, never guess
    if (c > MAX_CURSOR) throw new Error(`cursor past the largest position: ${cursor}`)
    if (c <= 0n) return // "0" honestly means: no resume point to claim
    if (c >= this.appliedSeq && this.appliedSeq !== 0n) return // never grow the claim
    const wasLive = this.appliedSeq !== 0n && this.ws !== null
    this.appliedSeq = c
    if (wasLive && this.subs.size > 0) {
      // A live regress cannot replay on the SAME socket: boundary frames the
      // server already sent (full duplex) would dispatch after the regress
      // and re-advance the cursor past the repair window — then a drop
      // resumes beyond it and the late chunk's clobbered rows stay stale
      // forever. Force a reconnect instead: the old socket stops speaking for
      // the stream (message dispatch is identity-guarded), and the FRESH
      // socket resubscribes from the seed — clean ordering, replay guaranteed.
      // Voluntary, not a failure: no backoff, and the policy has no say.
      this.detach(new Error("reconnecting to replay a late hydration chunk"))
      void this.dial()
    }
  }

  /** Resolves once a socket is open and both sides have said hello. Dials now,
   *  also in the middle of a backoff. Rejects if that dial fails, or if the
   *  transport has ended. Reads and writes dial by themselves. */
  async connect(): Promise<void> {
    if (this.ended) throw this.ended
    if (this.ws) return
    await this.dial().catch((e: unknown) => {
      if (!this.ended) throw e
    })
    if (this.ended) throw this.ended
  }

  private dial(): Promise<void> {
    if (this.dialing) return this.dialing
    const abort = (this.abort = new AbortController())
    const timer = setTimeout(() => abort.abort(new Error(`no hello from the server within ${this.timeoutMs} ms`)), this.timeoutMs)
    const p = this.handshake(abort.signal).finally(() => clearTimeout(timer))
    this.dialing = p
    p.catch((e: unknown) => {
      if (this.ended) return
      this.dialing = null
      this.retry(e)
      // Never sent, so the outcome is known: tell the caller now.
      for (const [txId, w] of this.writes) if (w.logId === null) take(this.writes, txId)!.reject(e)
      for (const id of this.pages.keys()) take(this.pages, id)!.reject(e)
    })
    return p
  }

  /** Open a socket, exchange hellos and install it. The signal ends the wait. */
  private handshake(signal: AbortSignal): Promise<void> {
    return new Promise((resolve, reject) => {
      let socket: WebSocketLike | null = null
      let waiting = true
      const fail = (e: unknown): void => {
        waiting = false
        closeQuietly(socket)
        reject(e)
      }
      signal.addEventListener("abort", () => fail(signal.reason), { once: true })
      const adopt = (ws: WebSocketLike): void => {
        socket = ws
        if (!waiting) return closeQuietly(ws)
        // The server can be reached, so from here on a live sub that stays without
        // its catch-up is stale without a sign.
        for (const [subId, sub] of this.subs) this.startLimit(subId, sub)
        // Browsers default WebSocket.binaryType to "blob"; force "arraybuffer" so
        // binary frames arrive as ArrayBuffer (workerd already does). Without this
        // no frame decodes, and each one would drop the socket.
        try {
          ;(ws as { binaryType?: string }).binaryType = "arraybuffer"
        } catch {
          /* some socket impls don't expose binaryType */
        }
        // Only the CURRENT socket speaks for the stream: once detached, its queued
        // frames and its late close are ignored.
        ws.addEventListener("message", (ev) => {
          // Every frame is binary. A text message is the app's own, such as the
          // object's "pong" to a keepalive "ping" sent by a custom `open`.
          if (typeof ev.data === "string") return
          if (!waiting) {
            if (this.ws === ws) this.onMessage(ev.data)
            return
          }
          const hello = this.decode(ev.data)
          if (hello?.t !== "hello" || hello.v !== PROTOCOL_VERSION) {
            const theirs = hello?.t === "hello" ? `version ${hello.v}` : "another protocol"
            const message = `the server speaks ${theirs}, this client speaks version ${PROTOCOL_VERSION}`
            fail(new Error(message))
            return this.end(new TransportClosedError(message), () => this.onClosed?.(undefined, message))
          }
          waiting = false
          this.install(ws, hello.logId)
          resolve()
        })
        ws.addEventListener("close", (ev) => {
          const { code, reason } = ev as { code?: number; reason?: string }
          const closed = new SocketClosedError(code, reason)
          if (waiting) fail(closed)
          else if (this.ws === ws) this.lost(closed)
        })
        ws.send(this.codec.encode({ t: "hello", v: PROTOCOL_VERSION }))
      }
      void (async () => adopt(await this.open(signal)))().catch(fail)
    })
  }

  /** Adopt a socket and send everything pending on it: the one place where a new
   *  socket gets its subscriptions, in the order they were registered. */
  private install(ws: WebSocketLike, logId: string): void {
    this.ws = ws
    this.logId = logId
    this.dialing = null
    this.wsOpenedAt = Date.now()
    this.lastFailure = undefined
    this.clearRetryTimer()
    // A sub added by a handler from here on is sent by `subscribe`, so iterate copies.
    for (const [subId, sub] of [...this.subs]) {
      if (sub.sent && !sub.bootstrapped && sub.frame.since === undefined) guarded(() => sub.handler.onRestart?.())
      if (this.ws !== ws) return
      if (this.subs.get(subId) !== sub) continue
      this.sendSub(sub)
    }
    for (const [txId, w] of [...this.writes]) if (this.ws === ws) this.sendWrite(txId, w)
    for (const page of this.pages.values()) if (this.ws === ws) this.send(page.frame)
  }

  /** The current socket is gone, unexpectedly. */
  private lost(cause: unknown): void {
    if (!this.ws) return
    this.detach(cause)
    this.retry(cause)
  }

  /** Let go of the current socket. Subscriptions and sent writes stay, for the
   *  next one. A page does not: it was read at a position the next socket's
   *  catch-up may pass, so its reader asks again. */
  private detach(cause: unknown): void {
    const ws = this.ws
    this.ws = null
    closeQuietly(ws)
    const silent = [...this.subs.values()].some((sub) => sub.bootstrapped && sub.timer !== null)
    if (!silent && Date.now() - this.wsOpenedAt >= HEALTHY_OPEN_MS) this.reconnectAttempt = 0
    for (const id of this.pages.keys()) {
      take(this.pages, id)!.reject(new Error(`connection lost before the page arrived: ${id}`, { cause }))
    }
  }

  /** Dial again after the policy's delay, or end. */
  private retry(cause: unknown): void {
    this.lastFailure = cause
    const { code, reason } = cause instanceof SocketClosedError ? cause : {}
    let delay: number | null = null
    // The server closed on purpose (4403 for a user it denies): trying again
    // cannot help, whatever the policy would say.
    const denied = code !== undefined && code >= 4000 && code <= 4999
    if (!denied) {
      // A dial made on demand during the backoff failed: the wait goes on.
      if (this.retryTimer !== null) return
      try {
        delay = this.reconnectDelay(++this.reconnectAttempt, code, reason)
      } catch (e) {
        cause = e
      }
    }
    if (delay === null) {
      const why = cause instanceof Error ? cause.message : String(cause)
      return this.end(new TransportClosedError(`transport ended: ${why}`, { cause }), () => this.onClosed?.(code, reason))
    }
    this.retryTimer = setTimeout(() => {
      this.retryTimer = null
      if (this.subs.size + this.writes.size + this.pages.size > 0) void this.dial()
    }, delay)
  }

  private clearRetryTimer(): void {
    if (this.retryTimer !== null) clearTimeout(this.retryTimer)
    this.retryTimer = null
  }

  /** End the transport for good, and settle everything pending. */
  private end(error: TransportClosedError, notify?: () => void): void {
    if (this.ended) return
    this.ended = error
    this.clearRetryTimer()
    this.abort?.abort(error)
    const ws = this.ws
    this.ws = null
    closeQuietly(ws)
    for (const w of this.seqWaiters.splice(0)) {
      clearTimeout(w.timer)
      w.reject(error)
    }
    for (const [txId, w] of this.writes) {
      take(this.writes, txId)
      w.reject(w.logId === null ? error : new ConnectionLostError(undefined, txId, { cause: error }))
    }
    for (const id of this.pages.keys()) take(this.pages, id)!.reject(error)
    for (const [subId, sub] of [...this.subs]) this.failSub(subId, sub, error)
    notify?.()
  }

  /** Dispose the transport. Final: a later read or write gets
   *  `TransportClosedError`, and a new session needs a new transport. */
  close(): void {
    this.end(new TransportClosedError())
  }

  subscribe(
    subId: string,
    collection: string,
    handler: SubHandler,
    where?: unknown,
    orderBy?: unknown,
    limit?: number,
    /** Resume point for the FIRST sub — SSR hydration's dehydrated cursor
     *  (ADR-0011 D3). One-shot: reconnects resume from `appliedCursor`. */
    since?: string,
  ): void {
    const sub: Subscription = {
      handler,
      frame: { t: "sub", subId, collection, where, orderBy, limit, since },
      sent: false,
      bootstrapped: false,
      timer: null,
    }
    take(this.subs, subId)
    this.subs.set(subId, sub)
    this.startLimit(subId, sub)
    const refusal = this.ended ?? this.unsendable(sub.frame)
    if (refusal) queueMicrotask(() => this.failSub(subId, sub, refusal))
    else if (this.ws) this.sendSub(sub)
    else void this.dial()
  }

  unsubscribe(subId: string): void {
    const sub = take(this.subs, subId)
    if (sub?.sent && this.ws) this.send(this.codec.encode({ t: "unsub", subId }))
  }

  /** Give `sub` its time limit, unless it is running already. */
  private startLimit(subId: string, sub: Subscription): void {
    sub.timer ??= setTimeout(() => {
      const error = this.timeLimit(`subscription '${subId}'`)
      // The peer left a catch-up unanswered: whoever reads next needs another socket.
      if (sub.bootstrapped) this.lost(error)
      this.failSub(subId, sub, error)
    }, this.timeoutMs)
  }

  /** The one way a subscription ends by itself. */
  private failSub(subId: string, sub: Subscription, error: Error): void {
    if (this.subs.get(subId) !== sub) return // its owner released it first
    this.unsubscribe(subId)
    guarded(() => sub.handler.onError(error))
  }

  /** Why a `sub` could never be answered, if so: it does not encode, or it is
   *  over the inbound cap with the longest `since` it may be resent with. */
  private unsendable(frame: Extract<ClientFrame, { t: "sub" }>): Error | null {
    if (frame.since !== undefined && !POSITION.test(frame.since)) {
      return new Error(
        `since must be a position in plain decimal form (digits only, no sign or leading zero, at most 19 digits): ${JSON.stringify(frame.since)}`,
      )
    }
    try {
      const bytes = this.codec.encode({ ...frame, since: String(MAX_CURSOR) }).byteLength
      return bytes > MAX_FRAME_BYTES ? new Error(tooLarge(bytes)) : null
    } catch (e) {
      return e instanceof Error ? e : new Error(String(e))
    }
  }

  private timeLimit(what: string): Error {
    const why = this.lastFailure instanceof Error ? this.lastFailure.message : "no hello from the server"
    const state = this.ws ? "" : ` (not connected: ${why})`
    return new Error(`${what} had no answer within ${this.timeoutMs} ms${state}`, { cause: this.lastFailure })
  }

  sendMut(frame: Extract<ClientFrame, { t: "mut" }>): Promise<{ result?: unknown }> {
    return this.sendAwaitingReceipt(frame, frame.txId)
  }

  /**
   * Invoke a server command by name. Builds the `call` frame internally and
   * generates the txId (`crypto.randomUUID()`) — the app no longer supplies one.
   * Name + args are checked and the result is inferred against the schema `Api`.
   * Resolves with the command's result when its `committed` receipt arrives.
   */
  async sendCall<K extends CommandName<Api>>(
    name: K,
    args: ArgsOf<CommandsOf<Api>[K]>,
  ): Promise<ResultOf<CommandsOf<Api>[K]>> {
    const txId = crypto.randomUUID()
    const { result } = await this.sendAwaitingReceipt({ t: "call", txId, name, args }, txId)
    return result as ResultOf<CommandsOf<Api>[K]>
  }

  /** Sugar over `sendCall`: `transport.call.clearRoom({ … })`. One method per
   *  command on the schema `Api`; a Proxy forwarding to `sendCall`. */
  readonly call: CallProxy<Api> = new Proxy(
    {},
    {
      get:
        (_t, name: string) =>
        (args: unknown): Promise<unknown> =>
          this.sendCall(name as CommandName<Api>, args as ArgsOf<CommandsOf<Api>[CommandName<Api>]>),
    },
  ) as CallProxy<Api>

  /** One-shot page fetch; resolves with the page's rows. No live subscription. */
  async fetch(frame: Extract<ClientFrame, { t: "fetch" }>, askedAt = Date.now()): Promise<Array<unknown>> {
    if (this.ended) throw this.ended
    const id = frame.fetchId
    if (this.pages.has(id)) throw new Error(`fetchId already in flight: ${id}`)
    const encoded = this.codec.encode(frame)
    if (encoded.byteLength > MAX_FRAME_BYTES) throw new Error(tooLarge(encoded.byteLength))
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => take(this.pages, id)?.reject(this.timeLimit(`fetch '${id}'`)), askedAt + this.timeoutMs - Date.now())
      this.pages.set(id, { frame: encoded, resolve, reject, timer })
      if (this.ws) this.send(encoded)
      else void this.dial()
    })
  }

  /** Resolves once `appliedSeq >= target`. */
  awaitSeq(target: string): Promise<void> {
    const t = BigInt(target)
    if (this.appliedSeq >= t) return Promise.resolve()
    return new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        const i = this.seqWaiters.findIndex((w) => w.resolve === resolve)
        if (i >= 0) this.seqWaiters.splice(i, 1)
        reject(new Error(`awaitSeq timeout: target=${target}`))
      }, this.timeoutMs)
      this.seqWaiters.push({ target: t, resolve, reject, timer })
    })
  }

  private async sendAwaitingReceipt(frame: ClientFrame, txId: string): Promise<{ result?: unknown }> {
    if (this.ended) throw this.ended
    // Pre-send size guard (ADR-0018): Cloudflare's edge caps inbound WS messages
    // at ~1 MiB, so an oversize frame may never reach the DO. Reject here, typed
    // and immediate, so the optimistic overlay rolls back promptly.
    const encoded = this.codec.encode(frame)
    const bytes = encoded.byteLength
    if (bytes > MAX_FRAME_BYTES) throw new MutationRejectedError(tooLarge(bytes), "FRAME_TOO_LARGE")
    // A txId identifies exactly ONE in-flight mut/call: a concurrent reuse would
    // take the first one's receipt. A sequential retry after the first settled is
    // fine: its entry is already gone.
    if (this.writes.has(txId)) {
      throw new MutationRejectedError(`txId already in flight: ${txId}`, "DUPLICATE_TXID")
    }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const unsent = take(this.writes, txId)?.logId === null
        const limit = this.timeLimit(`write '${txId}'`)
        reject(unsent ? limit : new ConnectionLostError(`${limit.message}; outcome unknown`, txId, { cause: limit.cause }))
      }, this.timeoutMs)
      const w: Write = { frame: encoded, resolve, reject, timer, logId: null }
      this.writes.set(txId, w)
      if (this.ws) this.sendWrite(txId, w)
      else void this.dial()
    })
  }

  /** Send a write, or send it again after a drop: the server's dedup answers a
   *  txId it has seen with the recorded outcome (ADR-0021). That record is part
   *  of the log, so in another log the write would run a second time. */
  private sendWrite(txId: string, w: Write): void {
    if (w.logId !== null && w.logId !== this.logId) {
      take(this.writes, txId)
      return w.reject(new ConnectionLostError("the server's log changed while the write was in flight; outcome unknown", txId))
    }
    w.logId = this.logId
    this.send(w.frame)
  }

  /** A sub with its first terminal carries `since` (catch-up from the cursor).
   *  One without must not: see `Subscription.bootstrapped`. An explicit catch-up
   *  resumes from its own `since`; a late hydration chunk may have REGRESSED the
   *  cursor below it (seedCursor), and then the lower one is the resume point. */
  private sendSub(sub: Subscription): void {
    const own = sub.frame.since
    const fromCursor = sub.bootstrapped || (own !== undefined && this.appliedSeq > 0n && this.appliedSeq < BigInt(own))
    sub.sent = true
    this.send(this.codec.encode({ ...sub.frame, since: fromCursor ? this.appliedCursor : own }))
  }

  /** A socket that cannot take a frame is lost. */
  private send(data: Uint8Array): void {
    try {
      this.ws!.send(data)
    } catch (e) {
      this.lost(e)
    }
  }

  private decode(data: unknown): ServerFrame | null {
    try {
      return this.codec.decode(data as ArrayBuffer) as ServerFrame
    } catch {
      return null
    }
  }

  private onMessage(data: unknown): void {
    const frame = this.decode(data)
    if (!frame) {
      // A frame is lost, and a later boundary would claim it arrived. The normal
      // reconnect resumes from before the gap.
      console.error("tanstack-durable-object-sync: undecodable frame; reconnecting")
      return this.lost(new Error("undecodable frame from the server"))
    }
    switch (frame.t) {
      case "snap":
        this.subs.get(frame.sub)?.handler.onSnap(frame.key, frame.row)
        return
      case "snap-end":
        this.answered(frame.sub)?.handler.onSnapEnd()
        this.advance(frame.seq)
        return
      case "d":
        this.subs.get(frame.sub)?.handler.onDelta(frame.op, frame.key, frame.cols)
        return
      case "uptodate":
        // A sub-scoped terminal (a catch-up's) goes to its handler alone; a
        // broadcast boundary (coalescer tick / barrier flush) goes to all.
        if (frame.sub) this.answered(frame.sub)?.handler.onUptodate(true)
        else for (const { handler } of this.subs.values()) handler.onUptodate(false)
        this.advance(frame.seq)
        return
      case "committed":
        take(this.writes, frame.txId)?.resolve({ result: frame.result })
        this.advance(frame.seq)
        return
      case "rejected": {
        const { message, code } = frame.error
        take(this.writes, frame.txId)?.reject(
          code === "OUTCOME_UNKNOWN" ? new ConnectionLostError(message, frame.txId) : new MutationRejectedError(message, code),
        )
        return
      }
      case "page":
        take(this.pages, frame.fetchId)?.resolve(frame.rows)
        return
      case "error": {
        const error = new ReadRejectedError(frame.code)
        const sub = this.subs.get(frame.id)
        if (frame.request === "fetch") take(this.pages, frame.id)?.reject(error)
        else if (sub) this.failSub(frame.id, sub, error)
        return
      }
      case "reset":
        if (frame.sub) this.subs.get(frame.sub)?.handler.onReset()
        else for (const { handler } of this.subs.values()) handler.onReset()
        return
    }
  }

  /** `subId` reached a terminal of its own: its wait is over. */
  private answered(subId: string): Subscription | undefined {
    const sub = this.subs.get(subId)
    if (sub) {
      if (sub.timer) clearTimeout(sub.timer)
      sub.timer = null
      sub.bootstrapped = true
    }
    return sub
  }

  private advance(seq: string): void {
    const s = BigInt(seq)
    if (s > this.appliedSeq) this.appliedSeq = s
    if (this.seqWaiters.length === 0) return
    const remaining: Array<SeqWaiter> = []
    for (const w of this.seqWaiters) {
      if (this.appliedSeq >= w.target) {
        clearTimeout(w.timer)
        w.resolve()
      } else {
        remaining.push(w)
      }
    }
    this.seqWaiters.length = 0
    this.seqWaiters.push(...remaining)
  }
}

// WebSocketTransport — browser client, one per Durable Object.
//
// Each subscription keeps its own place in the object's log, its token (see
// `Token`). A token moves only when this subscription's own answer, or a broadcast
// while it is live on this socket, is complete and its handler has applied it. So
// what another subscription, a page or a write receipt got never counts for it,
// and a reconnect resumes each one from what it really holds.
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
  PROTOCOL_VERSION,
  type ReadErrorCode,
  type ServerFrame,
  type Token,
} from "../wire/frames.ts"

/** Minimal structural socket — satisfied by both browser WebSocket and a
 *  workerd accepted client socket, avoiding the DOM-vs-workers type clash. */
export interface WebSocketLike {
  send(data: string | ArrayBuffer | ArrayBufferView): void
  close(code?: number, reason?: string): void
  addEventListener(type: string, listener: (ev: { data?: unknown }) => void): void
  removeEventListener(type: string, listener: (ev: { data?: unknown }) => void): void
}

/** One changed row, whole. A `delete` means it is gone, or no longer matches. */
export type RowChange = Pick<Extract<ServerFrame, { t: "d" }>, "op" | "key" | "cols">

/** What a subscription delivers. Each call is complete: a snapshot or a group of
 *  changes that a drop cut short is never delivered. A handler that throws ends its
 *  subscription with that error. */
export interface SubHandler {
  /** Every row the subscription matches, in place of what it held. */
  onSnapshot(rows: Array<unknown>): void
  /** The rows that changed since. */
  onChanges(changes: Array<RowChange>): void
  /** Every subscription has had its changes of this broadcast, or this one all of its
   *  catch-up. A handler that shares rows with others applies them here, together. */
  onCommit?(): void
  /** The server cannot prove what this subscription holds; a snapshot follows. */
  onReset?(): void
  /** The subscription has ended: the server refused it, it had no answer in
   *  time, or the transport ended. It is no longer registered. Called at most
   *  once, and never from inside `subscribe()`. */
  onError(error: Error): void
}

/** How long a page may wait. */
export interface PageOptions {
  /** When its reader asked, if it first waited for something else. Default: now. */
  askedAt?: number
  /** Its reader already shows rows, so its time limit stands still while no socket is
   *  open. Without this the limit is on the clock, as for a first read. */
  patient?: boolean
  /** Aborted when nobody reads the page any more. It ends at once, with no rows. */
  signal?: AbortSignal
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
  ): void
  unsubscribe(subId: string): void
  sendMut(frame: Extract<ClientFrame, { t: "mut" }>): Promise<{ result?: unknown }>
  /** One page of rows. */
  fetch(frame: Extract<ClientFrame, { t: "fetch" }>, opts?: PageOptions): Promise<Array<unknown>>
  close(): void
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

/** Heartbeat, when the server's hello says it answers pings: a "ping" after this
 *  long with nothing received, and the socket is lost when nothing comes back in
 *  time. The runtime answers it, so it does not wake the object. */
const PING_AFTER_MS = 25_000
const PONG_WITHIN_MS = 10_000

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
   *  is never restarted. For the next page of a list that shows rows, and for the
   *  catch-up after a drop, it counts only time with a socket open, at least a tenth of the limit for each socket.
   *  Default 10 000. Raise it for a large eager collection. */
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

/** A read with a time limit. That of a list which already shows rows stands still while
 *  no socket is open. */
interface Limited {
  timer: ReturnType<typeof setTimeout> | null
  /** When `timer` began, and what is left of the limit in ms. Null for a first read,
   *  whose limit never stands still. */
  since: number
  left: number | null
  /** Its time is up. */
  expire: () => void
}

interface Subscription extends Limited {
  handler: SubHandler
  frame: Extract<ClientFrame, { t: "sub" }>
  /** Its place in the log. Null until one whole snapshot is applied, and again
   *  from a reset until its replacement is. */
  token: Token | null
  /** It has its own answer on the current socket, so broadcasts count for it. */
  live: boolean
  /** What has arrived of the answer in progress. */
  rows: Array<unknown>
  changes: Array<RowChange>
}

interface Page extends Limited {
  frame: Uint8Array
  resolve: (rows: Array<unknown>) => void
  reject: (e: unknown) => void
}

interface Write {
  frame: Uint8Array
  resolve: (r: { result?: unknown }) => void
  reject: (e: unknown) => void
  timer: ReturnType<typeof setTimeout>
  /** Its time limit on the wall clock, which goes on while a page is suspended. The
   *  timer can run late then, so every send checks this first. */
  deadline: number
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

/** As long as a token gets: a UUID and 19 digits. */
const LONGEST_TOKEN: Token = { logId: "0".repeat(36), seq: "9".repeat(19) }

function asError(e: unknown): Error {
  return e instanceof Error ? e : new Error(String(e))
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

  private readonly reconnectDelay: ReconnectDelayFn
  private readonly onClosed?: (code: number | undefined, reason: string | undefined) => void
  /** Consecutive reconnect attempts since the last connection that stayed
   *  open `HEALTHY_OPEN_MS`; the 1-based value passed to the policy. */
  private reconnectAttempt = 0
  /** When the last socket opened, on the clock that timers follow: unlike
   *  `Date.now()` it does not jump. */
  private wsOpenedAt = 0
  /** The one backoff timer, and what it runs. */
  private retryTimer: ReturnType<typeof setTimeout> | null = null
  private retryNow: () => void = () => {}
  /** Runs until the next ping, then until its answer is due. */
  private heartbeat: ReturnType<typeof setTimeout> | undefined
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
        this.pauseLimits()
        reject(e)
      }
      signal.addEventListener("abort", () => fail(signal.reason), { once: true })
      const adopt = (ws: WebSocketLike): void => {
        socket = ws
        if (!waiting) return closeQuietly(ws)
        // The server can be reached, so from here on a live sub that stays without
        // its catch-up, or a list without its page, is stale without a sign.
        this.wsOpenedAt = performance.now()
        for (const read of [...this.subs.values(), ...this.pages.values()]) this.startLimit(read)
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
          // Whatever arrives proves the socket alive.
          if (this.ws === ws && this.heartbeat !== undefined) this.startHeartbeat()
          // Every frame is binary. A text message is a "pong", or the app's own.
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
          this.install(ws, hello.logId, hello.ping)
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
  private install(ws: WebSocketLike, logId: string, ping: boolean): void {
    this.ws = ws
    this.logId = logId
    this.dialing = null
    this.lastFailure = undefined
    this.clearRetryTimer()
    if (ping) this.startHeartbeat()
    for (const sub of this.subs.values()) if (this.ws === ws) this.sendSub(sub)
    for (const [txId, w] of [...this.writes]) if (this.ws === ws) this.sendWrite(txId, w)
    // Last, so each page is read after the catch-ups, and answers for them too.
    for (const page of this.pages.values()) if (this.ws === ws) this.sendPage(page)
  }

  /** Begin, or begin again, the wait for the next ping. */
  private startHeartbeat(): void {
    clearTimeout(this.heartbeat)
    this.heartbeat = setTimeout(() => {
      this.heartbeat = setTimeout(
        () => this.lost(new Error(`the connection died: no answer to a ping within ${PONG_WITHIN_MS} ms`)),
        PONG_WITHIN_MS,
      )
      this.send("ping")
    }, PING_AFTER_MS)
  }

  /** Let go of the current socket. */
  private detach(): void {
    const ws = this.ws
    this.ws = null
    clearTimeout(this.heartbeat)
    this.heartbeat = undefined
    closeQuietly(ws)
  }

  /** The current socket is gone, unexpectedly. Everything pending stays, for the next
   *  one. A page does too: core does not ask for a failed one again, and a list whose
   *  window could not move takes no change until it moves again. */
  private lost(cause: unknown): void {
    if (!this.ws) return
    this.detach()
    let silent = false
    for (const sub of this.subs.values()) {
      if (sub.left !== null && sub.timer !== null) silent = true
      sub.live = false
      sub.rows = []
      sub.changes = []
    }
    this.pauseLimits()
    if (!silent && performance.now() - this.wsOpenedAt >= HEALTHY_OPEN_MS) this.reconnectAttempt = 0
    this.retry(cause)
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
    this.retryNow = () => {
      this.clearRetryTimer()
      if (this.subs.size + this.writes.size + this.pages.size > 0) void this.dial()
    }
    this.retryTimer = setTimeout(this.retryNow, delay)
    // A browser says when its network is back. Other runtimes may have no events.
    globalThis.addEventListener?.("online", this.retryNow)
  }

  private clearRetryTimer(): void {
    if (this.retryTimer === null) return
    clearTimeout(this.retryTimer)
    this.retryTimer = null
    globalThis.removeEventListener?.("online", this.retryNow)
  }

  /** End the transport for good, and settle everything pending. */
  private end(error: TransportClosedError, notify?: () => void): void {
    if (this.ended) return
    this.ended = error
    this.clearRetryTimer()
    this.abort?.abort(error)
    this.detach()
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
  ): void {
    const sub: Subscription = {
      handler,
      frame: { t: "sub", subId, collection, where, orderBy, limit },
      token: null,
      live: false,
      rows: [],
      changes: [],
      timer: null,
      since: 0,
      left: null,
      expire: () => this.expireSub(subId, sub),
    }
    take(this.subs, subId)
    this.subs.set(subId, sub)
    this.startLimit(sub)
    const refusal = this.ended ?? this.unsendable(sub.frame)
    if (refusal) queueMicrotask(() => this.failSub(subId, sub, refusal))
    else if (this.ws) this.sendSub(sub)
    else void this.dial()
  }

  unsubscribe(subId: string): void {
    if (take(this.subs, subId) && this.ws) this.send(this.codec.encode({ t: "unsub", subId }))
  }

  /** Run the time limit of a read, unless it is running already. */
  private startLimit(read: Limited, ms = read.left ?? this.timeoutMs): void {
    if (read.timer !== null) return
    read.since = performance.now()
    read.timer = setTimeout(read.expire, ms)
  }

  private expireSub(subId: string, sub: Subscription): void {
    const { left } = sub
    if (left === null) return this.failSub(subId, sub, this.timeLimit(`subscription '${subId}'`))
    // The peer left a catch-up unanswered: whoever reads next needs another socket,
    // and every catch-up that waited as long as this one is over with it.
    const over = [...this.subs]
      .filter(([, s]) => s.timer !== null && s.left !== null && s.left <= left)
      .map(([id, s]) => [id, s, this.timeLimit(`subscription '${id}'`)] as const)
    this.lost(over[0]![2])
    for (const [id, s, error] of over) this.failSub(id, s, error)
  }

  /** No socket is open, so these time limits stand still. The socket that went away
   *  costs a tenth of the limit at least, or a server that drops every socket at once
   *  would keep a read waiting for ever. */
  private pauseLimits(): void {
    for (const read of [...this.subs.values(), ...this.pages.values()]) {
      if (read.left === null || read.timer === null || read.left <= 0) continue
      clearTimeout(read.timer)
      read.timer = null
      read.left -= Math.max(performance.now() - read.since, this.timeoutMs / 10)
      if (read.left <= 0) this.startLimit(read) // used up: it ends now
    }
  }

  /** The one way a subscription ends by itself. */
  private failSub(subId: string, sub: Subscription, error: Error): void {
    if (this.subs.get(subId) !== sub) return // its owner released it first
    this.unsubscribe(subId)
    guarded(() => sub.handler.onError(error))
  }

  /** Why a `sub` could never be answered, if so: it does not encode, or it is
   *  over the inbound cap with the longest token it may be resent with. */
  private unsendable(frame: Extract<ClientFrame, { t: "sub" }>): Error | null {
    try {
      const bytes = this.codec.encode({ ...frame, token: LONGEST_TOKEN }).byteLength
      return bytes > MAX_FRAME_BYTES ? new Error(tooLarge(bytes)) : null
    } catch (e) {
      return asError(e)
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
  async fetch(frame: Extract<ClientFrame, { t: "fetch" }>, { askedAt = Date.now(), patient, signal }: PageOptions = {}): Promise<Array<unknown>> {
    if (this.ended) throw this.ended
    if (signal?.aborted) return []
    const id = frame.fetchId
    if (this.pages.has(id)) throw new Error(`fetchId already in flight: ${id}`)
    const encoded = this.codec.encode(frame)
    if (encoded.byteLength > MAX_FRAME_BYTES) throw new Error(tooLarge(encoded.byteLength))
    return new Promise((resolve, reject) => {
      const expire = (): void => {
        const error = this.timeLimit(`fetch '${id}'`)
        take(this.pages, id)
        this.lost(error) // as for a catch-up: whoever asks next needs another socket
        reject(error)
      }
      const wait = askedAt + this.timeoutMs - Date.now()
      const page: Page = { frame: encoded, resolve, reject, timer: null, since: 0, left: patient ? wait : null, expire }
      this.pages.set(id, page)
      signal?.addEventListener("abort", () => take(this.pages, id)?.resolve([]), { once: true })
      if (!patient) this.startLimit(page, wait)
      if (this.ws) this.sendPage(page)
      else void this.dial()
    })
  }

  private sendPage(page: Page): void {
    this.startLimit(page)
    this.send(page.frame)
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
      const timer = setTimeout(() => this.expireWrite(txId), this.timeoutMs)
      const w: Write = { frame: encoded, resolve, reject, timer, deadline: Date.now() + this.timeoutMs, logId: null }
      this.writes.set(txId, w)
      if (this.ws) this.sendWrite(txId, w)
      else void this.dial()
    })
  }

  /** A write is over its time limit: its timer says so, or the send that came first. */
  private expireWrite(txId: string): void {
    const w = take(this.writes, txId)
    if (!w) return
    const { message, cause } = this.timeLimit(`write '${txId}'`)
    w.reject(
      w.logId === null
        ? new Error(`${message}; it was never sent`, { cause })
        : new ConnectionLostError(`${message}; outcome unknown`, txId, { cause }),
    )
  }

  /** Send a write, or send it again after a drop: the server's dedup answers a
   *  txId it has seen with the recorded outcome (ADR-0021). That record is part
   *  of the log, so in another log the write would run a second time. The record is
   *  also kept for a limited time, so a write over its own limit is not sent. */
  private sendWrite(txId: string, w: Write): void {
    if (Date.now() > w.deadline) return this.expireWrite(txId)
    if (w.logId !== null && w.logId !== this.logId) {
      take(this.writes, txId)
      return w.reject(new ConnectionLostError("the server's log changed while the write was in flight; outcome unknown", txId))
    }
    w.logId = this.logId
    this.send(w.frame)
  }

  private sendSub(sub: Subscription): void {
    this.send(this.codec.encode({ ...sub.frame, token: sub.token ?? undefined }))
  }

  /** A socket that cannot take a frame is lost. */
  private send(data: Uint8Array | string): void {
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
        this.subs.get(frame.sub)?.rows.push(frame.row)
        return
      case "snap-end": {
        const sub = this.answered(frame.sub)
        if (!sub) return
        const { rows } = sub
        sub.rows = []
        return this.deliver(frame.sub, sub, () => sub.handler.onSnapshot(rows), frame.seq)
      }
      case "d":
        this.subs.get(frame.sub)?.changes.push(frame)
        return
      case "uptodate": {
        if (frame.sub) this.answered(frame.sub)
        const due = (subId: string, sub: Subscription): boolean => sub.live && (!frame.sub || frame.sub === subId)
        for (const [subId, sub] of this.subs) {
          if (!due(subId, sub)) continue
          const { changes } = sub
          sub.changes = []
          if (changes.length > 0) this.deliver(subId, sub, () => sub.handler.onChanges(changes))
        }
        for (const [subId, sub] of this.subs) {
          if (due(subId, sub)) this.deliver(subId, sub, () => sub.handler.onCommit?.(), frame.seq)
        }
        return
      }
      case "committed":
        take(this.writes, frame.txId)?.resolve({ result: frame.result })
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
      case "reset": {
        const sub = this.subs.get(frame.sub)
        if (!sub) return
        sub.token = null
        sub.handler.onReset?.()
        return
      }
    }
  }

  /** `subId` has its own whole answer: its wait is over, and it is live. */
  private answered(subId: string): Subscription | undefined {
    const sub = this.subs.get(subId)
    if (sub) {
      if (sub.timer) clearTimeout(sub.timer)
      sub.timer = null
      sub.left = this.timeoutMs
      sub.live = true
    }
    return sub
  }

  /** Call a handler. One that throws ends its subscription. With `seq`, what it has
   *  is then complete up to there, and only then does the token say so. */
  private deliver(subId: string, sub: Subscription, call: () => void, seq?: string): void {
    try {
      call()
    } catch (e) {
      return this.failSub(subId, sub, asError(e))
    }
    if (seq !== undefined) sub.token = { logId: this.logId, seq }
  }
}

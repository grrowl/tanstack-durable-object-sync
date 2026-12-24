import { createCollection, createLiveQueryCollection, eq } from "@tanstack/db"
import { env, evictDurableObject, runInDurableObject, SELF } from "cloudflare:test"
import { afterEach, describe, expect, it, vi } from "vitest"
import { doCollectionOptions } from "../src/client/do-collection.ts"
import {
  ConnectionLostError,
  type SubHandler,
  TransportClosedError,
  type TransportOptions,
  WebSocketTransport,
  type WebSocketLike,
} from "../src/client/transport.ts"
import { createFrameCodec } from "../src/wire/frame-codec.ts"
import { CLOSE_PROTOCOL, type ClientFrame, PROTOCOL_VERSION, type ServerFrame } from "../src/wire/frames.ts"
import { type Fake, fakes } from "./fake-socket.ts"
import { sayHello } from "./hello.ts"
import type { TestApi } from "./test-worker.ts"

// WHY (docs/contract.md lines 1, 6, 10, 13 and 14): every read and write ends.
// It gets its answer, an error, or its owner releases it. The parts that make
// that true are tested here one by one: the hello, the server's one read error,
// the client's one failure path, and the resend that stays inside one log.

const codec = createFrameCodec()
const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms))
afterEach(() => vi.restoreAllMocks())

const kinds = (f: Fake): Array<string> => f.sent.map((x) => (x.t === "sub" ? `sub:${x.subId}` : x.t))
const mut = (txId: string): Extract<ClientFrame, { t: "mut" }> => ({
  t: "mut",
  txId,
  collection: "messages",
  ops: [{ type: "insert", key: txId, cols: { id: txId, body: "x" } }],
})
const page = (fetchId: string): Extract<ClientFrame, { t: "fetch" }> => ({ t: "fetch", fetchId, collection: "messages" })

/** A handler, and a promise for the error its subscription ends with. */
function reader(over: Partial<SubHandler> = {}): { handler: SubHandler; failed: Promise<Error>; errors: Array<Error> } {
  const errors: Array<Error> = []
  let fail!: (e: Error) => void
  const failed = new Promise<Error>((r) => (fail = r))
  const none = (): void => {}
  return {
    errors,
    failed,
    handler: {
      onSnapshot: none,
      onChanges: none,
      onError: (e) => {
        errors.push(e)
        fail(e)
      },
      ...over,
    },
  }
}
const caught = (p: Promise<unknown>): Promise<any> => p.then(() => "resolved", (e: unknown) => e)

// ---- real object -----------------------------------------------------------

const stubFor = (room: string) => env.SYNC_DO.get(env.SYNC_DO.idFromName(room))
const exec = (room: string, ...statements: Array<string>): Promise<void> =>
  runInDurableObject(stubFor(room), (_i, s) => statements.forEach((x) => void s.storage.sql.exec(x)))

async function upgrade(room: string): Promise<WebSocket> {
  return (await SELF.fetch(`https://example.com/sync/${room}`, { headers: { Upgrade: "websocket" } })).webSocket!
}
async function openWs(room: string): Promise<WebSocket> {
  const ws = await upgrade(room)
  await sayHello(ws)
  return ws
}
const send = (ws: WebSocket, f: unknown): void => ws.send(codec.encode(f as ClientFrame))
const until = (ws: WebSocket, done: (f: ServerFrame) => boolean): Promise<Array<ServerFrame>> =>
  new Promise((resolve, reject) => {
    const out: Array<ServerFrame> = []
    const timer = setTimeout(() => reject(new Error(`timeout; got [${out.map((f) => f.t).join(",")}]`)), 2000)
    ws.addEventListener("message", function onMessage(e) {
      out.push(codec.decode((e as MessageEvent).data as ArrayBuffer) as ServerFrame)
      if (!done(out.at(-1)!)) return
      clearTimeout(timer)
      ws.removeEventListener("message", onMessage)
      resolve(out)
    })
  })
const closeCode = (ws: WebSocket): Promise<number> =>
  new Promise((resolve) => ws.addEventListener("close", (e) => resolve((e as CloseEvent).code), { once: true }))

function realTransport(room: string, wrap: (ws: WebSocket) => WebSocketLike = (ws) => ws as unknown as WebSocketLike) {
  return new WebSocketTransport<TestApi>({
    url: "unused",
    reconnectDelay: () => 5,
    open: async () => {
      const ws = await upgrade(room)
      ws.accept()
      return wrap(ws)
    },
  })
}

describe("hello", () => {
  it("the client sends nothing before the server's hello, then everything pending, in order, once", async () => {
    const { t, sockets } = fakes({ greet: false })
    const write = caught(t.sendMut(mut("w")))
    t.subscribe("a", "messages", reader().handler)
    const read = caught(t.fetch(page("p")))
    t.subscribe("b", "messages", reader().handler)
    await expect.poll(() => sockets[0]?.sent.length).toBe(1)
    await sleep(20)
    expect(sockets[0]!.sent).toEqual([{ t: "hello", v: PROTOCOL_VERSION }])

    sockets[0]!.hello()
    expect(kinds(sockets[0]!)).toEqual(["hello", "sub:a", "sub:b", "mut", "fetch"])
    t.close()
    await Promise.all([write, read])
  })

  it("the server closes a socket whose first frame is anything else, or a hello of another version", async () => {
    for (const first of [{ t: "sub", subId: "s", collection: "messages" }, { t: "nonsense" }, { t: "hello", v: PROTOCOL_VERSION + 1 }]) {
      const room = `hello-first-${crypto.randomUUID()}`
      const ws = await upgrade(room)
      ws.accept()
      const code = closeCode(ws)
      send(ws, first)
      expect(await code).toBe(CLOSE_PROTOCOL)
      await runInDurableObject(stubFor(room), (_i, s) => {
        expect(s.storage.sql.exec("SELECT * FROM _sync_subs").toArray()).toEqual([])
      })
    }
  })

  it("a server of another version ends the transport at once, with an error for all that waits", async () => {
    const { t, sockets, closed } = fakes({ greet: false, prepare: (f) => (f.onSend = () => queueMicrotask(() => f.hello("log-1", 99))) })
    const a = reader()
    t.subscribe("a", "messages", a.handler)
    const write = await caught(t.sendMut(mut("w")))
    const message = /server speaks version 99, this client speaks version 1/
    expect(write).toBeInstanceOf(TransportClosedError)
    expect(write.message).toMatch(message)
    expect((await a.failed).message).toMatch(message)
    expect(closed).toEqual([[undefined, expect.stringMatching(message)]])
    await sleep(20)
    expect(sockets.length).toBe(1) // a retry would meet the same server
  })

  it("no hello in time is a failed dial: it is retried, and a read still ends at its own limit", async () => {
    const { t, sockets } = fakes({ greet: false, timeoutMs: 60 })
    const a = reader()
    t.subscribe("a", "messages", a.handler)
    expect((await a.failed).message).toMatch(/no answer within 60 ms \(not connected: no hello from the server/)
    expect(sockets[0]!.sent.map((f) => f.t)).toEqual(["hello"])

    const b = reader({ onSnapshot: () => answered() })
    let answered!: () => void
    const done = new Promise<void>((r) => (answered = r))
    t.subscribe("b", "messages", b.handler)
    await expect.poll(() => sockets.length).toBeGreaterThan(1)
    expect(sockets[0]!.closed).toBe(true)
    sockets.at(-1)!.hello()
    sockets.at(-1)!.frame({ t: "snap-end", sub: "b", seq: "0" })
    await done
    t.close()
  })

  it("what was agreed survives hibernation, also on a socket that has no subscription", async () => {
    const room = `hello-hibernate-${crypto.randomUUID()}`
    const ws = await openWs(room)
    await evictDurableObject(stubFor(room))
    send(ws, mut("w"))
    expect((await until(ws, (f) => f.t !== "d")).at(-1)).toMatchObject({ t: "committed", txId: "w" })

    ws.close(1000, "done")
    const hellos = () => runInDurableObject(stubFor(room), (_i, s) => s.storage.sql.exec("SELECT * FROM _sync_sockets").toArray().length)
    await expect.poll(hellos).toBe(0) // and it is forgotten with the socket
  })

  it("a wake closes a socket of an older release before it serves it, and that client then learns why", async () => {
    // Hibernation keeps sockets open across a deploy, so a 0.8 socket can wake this
    // release with stored subscriptions. It may only ever read, so its first frame
    // may never come. The close is an ordinary one: its client reconnects, speaks
    // its own protocol, and gets the terminal code.
    const room = `hello-older-${crypto.randomUUID()}`
    const old = await openWs(room)
    send(old, { t: "sub", subId: "s", collection: "messages" })
    await until(old, (f) => f.t === "snap-end")
    const served: Array<string> = []
    old.addEventListener("message", (e) => served.push(codec.decode(e.data as ArrayBuffer).t))
    const code = closeCode(old)
    // What an older release left behind. Restoring the subscription whose collection
    // is gone would send a frame that client does not know.
    await exec(
      room,
      "INSERT INTO _sync_subs(socket_id, sub_id, collection) SELECT socket_id, 'g', 'gone' FROM _sync_sockets",
      "DELETE FROM _sync_sockets",
    )
    await evictDurableObject(stubFor(room))
    await runInDurableObject(stubFor(room), (i) => {
      ;(i as unknown as { runSyncedWrite(fn: (sql: SqlStorage) => void): void }).runSyncedWrite((sql) => {
        sql.exec("INSERT INTO messages(id, body) VALUES ('a', 'x')")
      })
    })
    expect(await code).toBe(1012)
    expect(served).toEqual([])

    const again = await upgrade(room)
    again.accept()
    const refused = closeCode(again)
    send(again, { t: "sub", subId: "s", collection: "messages" })
    expect(await refused).toBe(CLOSE_PROTOCOL)
  })

  it("a wake closes a socket that agreed on another version", async () => {
    const room = `hello-version-${crypto.randomUUID()}`
    const code = closeCode(await openWs(room))
    await exec(room, `UPDATE _sync_sockets SET version = ${PROTOCOL_VERSION + 1}`)
    await evictDurableObject(stubFor(room))
    await exec(room)
    expect(await code).toBe(1012)
  })

  it("a wake between accept and hello keeps the socket", async () => {
    const room = `hello-early-wake-${crypto.randomUUID()}`
    const ws = await upgrade(room)
    await evictDurableObject(stubFor(room))
    await sayHello(ws)
    send(ws, mut("w"))
    expect((await until(ws, (f) => f.t !== "d")).at(-1)).toMatchObject({ t: "committed" })
    ws.close()
  })

  it("the log id is made once per storage: the same after a wake, another for another object", async () => {
    const id = async (room: string): Promise<string> => sayHello(await upgrade(room))
    const room = `log-${crypto.randomUUID()}`
    const first = await id(room)
    expect(first).toMatch(/^[0-9a-f-]{36}$/)
    await evictDurableObject(stubFor(room))
    expect(await id(room)).toBe(first)
    expect(await id(`log-${crypto.randomUUID()}`)).not.toBe(first)
  })
})

describe("one read error", () => {
  it("a failure nobody planned for is an INTERNAL error with no detail, and the socket keeps working", async () => {
    const room = `read-internal-${crypto.randomUUID()}`
    const ws = await openWs(room)
    const log = vi.spyOn(console, "error").mockImplementation(() => {})
    await exec(room, "DROP TABLE messages")
    send(ws, { t: "sub", subId: "s", collection: "messages" })
    send(ws, { t: "fetch", fetchId: "f", collection: "messages" })
    send(ws, { t: "sub", subId: "ok", collection: "files" })
    expect(await until(ws, (f) => f.t === "snap-end")).toEqual([
      { t: "error", request: "sub", id: "s", code: "INTERNAL" },
      { t: "error", request: "fetch", id: "f", code: "INTERNAL" },
      { t: "snap-end", sub: "ok", seq: "0" },
    ])
    expect(log.mock.calls.flat().join("\n")).toMatch(/no such table: messages/) // the detail is for the operator
    await runInDurableObject(stubFor(room), (_i, s) => {
      expect(s.storage.sql.exec("SELECT sub_id FROM _sync_subs").toArray()).toEqual([{ sub_id: "ok" }])
    })
    ws.close()
  })

  it("a refused re-sub takes its queued deltas with it", async () => {
    // SlowTickDO holds deltas for 30 s, so one is waiting when the re-sub fails.
    // Sent after the refusal it would belong to nothing.
    const room = `read-queued-${crypto.randomUUID()}`
    const ws = (await SELF.fetch(`https://example.com/slow/${room}`, { headers: { Upgrade: "websocket" } })).webSocket!
    await sayHello(ws)
    send(ws, { t: "sub", subId: "s", collection: "messages" })
    await until(ws, (f) => f.t === "snap-end")
    await runInDurableObject(env.SLOW_DO.get(env.SLOW_DO.idFromName(room)), (i) => {
      ;(i as unknown as { runSyncedWrite(fn: (sql: SqlStorage) => void): void }).runSyncedWrite((sql) => {
        sql.exec("INSERT INTO messages(id, body) VALUES ('a', 'x')")
      })
    })
    send(ws, { t: "sub", subId: "s", collection: "nope" })
    send(ws, { t: "sub", subId: "barrier", collection: "files" }) // flushes what is queued
    const frames = await until(ws, (f) => f.t === "snap-end")
    expect(frames.map((f) => f.t)).toEqual(["error", "snap-end"])
    ws.close()
  })

  it("if the refused sub cannot be removed, the socket is closed for a clean start", async () => {
    const room = `read-cleanup-${crypto.randomUUID()}`
    const ws = await openWs(room)
    send(ws, { t: "sub", subId: "s", collection: "messages" })
    await until(ws, (f) => f.t === "snap-end")
    await exec(room, "CREATE TRIGGER stuck BEFORE DELETE ON _sync_subs BEGIN SELECT RAISE(ABORT, 'stuck'); END")
    const code = closeCode(ws)
    vi.spyOn(console, "error").mockImplementation(() => {})
    await runInDurableObject(stubFor(room), async (i, s) => {
      const handler = i as unknown as { webSocketMessage(ws: WebSocket, m: Uint8Array): Promise<void> }
      const [server] = s.getWebSockets()
      await handler.webSocketMessage(server!, codec.encode({ t: "sub", subId: "s", collection: "nope" })).catch(() => {})
    })
    expect(await code).toBe(1011)
  })
})

describe("one failure path", () => {
  it("a denial ends the transport: all that is pending settles, and nothing dials again", async () => {
    const { t, sockets, closed } = fakes({ reconnectDelay: 1 })
    const pending = reader()
    const live = reader()
    t.subscribe("pending", "messages", pending.handler)
    t.subscribe("live", "messages", live.handler)
    await t.connect()
    sockets[0]!.frame({ t: "snap-end", sub: "live", seq: "1" })
    const write = caught(t.sendMut(mut("w")))
    const read = caught(t.fetch(page("p")))

    sockets[0]!.drop(4403, "removed from this room")
    for (const e of [await pending.failed, await live.failed]) {
      expect(e).toBeInstanceOf(TransportClosedError)
      expect(e.message).toMatch(/4403: removed from this room/)
    }
    expect(await write).toBeInstanceOf(ConnectionLostError) // it was sent: the outcome is not known
    expect(await read).toBeInstanceOf(TransportClosedError)
    expect(closed).toEqual([[4403, "removed from this room"]])

    expect(await caught(t.sendMut(mut("later")))).toBeInstanceOf(TransportClosedError)
    expect(await caught(t.fetch(page("later")))).toBeInstanceOf(TransportClosedError)
    expect(await caught(t.connect())).toBeInstanceOf(TransportClosedError)
    const late = reader()
    t.subscribe("later", "messages", late.handler)
    expect(late.errors).toEqual([]) // never from inside subscribe()
    expect(await late.failed).toBeInstanceOf(TransportClosedError)
    expect(sockets.length).toBe(1)
  })

  it("a denial met by a dial on demand counts, although a retry is already waiting", async () => {
    const { t, sockets, closed } = fakes({
      reconnectDelay: (_attempt, code) => (code === 4403 ? null : 60_000),
      prepare: (f, n) => void (n === 2 && (f.onSend = () => queueMicrotask(() => f.drop(4403, "denied")))),
    })
    const a = reader()
    t.subscribe("a", "messages", a.handler)
    await t.connect()
    sockets[0]!.drop(1006) // the next try is a minute away
    expect(await caught(t.connect())).toBeInstanceOf(TransportClosedError)
    expect((await a.failed).message).toMatch(/4403: denied/)
    expect(closed).toEqual([[4403, "denied"]])
  })

  it("a denial is final whatever the pacing function says, and does not ask it", async () => {
    const asked: Array<number | undefined> = []
    const { t, sockets, closed } = fakes({
      reconnectDelay: (_attempt, code) => (asked.push(code), 1), // the documented fixed delay
      prepare: (f, n) => void (n > 1 && (f.onSend = () => queueMicrotask(() => f.drop(4403, "denied")))),
    })
    const a = reader()
    t.subscribe("a", "messages", a.handler)
    await t.connect()
    sockets[0]!.drop(1006)
    expect((await a.failed).message).toMatch(/4403: denied/)
    expect(closed).toEqual([[4403, "denied"]])
    expect(sockets.length).toBe(2)
    expect(asked).toEqual([1006])
  })

  it("a denial is a close code from 4000 to 4999, and no other", async () => {
    for (const [code, denied] of [[3999, false], [4000, true], [4999, true], [1000, false]] as const) {
      const { t, sockets } = fakes()
      t.subscribe("a", "messages", reader().handler)
      await t.connect()
      sockets[0]!.drop(code)
      expect(await caught(t.connect()), String(code))[denied ? "toBeInstanceOf" : "toBe"](denied ? TransportClosedError : ("resolved" as never))
      t.close()
    }
  })

  it("a dial made on demand during a backoff spends no attempt, however it fails", async () => {
    const attempts: Array<number> = []
    const { t, sockets } = fakes({
      reconnectDelay: (attempt) => (attempts.push(attempt), attempt > 2 ? null : 60_000),
      prepare: (f, n) => void (n > 1 && (f.onSend = () => queueMicrotask(() => f.drop(1011, "restarting")))),
    })
    const a = reader()
    t.subscribe("a", "messages", a.handler)
    await t.connect()
    sockets[0]!.drop(1006)
    for (let i = 0; i < 3; i++) expect((await caught(t.connect())).message).toMatch(/1011: restarting/)
    expect(attempts).toEqual([1])
    expect(a.errors).toEqual([])
    t.close()
  })

  it("a read that ran out of time is taken back from the server", async () => {
    const { t, sockets } = fakes({ timeoutMs: 40 })
    const a = reader()
    t.subscribe("a", "messages", a.handler)
    expect((await a.failed).message).toBe("subscription 'a' had no answer within 40 ms")
    expect(sockets[0]!.sent.at(-1)).toEqual({ t: "unsub", subId: "a" })
    t.close()
  })

  it("a denial also ends a transport with nothing pending", async () => {
    const { t, sockets, closed } = fakes({ reconnectDelay: 1 })
    await t.connect()
    sockets[0]!.drop(4403)
    expect(closed).toEqual([[4403, undefined]])
    expect(await caught(t.connect())).toBeInstanceOf(TransportClosedError)
  })

  it("close() is final, during a dial and after one, and is not reported to onClosed", async () => {
    for (const greet of [false, true]) {
      const { t, sockets, closed } = fakes({ greet })
      const a = reader()
      t.subscribe("a", "messages", a.handler)
      const write = caught(t.sendMut(mut("w")))
      await expect.poll(() => sockets[0]?.sent.length).toBe(greet ? 3 : 1)
      t.close()
      expect(await a.failed).toBeInstanceOf(TransportClosedError)
      expect(await write).toBeInstanceOf(greet ? ConnectionLostError : TransportClosedError)
      expect(sockets[0]!.closed).toBe(true)
      expect(await caught(t.sendMut(mut("later")))).toBeInstanceOf(TransportClosedError)
      expect(closed).toEqual([])
      expect(sockets.length).toBe(1)
      expect(a.errors.length).toBe(1)
    }
  })

  it("a policy that gives up or throws ends the transport, with the cause", async () => {
    const offline = new Error("offline")
    const broken = new Error("the policy threw")
    for (const throws of [false, true]) {
      const policy = (): null => {
        if (throws) throw broken
        return null
      }
      const { t } = fakes({ reconnectDelay: policy, open: () => Promise.reject(offline) })
      const a = reader()
      t.subscribe("a", "messages", a.handler)
      const results = [await caught(t.sendMut(mut("w"))), await caught(t.fetch(page("p"))), await a.failed]
      for (const e of results) {
        expect(e).toBeInstanceOf(TransportClosedError)
        expect(e.cause).toBe(throws ? broken : offline)
      }
    }
  })

  it("a first read keeps one time limit across sockets", async () => {
    // Every socket says hello and dies. A limit that restarted with each would
    // never run out.
    const { t, sockets } = fakes({
      timeoutMs: 150,
      prepare: (f) => (f.onSend = (x) => void (x.t === "hello" ? queueMicrotask(() => f.hello()) : setTimeout(() => f.drop(1006), 20))),
    })
    const start = Date.now()
    const a = reader()
    t.subscribe("a", "messages", a.handler)
    await a.failed
    expect(Date.now() - start).toBeLessThan(1000)
    expect(sockets.length).toBeGreaterThan(2)
    t.close()
  })

  it("a page lasts through an outage, is asked for again after the catch-ups, and its old answer is ignored", async () => {
    let down = false
    const { t, sockets } = fakes({ timeoutMs: 150 })
    const { open } = t as unknown as { open: () => WebSocketLike }
    Object.assign(t, { open: () => (down ? Promise.reject(new Error("offline")) : open()) })
    t.subscribe("a", "messages", reader().handler)
    const read = t.fetch(page("p"), { patient: true })
    await t.connect()
    sockets[0]!.frame({ t: "snap-end", sub: "a", seq: "1" })
    down = true
    sockets[0]!.drop(1006)
    await sleep(300) // twice its limit, with no connection open
    down = false
    await expect.poll(() => kinds(sockets[1]!)).toEqual(["hello", "sub:a", "fetch"])
    sockets[0]!.frame({ t: "page", fetchId: "p", rows: [{ id: "old" }] })
    sockets[1]!.frame({ t: "page", fetchId: "p", rows: [{ id: "new" }] })
    expect(await read).toEqual([{ id: "new" }])
    t.close()
  })

  it("a page whose reader is gone ends at once, and touches nothing else", async () => {
    const { t, sockets } = fakes({ timeoutMs: 80 })
    t.subscribe("a", "messages", reader().handler)
    await t.connect()
    sockets[0]!.frame({ t: "snap-end", sub: "a", seq: "1" })
    const gone = new AbortController()
    const read = t.fetch(page("p"), { patient: true, signal: gone.signal })
    await sleep(0)
    gone.abort()
    expect(await read).toEqual([])
    expect(await t.fetch(page("q"), { signal: gone.signal })).toEqual([])
    sockets[0]!.frame({ t: "page", fetchId: "p", rows: [{ id: "late" }] })
    await sleep(160) // twice its limit
    expect(sockets.length).toBe(1)
    expect(kinds(sockets[0]!)).toEqual(["hello", "sub:a", "fetch"]) // the second one was never sent
    t.close()
  })

  it("a page still ends: with a server that never answers it, or drops every socket", async () => {
    for (const drops of [false, true]) {
      const { t, sockets } = fakes({
        timeoutMs: 100,
        prepare: (f) => (f.onSend = (x) => void (x.t === "hello" ? queueMicrotask(() => f.hello()) : drops && queueMicrotask(() => f.drop(1006)))),
      })
      const start = Date.now()
      expect((await caught(t.fetch(page("p"), { patient: true }))).message).toMatch(/no answer within 100 ms/)
      expect(Date.now() - start).toBeLessThan(1000)
      expect(sockets.length).toBeLessThanOrEqual(drops ? 11 : 1)
      t.close()
    }
  })

  describe("a live subscription after a drop", () => {
    /** Loaded on socket 1, which then drops. `later` scripts the ones after it. */
    async function dropped(timeoutMs: number, later: (f: Fake) => void, opts: Partial<TransportOptions> = {}) {
      const x = fakes({ timeoutMs, prepare: (f, n) => void (n > 1 && later(f)), ...opts })
      const a = reader()
      x.t.subscribe("a", "messages", a.handler)
      await x.t.connect()
      x.sockets[0]!.frame({ t: "snap-end", sub: "a", seq: "3" })
      const at = Date.now()
      x.sockets[0]!.drop(1006)
      return { ...x, a, elapsed: () => Date.now() - at }
    }

    it("fails when the peer opens sockets but never says hello", async () => {
      const { t, a, sockets, elapsed } = await dropped(80, (f) => (f.onSend = undefined))
      expect((await a.failed).message).toMatch(/no answer within 80 ms/)
      expect(elapsed()).toBeLessThan(1000)
      await sleep(100)
      expect(sockets.length).toBeLessThanOrEqual(3) // nothing is waiting any more
      t.close()
    })

    it("fails when each new socket says hello and then dies: one limit for all of them", async () => {
      const { t, a, sockets, elapsed } = await dropped(150, (f) => {
        f.onSend = (x) => void (x.t === "hello" ? queueMicrotask(() => f.hello()) : setTimeout(() => f.drop(1006), 20))
      })
      await a.failed
      expect(elapsed()).toBeLessThan(1000)
      expect(sockets.length).toBeGreaterThan(3)
      t.close()
    })

    it("fails when the catch-up never ends, and gives up that socket without calling it healthy", async () => {
      const attempts: Array<number> = []
      const { t, a, sockets } = await dropped(60, () => {}, { reconnectDelay: (n) => (attempts.push(n), 1) })
      await expect.poll(() => sockets.length).toBe(2)
      const realNow = performance.now.bind(performance)
      vi.spyOn(performance, "now").mockImplementation(() => realNow() + 60_000) // it has been open for a minute
      expect((await a.failed).message).toMatch(/no answer within 60 ms/)
      expect(sockets[1]!.closed).toBe(true) // a reload gets another socket, not this silent one
      expect(attempts).toEqual([1, 2])
      t.close()
    })

    it("waits as long as the policy says while no socket opens, then has its whole limit", async () => {
      let down = false
      const link = fakes({ timeoutMs: 300 })
      const open = (link.t as unknown as { open: () => WebSocketLike }).open
      Object.assign(link.t, { open: () => (down ? Promise.reject(new Error("offline")) : open()) })
      const a = reader()
      link.t.subscribe("a", "messages", a.handler)
      await link.t.connect()
      link.sockets[0]!.frame({ t: "snap-end", sub: "a", seq: "3" })
      down = true
      link.sockets[0]!.drop(1006)
      await sleep(400) // past the limit, and still only an outage
      expect(a.errors).toEqual([])
      down = false
      await expect.poll(() => link.sockets[1]?.sent.length).toBe(2)
      await sleep(120)
      link.sockets[1]!.frame({ t: "uptodate", sub: "a", seq: "4" })
      await sleep(320)
      expect(a.errors).toEqual([])
      link.t.close()
    })

    it("is left alone once it has caught up, and the next drop starts a new limit", async () => {
      const { t, a, sockets } = await dropped(300, () => {})
      for (const n of [2, 3]) {
        await expect.poll(() => sockets[n - 1]?.sent.length).toBe(2)
        await sleep(140) // two of these are longer than one limit
        sockets[n - 1]!.frame({ t: "uptodate", sub: "a", seq: String(n + 2) })
        if (n === 2) sockets[1]!.drop(1006)
      }
      await sleep(320)
      expect(sockets.length).toBe(3)
      expect(a.errors).toEqual([])
      t.close()
    })
  })

  it("a handler that throws does not keep the others from hearing", async () => {
    const log = vi.spyOn(console, "error").mockImplementation(() => {})
    const { t, sockets, closed } = fakes({ reconnectDelay: 1 })
    const b = reader()
    t.subscribe("a", "messages", reader({ onError: () => { throw new Error("app") } }).handler)
    t.subscribe("b", "messages", b.handler)
    await t.connect()
    sockets[0]!.drop(4403)
    expect(await b.failed).toBeInstanceOf(TransportClosedError)
    expect(closed.length).toBe(1)
    expect(log).toHaveBeenCalled()
  })

  it("a predicate that cannot be sent is refused at once, and starts no retries", async () => {
    const { t, sockets } = fakes()
    const val = (value: unknown): unknown => ({ type: "func", name: "eq", args: [{ type: "ref", path: ["body"] }, { type: "val", value }] })
    const big = reader()
    t.subscribe("big", "messages", big.handler, val("x".repeat(1_100_000)))
    expect((await big.failed).message).toMatch(/frame too large/)
    const odd = reader()
    t.subscribe("odd", "messages", odd.handler, val(new Map()))
    expect((await odd.failed).message).toMatch(/cannot encode a Map/)
    expect(await caught(t.fetch({ ...page("p"), where: val("x".repeat(1_100_000)) }))).toMatchObject({ message: expect.stringMatching(/too large/) })
    expect(sockets.length).toBe(0)
    t.close()
  })
})

describe("a write is sent again only to the log it was first sent to", () => {
  it("another log: the write ends with an unknown outcome and is not sent", async () => {
    const { t, sockets } = fakes({ greet: false })
    const inFlight = caught(t.sendMut(mut("w")))
    await expect.poll(() => sockets.length).toBe(1)
    sockets[0]!.hello("log-1")
    sockets[0]!.drop(1006)
    await expect.poll(() => sockets.length).toBe(2)
    const unsent = t.sendMut(mut("new")) // never sent to log-1, so it may go to log-2
    sockets[1]!.hello("log-2")

    const e = await inFlight
    expect(e).toBeInstanceOf(ConnectionLostError)
    expect(e.message).toMatch(/log changed/)
    expect(sockets[1]!.sent.slice(1)).toEqual([mut("new")])
    sockets[1]!.frame({ t: "committed", txId: "new" })
    await unsent
    t.close()
  })

  it("a recreated object keeps its new rows when a command from its past was in flight", async () => {
    // Astra's run on main: the receipt of `clearMessages` was lost, the storage was
    // recreated, and the resend deleted rows the caller had never seen.
    const room = `log-recreated-${crypto.randomUUID()}`
    await exec(room, "INSERT INTO messages(id, body) VALUES ('old', 'x')")
    let swallowed = 0
    const t = realTransport(room, (ws) => ({
      send: (d) => ws.send(d),
      close: (code, reason) => ws.close(code, reason),
      addEventListener: (type, l) =>
        ws.addEventListener(type as "message", (e) => {
          const isReceipt = type === "message" && codec.decode(e.data as ArrayBuffer).t === "committed"
          if (isReceipt && ++swallowed) return
          l(e as never)
        }),
      removeEventListener: () => {},
    }))
    const cleared = caught(t.call.clearMessages(undefined as never))
    await expect.poll(() => swallowed).toBe(1)

    await runInDurableObject(stubFor(room), async (_i, s) => {
      await s.storage.deleteAll()
      s.abort("recreated")
    }).catch(() => {})
    await exec(room, "INSERT INTO messages(id, body) VALUES ('n1', 'x'), ('n2', 'x')")

    expect(await cleared).toBeInstanceOf(ConnectionLostError)
    await runInDurableObject(stubFor(room), (_i, s) => {
      expect(s.storage.sql.exec("SELECT id FROM messages ORDER BY id").toArray()).toEqual([{ id: "n1" }, { id: "n2" }])
    })
    t.close()
  })
})

describe("a write is never sent after its time limit", () => {
  // A suspended tab or a busy main thread runs its timers late, so a hello can come first.
  for (const sentBefore of [false, true]) {
    for (const first of ["hello", "timer"]) {
      it(`${sentBefore ? "sent once before" : "never sent"}, the ${first} comes first`, async () => {
        vi.useFakeTimers()
        try {
          const { t, sockets } = fakes({ greet: false, timeoutMs: 1_000, reconnectDelay: () => 900 })
          const ended: Array<any> = []
          void caught(t.sendMut(mut("w"))).then((e) => ended.push(e))
          await vi.advanceTimersByTimeAsync(0)
          if (sentBefore) sockets[0]!.hello()
          sockets[0]!.drop(1006)
          await vi.advanceTimersByTimeAsync(900)
          const later = t.sendMut(mut("later")) // it has time left, so the same hello sends it
          if (first === "hello") vi.setSystemTime(Date.now() + 101)
          else await vi.advanceTimersByTimeAsync(101)
          sockets[1]!.hello()
          await vi.advanceTimersByTimeAsync(0)

          expect(sockets[1]!.sent.slice(1)).toEqual([mut("later")])
          sockets[1]!.frame({ t: "committed", txId: "later" })
          await later
          expect(ended).toEqual([expect.any(Error)])
          expect(ended[0] instanceof ConnectionLostError).toBe(sentBefore)
          expect(ended[0].message).toMatch(sentBefore ? /outcome unknown$/ : /it was never sent$/)
          expect(vi.getTimerCount()).toBe(0) // the entry and its timer went together
          t.close()
        } finally {
          vi.useRealTimers()
        }
      })
    }
  }

  it("a command resumed after its receipt has expired does not run a second time", async () => {
    const room = `overdue-${crypto.randomUUID()}`
    await exec(room, "INSERT INTO messages(id, body) VALUES ('old', 'x')")
    let reconnect!: () => void
    const online = new Promise<void>((r) => (reconnect = r))
    let lost = false
    const t = new WebSocketTransport<TestApi>({
      url: "unused",
      reconnectDelay: () => 5,
      open: async () => {
        if (lost) await online
        const ws = await upgrade(room)
        ws.accept()
        return {
          send: (d) => ws.send(d),
          close: () => ws.close(),
          addEventListener: (type, l) =>
            ws.addEventListener(type as "message", (e) => {
              if (type !== "message" || lost || codec.decode(e.data as ArrayBuffer).t !== "committed") return l(e as never)
              lost = true // the connection dies with the receipt on its way
              void runInDurableObject(stubFor(room), (_i, s) => s.getWebSockets().forEach((x) => x.close(1011)))
            }),
          removeEventListener: () => {},
        }
      },
    })
    const cleared = caught(t.call.clearMessages(undefined as never))
    await expect.poll(() => lost).toBe(true)

    const now = Date.now
    vi.spyOn(Date, "now").mockImplementation(() => now() + 3 * 3_600_000) // the laptop slept, and no timer ran
    const other = realTransport(room)
    const receipts = () => runInDurableObject(stubFor(room), (_i, s) => s.storage.sql.exec("SELECT tx_id FROM _sync_seen_tx").toArray())
    expect((await receipts()).length).toBe(1)
    await other.call.echo(1) // another client's write sweeps the expired receipt
    await expect.poll(async () => (await receipts()).length).toBe(0)
    await exec(room, "INSERT INTO messages(id, body) VALUES ('n1', 'x'), ('n2', 'x')")
    reconnect()

    expect(await cleared).toBeInstanceOf(ConnectionLostError)
    await runInDurableObject(stubFor(room), (_i, s) => {
      expect(s.storage.sql.exec("SELECT id FROM messages ORDER BY id").toArray()).toEqual([{ id: "n1" }, { id: "n2" }])
    })
    other.close()
    t.close()
  })
})

describe("storage deleted under a live socket", () => {
  it("the client is made to reconnect, and gets the new object's rows", async () => {
    const room = `log-deleted-${crypto.randomUUID()}`
    await exec(room, "INSERT INTO messages(id, body) VALUES ('o1', 'x'), ('o2', 'x'), ('o3', 'x')")
    const t = realTransport(room)
    const c = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (m) => m.id }))
    await c.preload()
    expect(c.size).toBe(3)
    await runInDurableObject(stubFor(room), (_i, s) => s.storage.deleteAll())
    await evictDurableObject(stubFor(room))
    await exec(room, "INSERT INTO messages(id, body) VALUES ('n1', 'x')")
    await expect.poll(() => [...c.keys()]).toEqual(["n1"])
    t.close()
  })
})

describe("through real collections", () => {
  const eager = (t: WebSocketTransport<TestApi>, table: "messages" | "files" = "messages") =>
    createCollection(doCollectionOptions({ transport: t, table, getKey: (r: { id: string }) => r.id }))
  const onDemand = (t: WebSocketTransport<TestApi>) =>
    createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (m) => m.id, syncMode: "on-demand" }))
  const query = (c: ReturnType<typeof onDemand>, body: string) =>
    createLiveQueryCollection((q) => q.from({ m: c }).where(({ m }) => eq(m.body, body)))

  it("access revoked: loads in flight reject, rows already shown stay with an error, and a new transport recovers", async () => {
    const room = `coll-revoked-${crypto.randomUUID()}`
    await exec(room, "INSERT INTO messages(id, body) VALUES ('a', 'x')")
    let hold = false
    const t = new WebSocketTransport<TestApi>({
      url: "unused",
      open: async () => {
        const ws = await upgrade(room)
        ws.accept()
        return {
          send: (d) => ws.send(d),
          close: (code, reason) => ws.close(code, reason),
          addEventListener: (type, l) =>
            ws.addEventListener(type as "message", (e) => {
              if (type !== "message" || !hold) l(e as never)
            }),
          removeEventListener: () => {},
        }
      },
    })
    const shown = eager(t)
    await shown.preload()
    const source = onDemand(t)
    const loaded = query(source, "x")
    await loaded.preload()
    hold = true // the server's answers to what follows are on the way
    const loading = caught(eager(t, "files").preload())
    const querying = caught(query(source, "y").preload())
    const subs = () => runInDurableObject(stubFor(room), (_i, s) => s.storage.sql.exec("SELECT * FROM _sync_subs").toArray().length)
    await expect.poll(subs).toBe(4) // the two loaded ones and these two

    await runInDurableObject(stubFor(room), (_i, s) => s.getWebSockets().forEach((ws) => ws.close(4403, "revoked")))
    expect((await loading).message).toMatch(/4403: revoked/)
    expect((await querying).message).toMatch(/4403: revoked/)
    expect(shown.status).toBe("ready")
    expect(shown.get("a")).toMatchObject({ body: "x" })
    expect(shown.health.hasErrors).toBe(true)
    expect(source.health.hasErrors).toBe(true)

    const next = eager(realTransport(room))
    await next.preload()
    expect(next.get("a")).toMatchObject({ body: "x" })
  })

  it("an on-demand query that waits for another's rows and then for its own page has one time limit", async () => {
    // The list's snapshot covers the narrower query, which then asks for its page.
    // The snapshot takes most of the limit and the page never comes.
    const { t, sockets } = fakes({ timeoutMs: 400 })
    const source = onDemand(t as unknown as WebSocketTransport<TestApi>)
    const list = query(source, "x")
    const detail = createLiveQueryCollection((q) =>
      q.from({ m: source }).where(({ m }) => eq(m.body, "x")).where(({ m }) => eq(m.id, "a")),
    )
    const start = Date.now()
    const listed = list.preload()
    const waiting = caught(detail.preload())
    await expect.poll(() => sockets[0]?.sent.some((f) => f.t === "sub")).toBe(true)
    await sleep(250)
    const sub = sockets[0]!.sent.find((f) => f.t === "sub") as Extract<ClientFrame, { t: "sub" }>
    sockets[0]!.frame({ t: "snap-end", sub: sub.subId, seq: "1" })
    await listed
    await expect.poll(() => sockets[0]!.sent.some((f) => f.t === "fetch")).toBe(true)
    expect((await waiting).message).toMatch(/no answer within 400 ms/)
    expect(Date.now() - start).toBeLessThan(550) // two limits would be 650
    t.close()
  })

  it("a collection the server stops serving fails, and its neighbour on the socket keeps working", async () => {
    // The object wakes with a schema that no longer has the collection of a live
    // subscription. Simulated on the stored row, before the wake.
    const room = `coll-dropped-${crypto.randomUUID()}`
    await exec(room, "INSERT INTO messages(id, body) VALUES ('a', 'x')")
    const t = realTransport(room)
    const messages = onDemand(t)
    const files = eager(t, "files")
    const q = query(messages, "x")
    await Promise.all([q.preload(), files.preload()])
    await exec(room, "UPDATE _sync_subs SET collection = 'gone' WHERE collection = 'messages'")
    await evictDurableObject(stubFor(room))
    await t.sendMut({ t: "mut", txId: "w", collection: "files", ops: [{ type: "insert", key: "f", cols: { id: "f", name: "n" } }] })

    await expect.poll(() => messages.health.hasErrors).toBe(true)
    expect(files.get("f" as never)).toMatchObject({ name: "n" })
    expect(files.health.hasErrors).toBe(false)
    t.close()
  })
})

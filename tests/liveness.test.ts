import { env, evictDurableObject, SELF } from "cloudflare:test"
import { afterEach, describe, expect, it, vi } from "vitest"
import { ConnectionLostError, type SubHandler, TransportClosedError, type WebSocketLike } from "../src/client/transport.ts"
import { createFrameCodec } from "../src/wire/frame-codec.ts"
import { type ClientFrame, PROTOCOL_VERSION, type ServerFrame } from "../src/wire/frames.ts"
import { fakes } from "./fake-socket.ts"
import { wakes } from "./test-worker.ts"

// WHY (docs/contract.md lines 7, 10 and 14): the client notices by itself that the
// network died or came back. The first two were found by driving the examples in
// Chromium behind a proxy that cuts the connection.

const codec = createFrameCodec()
const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms))
afterEach(() => {
  vi.useRealTimers()
  vi.restoreAllMocks()
})

const handler = (log: Array<string>, name = ""): SubHandler => ({
  onSnapshot: () => void log.push(`${name}snapshot`),
  onChanges: () => void log.push(`${name}changes`),
  onError: (e) => void log.push(`${name}ended: ${e.message}`),
})
const mut = (txId: string): Extract<ClientFrame, { t: "mut" }> => ({
  t: "mut",
  txId,
  collection: "messages",
  ops: [{ type: "insert", key: txId, cols: { id: txId, body: "x" } }],
})
const caught = (p: Promise<unknown>): Promise<any> => p.then(() => "resolved", (e: unknown) => e)
const subs = (sent: Array<ClientFrame>): number => sent.filter((f) => f.t === "sub").length

/** Fakes whose dials fail while `link.down`. */
function flaky(opts: Parameters<typeof fakes>[0] = {}) {
  const x = fakes(opts)
  const link = { down: true, dials: 0 }
  const inner = x.t as unknown as { open: () => WebSocketLike }
  const { open } = inner
  inner.open = () => {
    link.dials++
    if (link.down) throw new Error("offline")
    return open()
  }
  return { ...x, link }
}

describe("a catch-up's time limit", () => {
  it("does not count a backoff, so a second drop is retried before the feed is given up", async () => {
    // The default backoff grows to 30 s and the limit is 10 s. The numbers keep that shape.
    const log: Array<string> = []
    const { t, sockets } = fakes({ timeoutMs: 100, reconnectDelay: (attempt) => (attempt === 1 ? 1 : 160) })
    t.subscribe("s", "messages", handler(log))
    await expect.poll(() => subs(sockets[0]?.sent ?? [])).toBe(1)
    sockets[0]!.frame({ t: "snap-end", sub: "s", seq: "1" })
    sockets[0]!.drop(1006)
    await expect.poll(() => subs(sockets[1]?.sent ?? [])).toBe(1)
    sockets[1]!.drop(1006) // the network flaps once more, and is good from here on

    await expect.poll(() => subs(sockets[2]?.sent ?? [])).toBe(1)
    sockets[2]!.frame({ t: "uptodate", sub: "s", seq: "2" })
    await sleep(120)
    expect({ log, dials: sockets.length }).toEqual({ log: ["snapshot"], dials: 3 })
    t.close()
  })

  it("does not count a backoff after a socket that died before its hello", async () => {
    const log: Array<string> = []
    const { t, sockets } = fakes({
      timeoutMs: 100,
      reconnectDelay: (attempt) => (attempt === 1 ? 1 : 160),
      prepare: (f, n) => void (n === 2 && (f.onSend = () => queueMicrotask(() => f.drop(1006)))),
    })
    t.subscribe("s", "messages", handler(log))
    await expect.poll(() => subs(sockets[0]?.sent ?? [])).toBe(1)
    sockets[0]!.frame({ t: "snap-end", sub: "s", seq: "1" })
    sockets[0]!.drop(1006)
    await expect.poll(() => subs(sockets[2]?.sent ?? [])).toBe(1)
    expect(log).toEqual(["snapshot"])
    t.close()
  })

  it("is used up by about ten sockets that say hello and drop at once", async () => {
    // Each is open for no time at all, so counting only that would retry for ever with no sign.
    vi.useFakeTimers()
    const log: Array<string> = []
    const { t, sockets } = fakes({
      prepare: (f, n) => {
        if (n > 1) f.onSend = (x) => queueMicrotask(() => (x.t === "hello" ? f.hello() : f.drop(1011)))
      },
    })
    t.subscribe("s", "messages", handler(log))
    await vi.advanceTimersByTimeAsync(0)
    sockets[0]!.frame({ t: "snap-end", sub: "s", seq: "1" })
    sockets[0]!.drop(1006)
    await vi.advanceTimersByTimeAsync(5) // a few drops in a row are no reason to give up
    expect(sockets.length).toBeGreaterThan(3)
    expect(log).toEqual(["snapshot"])
    await vi.advanceTimersByTimeAsync(1_000)
    expect(log).toEqual(["snapshot", expect.stringMatching(/^ended: .*no answer within 10000 ms/)])
    expect(sockets.length).toBeGreaterThanOrEqual(10)
    expect(sockets.length).toBeLessThanOrEqual(13)
    t.close()
  })

  it("ends every subscription that waited as long, and not the others", async () => {
    const log: Array<string> = []
    const { t, sockets } = fakes({ timeoutMs: 200, reconnectDelay: () => 1 })
    for (const s of ["a", "b", "c"]) t.subscribe(s, "messages", handler(log, `${s} `))
    await expect.poll(() => subs(sockets[0]?.sent ?? [])).toBe(3)
    for (const sub of ["a", "b", "c"]) sockets[0]!.frame({ t: "snap-end", sub, seq: "1" })
    log.length = 0
    sockets[0]!.drop(1006)
    await expect.poll(() => subs(sockets[1]?.sent ?? [])).toBe(3)
    await sleep(100)
    sockets[1]!.frame({ t: "uptodate", sub: "c", seq: "1" }) // c has its answer, a and b wait on
    sockets[1]!.drop(1006)
    await expect.poll(() => log.length).toBe(2)
    expect(log).toEqual([expect.stringMatching(/^a ended: .* within 200 ms$/), expect.stringMatching(/^b ended: .* within 200 ms$/)])

    await expect.poll(() => subs(sockets[3]?.sent ?? [])).toBe(1) // only c is still there
    sockets[3]!.frame({ t: "uptodate", sub: "c", seq: "1" })
    await sleep(220)
    expect(log.length).toBe(2)
    t.close()
  })
})

describe("heartbeat", () => {
  const live = async (opts: Parameters<typeof fakes>[0]) => {
    vi.useFakeTimers()
    const log: Array<string> = []
    const x = fakes(opts)
    x.t.subscribe("s", "messages", handler(log))
    await vi.advanceTimersByTimeAsync(0)
    x.sockets[0]!.frame({ t: "snap-end", sub: "s", seq: "1" })
    return { ...x, log }
  }

  it("a socket that died without a close event is replaced, and the feed and a write in flight go on", async () => {
    const { t, sockets, log } = await live({ ping: true })
    await vi.advanceTimersByTimeAsync(24_999)
    expect(sockets[0]!.texts).toEqual([])
    const write = t.sendMut(mut("w")) // into the dead socket
    await vi.advanceTimersByTimeAsync(1)
    expect(sockets[0]!.texts).toEqual(["ping"])
    // Its limit is 10 s too, so one a little later is what outlives the socket.
    const failed = caught(write)
    await vi.advanceTimersByTimeAsync(5_000)
    const later = t.sendMut(mut("later"))
    await vi.advanceTimersByTimeAsync(4_999)
    expect(sockets.length).toBe(1)
    await vi.advanceTimersByTimeAsync(10)
    expect(await failed).toBeInstanceOf(ConnectionLostError)
    expect(sockets[0]!.closed).toBe(true)
    expect(sockets[1]!.sent.slice(1)).toMatchObject([{ t: "sub", token: { logId: "log-1", seq: "1" } }, { t: "mut", txId: "later" }])
    sockets[1]!.frame({ t: "uptodate", sub: "s", seq: "2" })
    sockets[1]!.frame({ t: "committed", txId: "later" })
    await later
    expect(log).toEqual(["snapshot"])
    t.close()
    expect(vi.getTimerCount()).toBe(0)
  })

  it("a ping waits for 25 s with nothing received, and any answer keeps the socket", async () => {
    const { t, sockets } = await live({ ping: true })
    await vi.advanceTimersByTimeAsync(20_000)
    sockets[0]!.frame({ t: "uptodate", seq: "2" })
    await vi.advanceTimersByTimeAsync(24_999)
    expect(sockets[0]!.texts).toEqual([])
    await vi.advanceTimersByTimeAsync(1)
    for (let pings = 1; pings < 5; pings++) {
      expect(sockets[0]!.texts.length).toBe(pings)
      await vi.advanceTimersByTimeAsync(9_000)
      if (pings % 2) sockets[0]!.text("pong")
      else sockets[0]!.frame({ t: "uptodate", seq: "3" }) // a frame proves as much
      await vi.advanceTimersByTimeAsync(25_000)
    }
    expect(sockets.length).toBe(1)
    expect(sockets[0]!.closed).toBe(false)
    t.close()
  })

  it("a server that does not answer pings gets none, and its quiet socket is kept", async () => {
    const { t, sockets } = await live({ ping: false })
    await vi.advanceTimersByTimeAsync(300_000)
    expect(sockets[0]!.texts).toEqual([])
    expect(sockets.length).toBe(1)
    t.close()
  })

  it("the server's hello says whether it answers pings", async () => {
    for (const [path, ping] of [["/sync/R", true], ["/host/R/_sync", false], ["/host-optin/R/_sync", true]] as const) {
      const url = `https://example.com${path.replace("R", `ping-${crypto.randomUUID()}`)}`
      const ws = (await SELF.fetch(url, { headers: { Upgrade: "websocket" } })).webSocket!
      const hello = new Promise<ServerFrame>((r) =>
        ws.addEventListener("message", (e) => r(codec.decode(e.data as ArrayBuffer) as ServerFrame), { once: true }),
      )
      ws.accept()
      ws.send(codec.encode({ t: "hello", v: PROTOCOL_VERSION }))
      expect(await hello, path).toMatchObject({ t: "hello", ping })
      ws.close()
    }
  })

  it("a ping does not wake a hibernating object", async () => {
    const room = `ping-hibernate-${crypto.randomUUID()}`
    const id = env.SYNC_DO.idFromName(room)
    const ws = (await SELF.fetch(`https://example.com/sync/${room}`, { headers: { Upgrade: "websocket" } })).webSocket!
    const next = (): Promise<unknown> => new Promise((r) => ws.addEventListener("message", (e) => r(e.data), { once: true }))
    ws.accept()
    let reply = next()
    ws.send(codec.encode({ t: "hello", v: PROTOCOL_VERSION }))
    await reply
    await evictDurableObject(env.SYNC_DO.get(id))
    expect(wakes.get(id.toString())).toBe(1)

    reply = next()
    ws.send("ping")
    expect(await reply).toBe("pong")
    expect(wakes.get(id.toString())).toBe(1)

    reply = next()
    ws.send(codec.encode({ t: "sub", subId: "s", collection: "messages" })) // a frame does wake it
    await reply
    expect(wakes.get(id.toString())).toBe(2)
    ws.close()
  })
})

describe("a write made with no connection", () => {
  it("waits through failed dials and is sent once, on the first socket that opens", async () => {
    const { t, sockets, link } = flaky({ timeoutMs: 1_000, reconnectDelay: () => 5 })
    const write = t.sendMut(mut("w"))
    await expect.poll(() => link.dials).toBeGreaterThan(3)
    link.down = false
    await expect.poll(() => sockets[0]?.sent.length).toBe(2)
    expect(sockets[0]!.sent[1]).toEqual(mut("w"))
    sockets[0]!.frame({ t: "committed", txId: "w" })
    await write
    t.close()
  })

  it("ends at its one time limit, with an error that says it was never sent", async () => {
    const { t, link } = flaky({ timeoutMs: 80, reconnectDelay: () => 5 })
    const start = Date.now()
    const e = await caught(t.sendMut(mut("w")))
    expect(e).not.toBeInstanceOf(ConnectionLostError)
    expect(e.message).toBe("write 'w' had no answer within 80 ms (not connected: offline); it was never sent")
    expect(Date.now() - start).toBeLessThan(500)
    const { dials } = link
    await sleep(40)
    expect(link.dials).toBeLessThanOrEqual(dials + 1) // nothing waits any more, so nothing dials
    t.close()
  })

  it("ends at once with a denial or close()", async () => {
    for (const how of ["denial", "close"]) {
      const { t, sockets, link } = flaky({ greet: false, reconnectDelay: () => 5 })
      const write = caught(t.sendMut(mut("w")))
      await expect.poll(() => link.dials).toBeGreaterThan(1)
      if (how === "close") t.close()
      else {
        link.down = false
        await expect.poll(() => sockets.length).toBe(1)
        sockets[0]!.drop(4403, "denied")
      }
      expect(await write).toBeInstanceOf(TransportClosedError)
    }
  })
})

describe("the browser's online event", () => {
  const online = (): boolean => globalThis.dispatchEvent(new Event("online"))

  it("dials at once when a dial is waiting in backoff", async () => {
    const { t, sockets, link } = flaky({ timeoutMs: 1_000, reconnectDelay: () => 60_000 })
    const write = t.sendMut(mut("w"))
    await expect.poll(() => link.dials).toBe(1)
    await sleep(20)
    link.down = false
    online()
    await expect.poll(() => sockets[0]?.sent.length).toBe(2)
    sockets[0]!.frame({ t: "committed", txId: "w" })
    await write
    online() // connected: there is nothing to do
    await sleep(20)
    expect(link.dials).toBe(2)
    t.close()
  })

  it("does nothing after close(), and leaves no listener behind", async () => {
    const add = vi.spyOn(globalThis, "addEventListener")
    const remove = vi.spyOn(globalThis, "removeEventListener")
    const { t, link } = flaky({ reconnectDelay: () => 60_000 })
    const write = caught(t.sendMut(mut("w")))
    await expect.poll(() => add.mock.calls.length).toBe(1)
    t.close()
    await write
    expect(remove.mock.calls).toEqual(add.mock.calls)
    online()
    await sleep(20)
    expect(link.dials).toBe(1)
  })

  it("is not needed: a global without events still retries", async () => {
    vi.stubGlobal("addEventListener", undefined)
    vi.stubGlobal("removeEventListener", undefined)
    try {
      const { t, link } = flaky({ timeoutMs: 40, reconnectDelay: () => 5 })
      await caught(t.sendMut(mut("w")))
      expect(link.dials).toBeGreaterThan(1)
      t.close()
    } finally {
      vi.unstubAllGlobals()
    }
  })
})

import { BTreeIndex, createCollection, createLiveQueryCollection, gt } from "@tanstack/db"
import { env, runInDurableObject, SELF } from "cloudflare:test"
import { describe, expect, it } from "vitest"
import { doCollectionOptions } from "../src/client/do-collection.ts"
import { type Transport, WebSocketTransport, type WebSocketLike } from "../src/client/transport.ts"
import { createFrameCodec } from "../src/wire/frame-codec.ts"
import type { ServerFrame } from "../src/wire/frames.ts"
import { type Fake, fakes } from "./fake-socket.ts"
import type { TestApi } from "./test-worker.ts"

// WHY (contract lines 2 and 14): a limited on-demand list asks for the row that takes the
// place of one that left. When that request failed because the connection went, core asked
// again for less than a second, and then never. The list stayed short or took no change any
// more, while the collection under it was right. Found in Chromium on examples/board,
// 2026-12-24. So a page waits for the connection, as the catch-up of its list does.
interface Row { id: string; n: number }
type Api = { collections: { rows: { __row?: Row } } }

async function list() {
  const server = new Map([1, 2, 3, 4, 5, 6].map((n) => [`r${n}`, { id: `r${n}`, n }]))
  const link = { down: false, pages: true }
  const x = fakes({
    timeoutMs: 100,
    prepare: (f) => {
      const greet = f.onSend!
      f.onSend = (m) => {
        greet(m)
        const all = [...server.values()].sort((a, b) => b.n - a.n)
        queueMicrotask(() => {
          if (m.t === "sub" && m.token) f.frame({ t: "uptodate", sub: m.subId, seq: m.token.seq }) // nothing was missed
          else if (m.t === "sub") {
            for (const row of all.slice(0, m.limit)) f.frame({ t: "snap", sub: m.subId, row })
            f.frame({ t: "snap-end", sub: m.subId, seq: "1" })
          } else if (m.t === "fetch" && link.pages) f.frame({ t: "page", fetchId: m.fetchId, rows: all })
        })
      }
    },
  })
  const inner = x.t as unknown as { open: () => WebSocketLike }
  const { open } = inner
  inner.open = () => {
    if (link.down) throw new Error("offline")
    return open()
  }
  const rows = createCollection(doCollectionOptions<Api, "rows">({ transport: x.t as unknown as Transport<Api>, table: "rows", getKey: (r) => r.id, syncMode: "on-demand" }))
  rows.createIndex((r) => r.n, { indexType: BTreeIndex })
  const top = createLiveQueryCollection((q) => q.from({ r: rows }).orderBy(({ r }) => r.n, "desc").limit(2))
  await top.preload()
  const shown = () => top.toArray.map((r) => r.id).join()
  /** Another user changes a row: the object tells every live subscription. */
  const change = (s: Fake, key: string, cols: Row | null) => {
    cols ? server.set(key, cols) : server.delete(key)
    for (const f of s.sent) if (f.t === "sub") s.frame({ t: "d", sub: f.subId, op: cols ? "update" : "delete", key, cols: cols ?? undefined, seq: "2" } as never)
    s.frame({ t: "uptodate", seq: "2" })
  }
  const reconnected = async () => {
    const n = x.sockets.length
    link.down = false
    link.pages = true
    await expect.poll(() => x.sockets.length).toBeGreaterThan(n)
    await new Promise((r) => setTimeout(r, 30))
    return x.sockets.at(-1)!
  }
  return { ...x, link, rows, shown, change, reconnected }
}

it("a drop while the list waits for its next row: it is right and live after the reconnect", async () => {
  const { t, sockets, link, shown, change, reconnected } = await list()
  expect(shown()).toBe("r6,r5")
  link.pages = false
  change(sockets.at(-1)!, "r6", null)
  await expect.poll(() => sockets.at(-1)!.sent.some((f) => f.t === "fetch")).toBe(true)
  link.down = true
  sockets.at(-1)!.drop(1006)
  const s = await reconnected()
  const back = shown()
  change(s, "r1", { id: "r1", n: 20 })
  await new Promise((r) => setTimeout(r, 30))
  t.close()
  expect([back, shown()]).toEqual(["r5,r4", "r1,r5"])
})

it("a write that failed offline leaves the list, and the list is live after the reconnect", async () => {
  const { t, sockets, link, rows, shown, change, reconnected } = await list()
  link.down = true
  sockets.at(-1)!.drop(1006)
  const tx = rows.insert({ id: "mine", n: 9 })
  expect(shown()).toBe("mine,r6")
  await expect(tx.when("settled")).rejects.toThrow("it was never sent")
  expect(rows.has("mine")).toBe(false)
  const s = await reconnected()
  const back = shown()
  change(s, "r1", { id: "r1", n: 20 })
  await new Promise((r) => setTimeout(r, 30))
  t.close()
  expect([back, shown()]).toEqual(["r6,r5", "r1,r6"])
})

describe("against a real object", () => {
  const LIMIT = 400
  /** Longer than the time limit, and than the two retries core makes by itself, 250 ms
   *  and 500 ms after a failure. */
  const OUTAGE = 1000
  const codec = createFrameCodec()
  const sort = { direction: "asc", nulls: "first", stringSort: "lexical" } as const

  /** Rows 01 to 09, and a transport whose dials fail while `down`. While `pages` is
   *  false, the answer to a page request is lost on the way. After `answers` more
   *  snapshots or catch-ups, everything the object sends is lost. */
  async function board() {
    const room = `page-drop-${crypto.randomUUID()}`
    const stub = env.SYNC_DO.get(env.SYNC_DO.idFromName(room))
    const write = (statement: string) =>
      runInDurableObject(stub, (instance, s) => {
        s.storage.sql.exec(statement)
        ;(instance as unknown as { drainAndBroadcast(): void }).drainAndBroadcast()
      })
    await write("INSERT INTO messages(id,body) VALUES " + [1, 2, 3, 4, 5, 6, 7, 8, 9].map((n) => `('m${n}','0${n}')`).join())
    const link = { down: false, pages: true, lostPages: 0, answers: Infinity, dials: 0 }
    const t = new WebSocketTransport<TestApi>({
      url: "unused",
      timeoutMs: LIMIT,
      reconnectDelay: () => 5,
      open: async () => {
        link.dials++
        if (link.down) throw new Error("offline")
        const ws = (await SELF.fetch(`https://example.com/sync/${room}`, { headers: { Upgrade: "websocket" } })).webSocket!
        ws.accept()
        return {
          send: (d) => ws.send(d),
          close: (code, reason) => ws.close(code, reason),
          addEventListener: (type, l) =>
            ws.addEventListener(type as "message", (e) => {
              const f = type === "message" && typeof e.data !== "string" ? (codec.decode(e.data as ArrayBuffer) as ServerFrame) : null
              if (f?.t === "page" && !link.pages) return void link.lostPages++
              if (f && f.t !== "hello" && link.answers <= 0) return
              if (f?.t === "uptodate" || f?.t === "snap-end") link.answers--
              l(e as never)
            }),
          removeEventListener: () => {},
        } satisfies WebSocketLike
      },
    })
    const rows = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (m) => m.id, syncMode: "on-demand" }))
    rows.createIndex((m) => m.body, { indexType: BTreeIndex, options: { compareOptions: sort } })
    const cut = async (): Promise<void> => {
      link.down = true
      await runInDurableObject(stub, (_i, s) => s.getWebSockets().forEach((ws) => ws.close(1001, "gone")))
      await expect.poll(() => (t as unknown as { ws: unknown }).ws).toBeNull()
    }
    const restore = (): void => {
      link.pages = true
      link.answers = Infinity
      link.down = false
    }
    return { t, stub, rows, write, link, cut, restore }
  }
  type Board = Awaited<ReturnType<typeof board>>
  const first = (b: Board, limit: number, from = "00") =>
    createLiveQueryCollection((q) => q.from({ m: b.rows }).where(({ m }) => gt(m.body, from)).orderBy(({ m }) => m.body, sort).limit(limit))
  const shown = (q: ReturnType<typeof first>): string => q.toArray.map((m) => m.body).join()
  const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms))
  /** The list is right, still takes changes, and nothing says otherwise. */
  const healed = async (b: Board, q: ReturnType<typeof first>, want: string): Promise<void> => {
    // Ends before the test's own time limit does, so a failure shows this state.
    const { subs, pages } = b.t as unknown as { subs: Map<string, unknown>; pages: Map<string, unknown> }
    const state = () => ({ shown: shown(q), errors: [...q.health.sources, q.health].map((h) => (h.error ?? h.failureReason)?.message), subs: subs.size, waits: pages.size })
    await expect.poll(state, { timeout: 2000 }).toEqual({ shown: want, errors: [undefined, undefined], subs: expect.any(Number), waits: expect.any(Number) })
  }

  it("a short drop", async () => {
    const b = await board()
    const list = first(b, 3)
    await list.preload()
    b.link.pages = false
    await b.write("DELETE FROM messages WHERE id='m1'")
    await expect.poll(() => b.link.lostPages).toBeGreaterThan(0)
    await b.cut()
    b.restore()
    await healed(b, list, "02,03,04")
    await b.write("UPDATE messages SET body='011' WHERE id='m9'")
    await healed(b, list, "011,02,03")
    b.t.close()
  })

  it("an outage longer than the time limit", async () => {
    const b = await board()
    const list = first(b, 3)
    await list.preload()
    b.link.pages = false
    await b.write("DELETE FROM messages WHERE id='m1'")
    await expect.poll(() => b.link.lostPages).toBeGreaterThan(0)
    await b.cut()
    await sleep(OUTAGE)
    b.restore()
    await healed(b, list, "02,03,04")
    await b.write("DELETE FROM messages WHERE id='m3'")
    await healed(b, list, "02,04,05")
    b.t.close()
  })

  it("a second outage longer than the time limit, right after the connection was back", async () => {
    // The answers to the new loads are lost with the socket. They must not become
    // first reads that run out of time, or nobody would ask for these rows again.
    const b = await board()
    const list = first(b, 3)
    await list.preload()
    b.link.pages = false
    await b.write("DELETE FROM messages WHERE id='m1'")
    await expect.poll(() => b.link.lostPages).toBeGreaterThan(0)
    await b.cut()
    await sleep(OUTAGE)
    b.link.answers = 1 // back, but only for the catch-up: every later answer is lost
    b.link.down = false
    await expect.poll(() => b.link.answers).toBe(0)
    await sleep(50)
    await b.cut()
    await sleep(OUTAGE)
    b.restore()
    await healed(b, list, "02,03,04")
    b.t.close()
  })

  it("a drop while the list loads older rows", async () => {
    const b = await board()
    const list = first(b, 3)
    await list.preload()
    await sleep(20) // a click comes after the list has shown
    b.link.pages = false
    // A window move that fails would freeze the list in core until the next move, also
    // after everything has loaded again. So it must not fail for this.
    let outcome = "waiting"
    void Promise.resolve(
      (list as unknown as { utils: { setWindow: (w: { offset: number; limit: number }) => true | Promise<void> } }).utils.setWindow({ offset: 0, limit: 5 }),
    ).then(() => (outcome = "loaded"), () => (outcome = "failed"))
    await expect.poll(() => b.link.lostPages).toBeGreaterThan(0)
    await b.cut()
    await sleep(OUTAGE)
    expect(outcome).toBe("waiting")
    b.restore()
    await healed(b, list, "01,02,03,04,05")
    expect(outcome).toBe("loaded")
    await b.write("DELETE FROM messages WHERE id='m1'")
    await healed(b, list, "02,03,04,05,06")
    b.t.close()
  })

  it("two limited lists of one collection, on subscriptions of their own", async () => {
    const b = await board()
    const [low, high] = [first(b, 2), first(b, 2, "05")]
    await high.preload()
    await low.preload()
    expect([shown(low), shown(high)]).toEqual(["01,02", "06,07"])
    b.link.pages = false
    await b.write("DELETE FROM messages WHERE id IN ('m1','m6')")
    await expect.poll(() => b.link.lostPages).toBeGreaterThan(1)
    await b.cut()
    await sleep(OUTAGE)
    b.restore()
    await healed(b, low, "02,03")
    await healed(b, high, "07,08")
    b.t.close()
  })

  it("a connection that died without a close: the page's time limit finds out", async () => {
    const b = await board()
    const list = first(b, 3)
    await list.preload()
    const { ws } = b.t as unknown as { ws: unknown }
    b.link.pages = false // the socket stays open, and nothing answers
    await b.write("DELETE FROM messages WHERE id='m1'")
    await expect.poll(() => (b.t as unknown as { ws: unknown }).ws).not.toBe(ws)
    b.restore()
    await healed(b, list, "02,03,04")
    b.t.close()
  })

  // A list that shows its rows can wait for the next ones. A query with nothing to show
  // yet cannot: its app would show a spinner for as long as the outage lasts, and no
  // error. Another list's subscription may answer its reads, and it may need more than one.
  describe("a query's first result has a time limit on the clock, also with no connection", () => {
    /** How the first load of `q` ends, or "pending". */
    const outcome = (q: { preload: () => Promise<void> }): (() => string) => {
      let state = "pending"
      q.preload().then(() => (state = "loaded"), (e: Error) => (state = e.message))
      return () => state
    }
    const last = (b: Board, limit: number) =>
      createLiveQueryCollection((q) => q.from({ m: b.rows }).where(({ m }) => gt(m.body, "00")).orderBy(({ m }) => m.body, { ...sort, direction: "desc" }).limit(limit))

    it("a cut between its snapshot and its next page", async () => {
      const b = await board()
      b.link.pages = false
      const list = first(b, 3)
      const state = outcome(list)
      await expect.poll(() => b.link.lostPages).toBeGreaterThan(0)
      await b.cut()
      await expect.poll(state, { timeout: LIMIT * 2 }).toMatch(/no answer within 400 ms/)
      await list.cleanup()
      b.restore()
      const again = first(b, 3)
      await again.preload()
      expect(shown(again)).toBe("01,02,03")
      b.t.close()
    })

    it("mounted offline, beside a loaded list whose subscription covers it", async () => {
      const b = await board()
      const list = first(b, 3)
      await list.preload()
      await b.cut()
      const state = outcome(last(b, 2))
      await expect.poll(state, { timeout: LIMIT * 2 }).toMatch(/no answer within 400 ms/)
      expect(shown(list)).toBe("01,02,03") // the other one is still fine
      expect(list.health.hasErrors).toBe(false)
      b.restore()
      const again = last(b, 2)
      await again.preload()
      expect(shown(again)).toBe("09,08")
      b.t.close()
    })
  })

  describe("a page nobody waits for any more is over", () => {
    const pages = (b: Board): number => (b.t as unknown as { pages: Map<string, unknown> }).pages.size
    const move = (list: ReturnType<typeof first>): void =>
      void Promise.resolve((list as unknown as { utils: { setWindow: (w: { offset: number; limit: number }) => true | Promise<void> } }).utils.setWindow({ offset: 0, limit: 5 })).catch(() => {})
    /** A list whose next page was lost in a cut. */
    const waiting = async () => {
      const b = await board()
      const list = first(b, 3)
      await list.preload()
      await sleep(20) // a click comes after the list has shown
      b.link.pages = false
      move(list)
      await expect.poll(() => b.link.lostPages).toBeGreaterThan(0)
      await b.cut()
      expect(pages(b)).toBeGreaterThan(0)
      return { b, list }
    }

    it("it does not keep the transport dialling", async () => {
      const { b, list } = await waiting()
      await list.cleanup()
      await b.rows.cleanup()
      expect(pages(b)).toBe(0)
      await sleep(50) // a dial that was on its way
      const { dials } = b.link
      await sleep(200)
      expect(b.link.dials).toBe(dials)
      b.t.close()
    })

    it("its time limit does not end the connection of a healthy list", async () => {
      const { b, list } = await waiting()
      const other = first(b, 2, "07")
      await list.cleanup()
      expect(pages(b)).toBe(0)
      b.restore()
      await other.preload()
      const { dials } = b.link
      await sleep(LIMIT * 1.5)
      expect(b.link.dials).toBe(dials)
      await healed(b, other, "08,09")
      b.t.close()
    })

    it("a reset ends it too, and the list loads again", async () => {
      const { b, list } = await waiting()
      const before = new Set((b.t as unknown as { pages: Map<string, unknown> }).pages.keys())
      await b.write("DELETE FROM messages WHERE id='m1'")
      await runInDurableObject(b.stub, (_i, s) => void s.storage.sql.exec("DELETE FROM _sync_changes")) // older than retention
      b.link.down = false // pages are still lost
      const lost = b.link.lostPages
      await expect.poll(() => b.link.lostPages).toBeGreaterThan(lost)
      expect([...(b.t as unknown as { pages: Map<string, unknown> }).pages.keys()].filter((id) => before.has(id))).toEqual([])
      await b.cut() // the new loads were lost too, and are sent again
      b.restore()
      await expect.poll(() => shown(list), { timeout: 3000 }).toBe("02,03,04,05,06")
      b.t.close()
    })
  })
})

import { and, BTreeIndex, collectionOptions, createCollection, createLiveQueryCollection, DbClient, eq } from "@tanstack/db"
import { env, runInDurableObject } from "cloudflare:test"
import { describe, expect, it } from "vitest"
import { doCollectionOptions } from "../src/client/do-collection.ts"
import { SsrReadOnlyError, SsrSnapshotTransport, type SnapshotRead } from "../src/client/ssr-transport.ts"

// WHY (ADR-0011 D2): server rendering must run the SAME collection adapter the
// browser runs — one code path, swapped at the transport seam — with one
// snapshot read per subscription and no socket. These pin: eager preload
// materializes the DO's rows; on-demand loadSubset works under a server-side
// live query preload (the upstream SSR fixture's flagship pattern); a page with
// a cursor is one read, so both halves see one moment; and any write during SSR
// fails loud as the design error it is.

interface Msg {
  id: string
  body: string
}
interface FileRow {
  id: string
  name: string
}

/** Structural schema Api the branded transport carries, so `doCollectionOptions`
 *  infers Row = Msg for `table: "messages"`. */
type Api = { collections: { messages: { __row?: Msg }; files: { __row?: FileRow } } }

/** Exactly what an SSR worker passes: the DO stub's RPC, as a function. */
function makeRead(room: string): SnapshotRead {
  const stub = env.SYNC_DO.get(env.SYNC_DO.idFromName(room)) as unknown as {
    readSyncSnapshot: (r: Parameters<SnapshotRead>[0], request: Request) => ReturnType<SnapshotRead>
  }
  // The author closes over the claims-bearing Request; the transport's read
  // contract stays {collection, where, ...} only.
  return (req) => stub.readSyncSnapshot(req, new Request("https://example.com/ssr", { headers: { "x-user": "anon" } }))
}

async function seed(room: string, rows: Array<[string, string]>): Promise<void> {
  await runInDurableObject(env.SYNC_DO.get(env.SYNC_DO.idFromName(room)), (_i, s) => {
    for (const [id, body] of rows) s.storage.sql.exec("INSERT INTO messages(id,body) VALUES(?,?)", id, body)
  })
}

describe("SsrSnapshotTransport (server-side render path, ADR-0011 D2)", () => {
  it("eager: preload materializes the DO's rows, no socket", async () => {
    const room = `ssrt-eager-${crypto.randomUUID()}`
    await seed(room, [
      ["a", "hi"],
      ["b", "yo"],
    ])

    const transport = new SsrSnapshotTransport<Api>({ read: makeRead(room) })
    const messages = createCollection(
      doCollectionOptions({ transport, table: "messages", getKey: (r) => r.id }),
    )
    await messages.preload()

    expect(messages.size).toBe(2)
    expect(messages.get("a")).toMatchObject({ id: "a", body: "hi" })
  })

  it("on-demand: a server-side live query preload drives loadSubset through one read", async () => {
    const room = `ssrt-od-${crypto.randomUUID()}`
    await seed(room, [
      ["a", "keep"],
      ["b", "drop"],
    ])

    const transport = new SsrSnapshotTransport<Api>({ read: makeRead(room) })
    const messages = createCollection(
      doCollectionOptions({ transport, table: "messages", getKey: (r) => r.id, syncMode: "on-demand" }),
    )
    const kept = createLiveQueryCollection((q) => q.from({ m: messages }).where(({ m }) => eq(m.body, "keep")))
    await kept.preload()

    expect(kept.get("a")).toMatchObject({ id: "a", body: "keep" })
    expect(kept.get("b")).toBeUndefined()
  })

  it("rejects writes during SSR — read-only, fail loud", async () => {
    const room = `ssrt-ro-${crypto.randomUUID()}`
    await seed(room, [["a", "hi"]])

    const transport = new SsrSnapshotTransport<Api>({ read: makeRead(room) })
    const messages = createCollection(
      doCollectionOptions({ transport, table: "messages", getKey: (r) => r.id }),
    )
    await messages.preload()

    const tx = messages.insert({ id: "x", body: "nope" })
    await expect(tx.when("settled")).rejects.toThrow(SsrReadOnlyError)
  })
})

// WHY (ADR-0011 amendment 2026-11-17): a render refuses writes, never reads.
// On-demand loads more than snapshots: a request an earlier watch covers is a
// cursor-less `fetch` (ADR-0023 D2), and core asks for boundary ties, a full
// source, or the rest of an underfilled window with a cursor, inside a first
// load or when a window moves. The browser's DO answers each;
// the render must too, with the rows each request asks for. Each test below
// makes the fetched rows visible, so a fetch that read nothing would fail it.
const lexical = { stringSort: "lexical" } as const

async function exec(room: string, ...statements: Array<string>): Promise<void> {
  await runInDurableObject(env.SYNC_DO.get(env.SYNC_DO.idFromName(room)), (_i, s) => {
    for (const stmt of statements) s.storage.sql.exec(stmt)
  })
}

type ReadReq = Parameters<SnapshotRead>[0]
const isPage = (req: ReadReq): boolean => req.cursor != null

/** The real read, recorded; `before` runs ahead of each read (to write between reads). */
function recorded(room: string, before?: (req: ReadReq, done: ReadonlyArray<ReadReq & { rows: number }>) => Promise<void>) {
  const read = makeRead(room)
  const reads: Array<ReadReq & { rows: number }> = []
  const transport = new SsrSnapshotTransport<Api>({
    read: async (req) => {
      await before?.(req, reads)
      const res = await read(req)
      reads.push({ ...req, rows: "rows" in res ? res.rows.length : 0 })
      return res
    },
  })
  return { transport, reads }
}

function onDemand(transport: SsrSnapshotTransport<Api>, indexed = false) {
  // Indexed as core's own warning recommends for orderBy with limit: an index
  // on every order column, built on demand.
  const index = indexed ? { autoIndex: "eager", defaultIndexType: BTreeIndex } : {}
  return createCollection({
    ...doCollectionOptions({ transport, table: "messages", getKey: (r) => r.id, syncMode: "on-demand" }),
    ...index,
  } as never) as unknown as ReturnType<typeof createCollection<Msg, string>>
}

const ids = (c: { toArray: Array<Msg> }): Array<string> => c.toArray.map((r) => r.id)

describe("on-demand reads during SSR are answered", () => {
  for (const order of ["same tick", "after the first loaded"] as const) {
    it(`a covered query loads its rows from its fetch and is ready (${order})`, async () => {
      const room = `ssrt-cover-${crypto.randomUUID()}`
      await seed(room, [
        ["a", "keep"],
        ["b", "drop"],
        ["c", "keep"],
      ])
      const messages = onDemand(new SsrSnapshotTransport<Api>({ read: makeRead(room) }), true)
      // The list holds only `a`: the detail's row `c` can come only from its fetch.
      const list = createLiveQueryCollection((q) =>
        q.from({ m: messages }).where(({ m }) => eq(m.body, "keep")).orderBy(({ m }) => m.id, lexical).limit(1),
      )
      const first = list.preload()
      if (order === "after the first loaded") await first
      // Covered by the list's watch: every conjunct of the list's where is one of its.
      const detail = createLiveQueryCollection((q) =>
        q.from({ m: messages }).where(({ m }) => and(eq(m.body, "keep"), eq(m.id, "c"))),
      )
      await Promise.all([first, detail.preload()])
      expect([list.status, detail.status]).toEqual(["ready", "ready"])
      expect(ids(list)).toEqual(["a"])
      expect(ids(detail)).toEqual(["c"])
    })
  }

  it("a covered fetch keeps its own order: an ordered, limited query under another's watch", async () => {
    const room = `ssrt-order-${crypto.randomUUID()}`
    // Inserted in id order, so the first rows by rowid are the last by `id desc`.
    await seed(room, [
      ["a", "keep"],
      ["b", "keep"],
      ["c", "keep"],
      ["d", "keep"],
    ])
    const messages = onDemand(new SsrSnapshotTransport<Api>({ read: makeRead(room) }), true)
    const first = createLiveQueryCollection((q) =>
      q.from({ m: messages }).where(({ m }) => eq(m.body, "keep")).orderBy(({ m }) => m.id, lexical).limit(1),
    )
    await first.preload()
    const last2 = createLiveQueryCollection((q) =>
      q
        .from({ m: messages })
        .where(({ m }) => eq(m.body, "keep"))
        .orderBy(({ m }) => m.id, { direction: "desc", ...lexical })
        .limit(2),
    )
    await last2.preload()
    expect(last2.status).toBe("ready")
    expect(ids(last2)).toEqual(["d", "c"])
  })

  it("a single ordered, limited query under the default sort loads the window the client picks", async () => {
    // The server orders text by bytes, the client by locale (ADR-0023
    // amendment 2026-11-17). The bounded read returns Banana, Date, apple; core
    // then asks for the full source, a covered fetch, and corrects the window
    // to apple, Banana, cherry.
    const room = `ssrt-top-${crypto.randomUUID()}`
    await seed(room, [
      ["apple", "keep"],
      ["Banana", "keep"],
      ["cherry", "keep"],
      ["Date", "keep"],
    ])
    const messages = onDemand(new SsrSnapshotTransport<Api>({ read: makeRead(room) }))
    const top = createLiveQueryCollection((q) =>
      q.from({ m: messages }).where(({ m }) => eq(m.body, "keep")).orderBy(({ m }) => m.id).limit(3),
    )
    await top.preload()
    expect(top.status).toBe("ready")
    expect(ids(top)).toEqual(["apple", "Banana", "cherry"])
  })

  it("a boundary tie request loads the tied rows past the limit", async () => {
    const room = `ssrt-tie-${crypto.randomUUID()}`
    await seed(room, [
      ["a", "b1"],
      ["b", "b2"],
      ["c", "b2"],
      ["d", "b3"],
    ])
    const { transport, reads } = recorded(room)
    const messages = onDemand(transport, true)
    const top = createLiveQueryCollection((q) => q.from({ m: messages }).orderBy(({ m }) => m.body, lexical).limit(2))
    await top.preload()
    expect(top.status).toBe("ready")
    expect(ids(top)).toEqual(["a", "b"])
    expect(reads.length).toBeGreaterThan(1) // the tie request reached the reader
    expect(messages.get("c")).toMatchObject({ body: "b2" }) // only the tie request reads `c`
  })

  it("a cursor request inside a first load (an underfilled window) is answered", async () => {
    // With an index and an order core can express as a cursor, core asks for
    // the rest of an underfilled window with a cursor on its first load. `d`
    // joins between the first read and the cursor's page read, so only that
    // page can bring it.
    const room = `ssrt-under-${crypto.randomUUID()}`
    await seed(room, [
      ["a", "keep"],
      ["b", "keep"],
      ["c", "keep"],
      ["x", "drop"],
    ])
    const { transport, reads } = recorded(room, async (req) => {
      if (isPage(req) && !reads.some(isPage)) await exec(room, "INSERT INTO messages(id,body) VALUES('d','keep')")
    })
    const messages = onDemand(transport, true)
    const top = createLiveQueryCollection((q) =>
      q.from({ m: messages }).where(({ m }) => eq(m.body, "keep")).orderBy(({ m }) => m.id, lexical).limit(10),
    )
    await top.preload()
    expect(top.status).toBe("ready")
    expect(reads.some(isPage)).toBe(true)
    expect(ids(top)).toEqual(["a", "b", "c", "d"])
  })

  it("a window that moves during the render loads its next rows", async () => {
    const room = `ssrt-window-${crypto.randomUUID()}`
    const rows = Array.from({ length: 20 }, (_, i) => String(i + 1).padStart(2, "0"))
    await seed(room, rows.map((n) => [`m${n}`, n] as [string, string]))
    const { transport } = recorded(room)
    const messages = createCollection(
      doCollectionOptions({ transport, table: "messages", getKey: (r) => r.id, syncMode: "on-demand" }),
    )
    // As in on-demand-scenarios: a lexical window grows by covered tie and
    // prefix fetches.
    const sort = { direction: "desc", ...lexical } as const
    messages.createIndex((m) => m.body, { indexType: BTreeIndex, options: { compareOptions: lexical } })
    const win = createLiveQueryCollection((q) => q.from({ m: messages }).orderBy(({ m }) => m.body, sort).limit(5))
    await win.preload()
    await (win as unknown as { utils: { setWindow: (w: { offset?: number; limit?: number }) => true | Promise<void> } }).utils.setWindow({
      offset: 0,
      limit: 10,
    })
    expect(win.status).toBe("ready")
    expect(win.toArray.map((r) => r.body)).toEqual(rows.slice(10).reverse())
  })
})

// WHY: a render cannot call back a read it has sent. Its answer is from before the
// query was released, and a row in it may be gone by now. Nothing keeps such a row
// live, so the next query for the same rows must not get it.
describe("a read that answers after its query was released", () => {
  for (const arrives of ["before", "after"] as const) {
    it(`brings no deleted row into the next query, which mounts ${arrives === "before" ? "after" : "before"} it arrives`, async () => {
      const room = `ssrt-released-${crypto.randomUUID()}`
      await seed(room, [["a", "keep"]])
      const read = makeRead(room)
      let first: (() => void) | undefined
      let reads = 0
      const transport = new SsrSnapshotTransport<Api>({
        read: async (req) => {
          const answer = await read(req)
          if (++reads === 1) await new Promise<void>((r) => (first = r))
          return answer
        },
      })
      const messages = onDemand(transport)
      const keep = () => createLiveQueryCollection((q) => q.from({ m: messages }).where(({ m }) => eq(m.body, "keep")))
      const released = keep()
      void released.preload().catch(() => {})
      await expect.poll(() => first).toBeDefined()
      await released.cleanup()
      await exec(room, "DELETE FROM messages")

      const next = keep()
      if (arrives === "after") await next.preload()
      first!()
      await new Promise((r) => setTimeout(r, 20))
      if (arrives === "before") await next.preload()
      expect([next.status, ids(next), messages.size]).toEqual(["ready", [], 0])
      expect(reads).toBe(2)
    })
  }

  it("does not make an eager collection that was cleaned up pass for loaded", async () => {
    // The page would tell the browser that an empty collection was loaded whole.
    const room = `ssrt-cleaned-${crypto.randomUUID()}`
    await seed(room, [["a", "keep"]])
    const read = makeRead(room)
    let answer: (() => void) | undefined
    const transport = new SsrSnapshotTransport<Api>({
      read: async (req) => {
        const rows = await read(req)
        await new Promise<void>((r) => (answer = r))
        return rows
      },
    })
    const client = new DbClient()
    const messages = client.collection(
      collectionOptions(doCollectionOptions({ transport, table: "messages", getKey: (r) => r.id }) as never) as never,
    ) as unknown as { preload: () => Promise<void>; cleanup: () => Promise<void> }
    void messages.preload().catch(() => {})
    await expect.poll(() => answer).toBeDefined()
    await messages.cleanup()
    answer!()
    await new Promise((r) => setTimeout(r, 20))
    expect(client.dehydrate().collections[0]).toMatchObject({ rows: [], syncMeta: undefined })
  })
})

// The transport alone: what each fetch shape asks the reader.
describe("SsrSnapshotTransport.fetch", () => {
  it("a page is one read, with the request's own cursor, in a form that crosses RPC", async () => {
    const reads: Array<ReadReq> = []
    const rows = [{ id: "r", body: "keep" }]
    const transport = new SsrSnapshotTransport<Api>({
      read: async (req) => {
        reads.push(req)
        return { rows }
      },
    })
    const where = eq({ __ref: true } as never, "keep") // a class instance, which structured clone rejects
    const cursor = { whereFrom: where, whereCurrent: where }
    const orderBy = [{ expression: { type: "ref", path: ["id"] }, compareOptions: { direction: "asc" } }]
    expect(await transport.fetch({ t: "fetch", fetchId: "f", collection: "messages", where, cursor, orderBy, limit: 3 })).toEqual(rows)
    expect(reads).toMatchObject([{ collection: "messages", orderBy, limit: 3 }])
    for (const e of [reads[0]!.where, reads[0]!.cursor!.whereFrom, reads[0]!.cursor!.whereCurrent]) {
      expect(Object.getPrototypeOf(e)).toBe(Object.prototype)
    }
  })

  it("writes still fail loud", async () => {
    const transport = new SsrSnapshotTransport<Api>({ read: async () => ({ rows: [] }) })
    await expect(transport.sendMut({ t: "mut", txId: "t", collection: "messages", ops: [] })).rejects.toThrow(SsrReadOnlyError)
  })

  it("a read the server refuses, or never answers, fails the render with the socket's own error", async () => {
    const room = `ssrt-refused-${crypto.randomUUID()}`
    await seed(room, [["a", "hi"]])
    const refused = createCollection(
      doCollectionOptions({ transport: new SsrSnapshotTransport<Api>({ read: makeRead(room) }), table: "nope" as "messages", getKey: (r) => r.id }),
    )
    await expect(refused.preload()).rejects.toMatchObject({ name: "ReadRejectedError", code: "UNKNOWN_COLLECTION" })

    const silent = new SsrSnapshotTransport<Api>({ read: () => new Promise(() => {}), timeoutMs: 30 })
    const waiting = createCollection(doCollectionOptions({ transport: silent, table: "messages", getKey: (r) => r.id }))
    await expect(waiting.preload()).rejects.toThrow(/no answer within 30 ms/)
    await expect(silent.fetch({ t: "fetch", fetchId: "f", collection: "messages" })).rejects.toThrow(/no answer within 30 ms/)
    // A page asked for as part of an older request has what is left of its limit.
    const slow = new SsrSnapshotTransport<Api>({ read: () => new Promise(() => {}), timeoutMs: 60_000 })
    await expect(slow.fetch({ t: "fetch", fetchId: "f", collection: "messages" }, { askedAt: Date.now() - 59_990 })).rejects.toThrow(/no answer/)
  })
})

import { collectionOptions, createLiveQueryCollection, DbClient, eq } from "@tanstack/db"
import { env, runInDurableObject, SELF } from "cloudflare:test"
import { describe, expect, it } from "vitest"
import { doCollectionOptions } from "../src/client/do-collection.ts"
import { SsrSnapshotTransport, type SnapshotRead } from "../src/client/ssr-transport.ts"
import { WebSocketTransport, type WebSocketLike } from "../src/client/transport.ts"
import { createFrameCodec } from "../src/wire/frame-codec.ts"
import type { ClientFrame } from "../src/wire/frames.ts"

// WHY (docs/contract.md line 16): a page shows the rows its render read, and the
// browser then asks for its own. No position crosses, so nothing a render did, read
// or missed can make the browser skip a row. An eager collection takes a snapshot
// that replaces the rendered rows in one commit. An on-demand collection drops them
// when it starts and loads what is mounted. The real DbClient runs on both sides
// here, and writes land on the DO in between.

interface Msg {
  id: string
  body: string
}
type Api = { collections: { messages: { __row?: Msg }; files: { __row?: { id: string; name: string } } } }
type Table = "messages" | "files"
type AnyTransport = WebSocketTransport<Api> | SsrSnapshotTransport<Api>

const codec = createFrameCodec()
const newRoom = (tag: string): string => `ssr-${tag}-${crypto.randomUUID()}`
const stubFor = (room: string) => env.SYNC_DO.get(env.SYNC_DO.idFromName(room))

const read =
  (room: string): SnapshotRead =>
  (req) =>
    (stubFor(room) as unknown as { readSyncSnapshot: (r: typeof req, request: Request) => ReturnType<SnapshotRead> }).readSyncSnapshot(
      req,
      new Request("https://example.com/ssr", { headers: { "x-user": "anon" } }),
    )

/** A write from the server, broadcast. */
async function sql(room: string, ...statements: Array<string>): Promise<void> {
  await runInDurableObject(stubFor(room), (instance, s) => {
    for (const stmt of statements) s.storage.sql.exec(stmt)
    ;(instance as unknown as { drainAndBroadcast(): void }).drainAndBroadcast()
  })
}

/** The browser's transport. `sent` records its frames; it cannot dial while `down`. */
function browser(room: string) {
  const state = { sent: [] as Array<ClientFrame>, down: false, dials: 0 }
  const transport = new WebSocketTransport<Api>({
    url: "unused",
    reconnectDelay: () => 5,
    open: async () => {
      state.dials++
      if (state.down) throw new Error("server unreachable")
      const ws = (await SELF.fetch(`https://example.com/sync/${room}`, { headers: { Upgrade: "websocket" } })).webSocket!
      ws.accept()
      return {
        send: (d) => {
          state.sent.push(codec.decode(d as ArrayBuffer) as ClientFrame)
          ws.send(d)
        },
        close: (code, reason) => ws.close(code, reason),
        addEventListener: (type, l) => ws.addEventListener(type as never, l as never),
        removeEventListener: () => {},
      } satisfies WebSocketLike
    },
  })
  const subs = () => state.sent.filter((f): f is Extract<ClientFrame, { t: "sub" }> => f.t === "sub")
  return Object.assign(state, { transport, subs })
}

interface Col {
  preload: () => Promise<void>
  cleanup: () => Promise<void>
  get: (k: string) => Msg | undefined
  has: (k: string) => boolean
  toArray: Array<Msg>
  size: number
  status: string
  health: { hasErrors: boolean }
  subscribeChanges: (cb: (changes: Array<{ type: string; key: string }>) => void) => unknown
}
type Opts = { table?: Table; syncMode?: "eager" | "on-demand"; where?: unknown }
const collection = (db: DbClient, transport: AnyTransport, { table = "messages", syncMode, where }: Opts = {}): Col =>
  db.collection(
    collectionOptions(doCollectionOptions({ transport, table, getKey: (r: { id: string }) => r.id, syncMode, where } as never) as never) as never,
  ) as unknown as Col

const withBody = (col: Col, body: string) =>
  createLiveQueryCollection((q) => q.from({ m: col as never }).where(({ m }: { m: Msg }) => eq(m.body, body))) as unknown as Col
const ids = (c: Col): Array<string> => c.toArray.map((r) => r.id).sort()
const whereBody = (value: string) => ({ type: "func", name: "eq", args: [{ type: "ref", path: ["body"] }, { type: "val", value }] })

/** What a page carries: as JSON, so nothing but data crosses. */
const page = (db: DbClient) => JSON.parse(JSON.stringify(db.dehydrate())) as ReturnType<DbClient["dehydrate"]>

async function renderEager(room: string, opts: Opts = {}) {
  const db = new DbClient()
  await collection(db, new SsrSnapshotTransport<Api>({ read: read(room) }), opts).preload()
  return page(db)
}
async function renderOnDemand(room: string, body: string) {
  const db = new DbClient()
  await withBody(collection(db, new SsrSnapshotTransport<Api>({ read: read(room) }), { syncMode: "on-demand" }), body).preload()
  return page(db)
}
function hydrated(state: ReturnType<typeof page>, transport: AnyTransport, opts: Opts = {}): Col {
  const db = new DbClient()
  db.hydrate(state)
  return collection(db, transport, opts)
}

describe("eager: the rendered rows show at once, then the browser's own snapshot replaces them", () => {
  it("is ready with the rendered rows, and one commit brings the update, the insert and the delete", async () => {
    const room = newRoom("eager")
    await sql(room, "INSERT INTO messages(id,body) VALUES('a','v1'),('b','doomed'),('c','calm')")
    const state = await renderEager(room)
    expect(state.collections[0]!.rows).toHaveLength(3)
    await sql(room, "UPDATE messages SET body='v2' WHERE id='a'", "DELETE FROM messages WHERE id='b'", "INSERT INTO messages(id,body) VALUES('d','new')")

    const b = browser(room)
    const col = hydrated(state, b.transport)
    const batches: Array<Array<string>> = []
    col.subscribeChanges((changes) => batches.push(changes.map((c) => c.key)))
    await col.preload()
    expect(ids(col)).toEqual(["a", "b", "c"]) // ready did not wait for the socket
    expect(col.get("a")).toMatchObject({ body: "v1" })

    await expect.poll(() => ids(col)).toEqual(["a", "c", "d"])
    expect(col.get("a")).toMatchObject({ body: "v2" })
    expect(batches.filter((keys) => keys.length > 0)).toHaveLength(1) // never empty in between
    expect(b.subs().map((f) => f.token ?? null)).toEqual([null]) // no position crossed
    b.transport.close()
  })

  it("an empty snapshot replaces them too, when the table was wiped", async () => {
    const room = newRoom("wiped")
    await sql(room, "INSERT INTO messages(id,body) VALUES('a','hi'),('b','yo')")
    const state = await renderEager(room)
    await sql(room, "DELETE FROM messages")
    const b = browser(room)
    const col = hydrated(state, b.transport)
    await col.preload()
    expect(col.size).toBe(2)
    await expect.poll(() => col.size).toBe(0)
    b.transport.close()
  })

  it("a rendered room with no messages is ready at once; a collection the render never loaded is not", async () => {
    // The render created `messages` but loaded only `files`. The position it read
    // those at used to cross for `messages` too, which then passed for an empty room
    // and never got the rows from before it.
    const room = newRoom("unloaded")
    await sql(room, "INSERT INTO messages(id,body) VALUES('a','here')")
    const server = new DbClient()
    const ssr = new SsrSnapshotTransport<Api>({ read: read(room) })
    collection(server, ssr)
    await collection(server, ssr, { table: "files" }).preload()

    const b = browser(room)
    b.down = true
    const db = new DbClient()
    db.hydrate(page(server))
    const [messages, files] = [collection(db, b.transport), collection(db, b.transport, { table: "files" })]
    const loaded = messages.preload()
    await files.preload()
    expect([messages.status, files.status]).toEqual(["loading", "ready"])
    b.down = false
    await loaded
    expect(ids(messages)).toEqual(["a"])
    await sql(room, "INSERT INTO messages(id,body) VALUES('b','fresh')")
    await expect.poll(() => ids(messages)).toEqual(["a", "b"])
    b.transport.close()
  })

  it("a filter that changed with a deploy: the other filter's rows go", async () => {
    const room = newRoom("where")
    await sql(room, "INSERT INTO messages(id,body) VALUES('a','keep'),('b','other')")
    const state = await renderEager(room, { where: whereBody("keep") })
    const b = browser(room)
    const col = hydrated(state, b.transport, { where: whereBody("other") })
    await col.preload()
    await expect.poll(() => ids(col)).toEqual(["b"])
    b.transport.close()
  })

  it("a column added after the render reaches the browser", async () => {
    // A migration logs no change, so no position could tell that rows are old.
    const room = newRoom("column")
    await sql(room, "INSERT INTO messages(id,body) VALUES('a','hi')")
    const state = await renderEager(room)
    await sql(room, "ALTER TABLE messages ADD COLUMN flag TEXT DEFAULT 'on'")
    const b = browser(room)
    const col = hydrated(state, b.transport)
    await col.preload()
    await expect.poll(() => col.get("a")).toMatchObject({ body: "hi", flag: "on" })
    b.transport.close()
  })

  it("a page that arrives after the snapshot brings no old row back", async () => {
    // A client navigation hydrates another render's rows into a live collection.
    const room = newRoom("late")
    await sql(room, "INSERT INTO messages(id,body) VALUES('a','old')")
    const late = await renderEager(room)
    await sql(room, "DELETE FROM messages")
    const b = browser(room)
    const db = new DbClient()
    const col = collection(db, b.transport)
    await col.preload()
    db.hydrate(late)
    await sql(room, "INSERT INTO messages(id,body) VALUES('b','new')")
    await expect.poll(() => col.has("b")).toBe(true)
    expect(ids(col)).toEqual(["b"])

    // It vouches for nothing later either: a restarted collection is not ready early.
    await col.cleanup()
    const again = col.preload()
    expect(col.status).toBe("loading")
    await again
    expect(ids(col)).toEqual(["b"])

    b.transport.close()
  })

  it("a first dial that fails leaves the rendered rows there, and no error is left once it converges", async () => {
    const room = newRoom("offline")
    await sql(room, "INSERT INTO messages(id,body) VALUES('a','v1')")
    const state = await renderEager(room)
    await sql(room, "UPDATE messages SET body='v2' WHERE id='a'")
    const b = browser(room)
    b.down = true
    const col = hydrated(state, b.transport)
    await col.preload()
    await expect.poll(() => b.dials).toBeGreaterThan(1)
    expect([col.status, col.get("a")?.body]).toEqual(["ready", "v1"])
    b.down = false
    await expect.poll(() => col.get("a")?.body).toBe("v2")
    expect(col.health.hasErrors).toBe(false)
    b.transport.close()
  })
})

describe("on-demand: the rendered rows go when sync starts, and the mounted queries load their own", () => {
  it("a mounted query converges, each request is sent once, and rows nobody asked for stay out", async () => {
    const room = newRoom("od")
    await sql(room, "INSERT INTO messages(id,body) VALUES('a','keep'),('b','keep'),('c','drop')")
    const state = await renderOnDemand(room, "keep")
    expect(state.collections[0]!.rows.map((r) => r.key).sort()).toEqual(["a", "b"])
    await sql(room, "DELETE FROM messages WHERE id='b'", "INSERT INTO messages(id,body) VALUES('d','keep')")

    const b = browser(room)
    const col = hydrated(state, b.transport, { syncMode: "on-demand" })
    expect(ids(col)).toEqual(["a", "b"]) // what a first render shows, before sync starts
    const keep = withBody(col, "keep")
    await keep.preload()
    expect(ids(keep)).toEqual(["a", "d"])
    expect(ids(col)).toEqual(["a", "d"])
    expect(b.subs()).toMatchObject([{ where: whereBody("keep") }]) // one, and it is the query's
    await sql(room, "INSERT INTO messages(id,body) VALUES('e','drop')", "INSERT INTO messages(id,body) VALUES('f','keep')")
    await expect.poll(() => ids(keep)).toEqual(["a", "d", "f"])
    expect(ids(col)).toEqual(["a", "d", "f"])
    b.transport.close()
  })

  it("a query mounted later does not show a rendered row the object has deleted since", async () => {
    const room = newRoom("od-later")
    await sql(room, "INSERT INTO messages(id,body) VALUES('a','keep'),('o','other')")
    const state = await renderOnDemand(room, "keep")
    const b = browser(room)
    const col = hydrated(state, b.transport, { syncMode: "on-demand" })
    const other = withBody(col, "other")
    await other.preload()
    await other.cleanup()
    await sql(room, "DELETE FROM messages WHERE id='a'")
    const keep = withBody(col, "keep")
    await keep.preload()
    expect(ids(keep)).toEqual([])
    b.transport.close()
  })

  it("a later page brings no rows into a collection that is live already", async () => {
    // Nothing keeps such rows live, so a deleted one would stay for good.
    const room = newRoom("od-late")
    await sql(room, "INSERT INTO messages(id,body) VALUES('a','keep'),('o','other')")
    const late = await renderOnDemand(room, "keep")
    const b = browser(room)
    const db = new DbClient()
    const col = collection(db, b.transport, { syncMode: "on-demand" })
    await withBody(col, "other").preload()
    await sql(room, "DELETE FROM messages WHERE id='a'")
    db.hydrate(late)
    expect(ids(col)).toEqual(["o"])
    const keep = withBody(col, "keep")
    await keep.preload()
    expect(ids(keep)).toEqual([])
    b.transport.close()
  })
})

import { and, createCollection, createLiveQueryCollection, eq, gt, ilike, inArray, like, localOnlyCollectionOptions, lt, not, or } from "@tanstack/db"
import { env, runInDurableObject, SELF } from "cloudflare:test"
import { describe, expect, it } from "vitest"
import { doCollectionOptions } from "../src/client/do-collection.ts"
import { WebSocketTransport, type WebSocketLike } from "../src/client/transport.ts"
import { createFrameCodec } from "../src/wire/frame-codec.ts"
import { testSchema, type TestApi } from "./test-worker.ts"

// WHY (docs/contract.md line 20): the server filters and sorts only what it reads
// exactly as the client does. Three places where SQLite's text matching is not
// @tanstack/db's: `_` in a LIKE pattern (a code point there, a UTF-16 unit here),
// a column with its own collation, and a host that left LIKE case-insensitive.
// A row the server sends and the client would not match shows, then goes at its
// next unrelated change.

type Row = { id: string; body: string }
type Case = { rows: Array<Row>; where: (m: any) => any }

const codec = createFrameCodec()
const ref = (col: string) => ({ type: "ref", path: [col] })
const val = (value: unknown) => ({ type: "val", value })
const fn = (name: string, ...args: Array<unknown>) => ({ type: "func", name, args })
const rowsOf = (bodies: Array<string>): Array<Row> => bodies.map((body, i) => ({ id: `r${i}`, body }))

type Wire = Array<{ t: string; where?: unknown }>
function transportFor(path: string, wire: Wire = []): WebSocketTransport<TestApi> {
  return new WebSocketTransport<TestApi>({
    url: `https://example.com${path}`,
    open: async () => {
      const ws = (await SELF.fetch(`https://example.com${path}`, { headers: { Upgrade: "websocket" } })).webSocket!
      ws.accept()
      const send = ws.send.bind(ws)
      ws.send = (d) => {
        wire.push(codec.decode(d as ArrayBuffer) as Wire[number])
        send(d)
      }
      return ws as unknown as WebSocketLike
    },
  })
}

/** Seed `rows` in a new room of `ns`. `ddl` replaces the `messages` table first. */
async function seed(ns: DurableObjectNamespace, rows: Array<Row>, ddl?: string): Promise<string> {
  const room = crypto.randomUUID()
  await runInDurableObject(ns.get(ns.idFromName(room)), (inst, s) => {
    if (ddl) {
      s.storage.sql.exec("DROP TABLE messages")
      s.storage.sql.exec(ddl)
      ;(inst as unknown as { sync: { registerSync(schema: unknown): void } }).sync.registerSync(testSchema)
    }
    for (const r of rows) s.storage.sql.exec("INSERT INTO messages(id, body) VALUES (?, ?)", r.id, r.body)
  })
  return room
}

/** The ids @tanstack/db itself gives for a query over the same rows. */
async function expected(rows: Array<Row>, build: (m: any) => (q: any) => any): Promise<Array<string>> {
  const local = createCollection(localOnlyCollectionOptions<Row>({ id: crypto.randomUUID(), getKey: (r) => r.id, initialData: rows }))
  const lq = createLiveQueryCollection(build(local))
  await lq.preload()
  return lq.toArray.map((r: any) => r.id)
}

describe("a `_` in a like pattern is never matched by the server", () => {
  // "😀" is one character to SQLite and two to JavaScript.
  const rows = rowsOf(["a", "😀", "ab", "B", "é"])

  for (const name of ["like", "ilike"]) {
    it(`eager ${name}(body, "_") is refused`, async () => {
      const t = transportFor(`/sync/${await seed(env.SYNC_DO, rows)}`)
      const c = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id, where: fn(name, ref("body"), val("_")) }))
      await expect(c.preload()).rejects.toThrow(/UNSUPPORTED_QUERY/)
      t.close()
    })
  }

  // `sent`: the operator of the `where` that reaches the server.
  const CASES: Record<string, { where: (m: any) => any; sent: string | undefined }> = {
    'like "_"': { where: (m) => like(m.body, "_"), sent: undefined },
    'ilike "_"': { where: (m) => ilike(m.body, "_"), sent: undefined },
    'not like "_"': { where: (m) => not(like(m.body, "_")), sent: undefined },
    "or of a readable part": { where: (m) => or(eq(m.body, "ab"), like(m.body, "_")), sent: undefined },
    "and of a readable part": { where: (m) => and(gt(m.body, "a"), like(m.body, "_")), sent: "gt" },
    "control: no underscore": { where: (m) => like(m.body, "a%"), sent: "like" },
  }
  for (const [name, { where, sent }] of Object.entries(CASES)) {
    it(`on-demand ${name}: the server gets what it can read, the client filters`, async () => {
      const build = (m: any) => (q: any) => q.from({ m }).where(({ m }: any) => where(m)).orderBy(({ m }: any) => m.id)
      const wire: Wire = []
      const t = transportFor(`/sync/${await seed(env.SYNC_DO, rows)}`, wire)
      const lq = createLiveQueryCollection(build(createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id, syncMode: "on-demand" }))))
      await lq.preload()
      expect(lq.toArray.map((r: any) => r.id)).toEqual(await expected(rows, build))
      expect(wire.filter((f) => f.t === "sub").map((f) => (f.where as { name?: string } | undefined)?.name)).toEqual([sent])
      t.close()
    })
  }
})

describe("a column with its own collation is compared as the client compares it", () => {
  const rows = rowsOf(["hello", "HELLO", "b", "B", "a "])
  const COLLATIONS = ["NOCASE", "RTRIM"]
  const CASES: Record<string, Case["where"]> = {
    eq: (m) => eq(m.body, "hello"),
    "eq, trailing space": (m) => eq(m.body, "a"),
    "not eq": (m) => not(eq(m.body, "b")),
    gt: (m) => gt(m.body, "a"),
    lt: (m) => lt(m.body, "a"),
    in: (m) => inArray(m.body, ["hello", "b", "a"]),
    like: (m) => like(m.body, "h%"),
  }
  for (const collation of COLLATIONS) {
    const ddl = `CREATE TABLE messages (id TEXT PRIMARY KEY, body TEXT COLLATE ${collation})`
    for (const [name, where] of Object.entries(CASES)) {
      it(`${collation} ${name}`, async () => {
        const build = (m: any) => (q: any) => q.from({ m }).where(({ m }: any) => where(m))
        const t = transportFor(`/sync/${await seed(env.SYNC_DO, rows, ddl)}`)
        const messages = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id, syncMode: "on-demand" }))
        await createLiveQueryCollection(build(messages)).preload()
        // The collection holds what the server sent: the query alone would hide an extra row.
        expect([...messages.keys()].sort()).toEqual((await expected(rows, build)).sort())
        t.close()
      })
    }

    it(`${collation} orderBy with a limit: the server's window is the client's`, async () => {
      const orderBy = [{ expression: ref("body"), compareOptions: { direction: "asc", nulls: "first", stringSort: "lexical" } }]
      const t = transportFor(`/sync/${await seed(env.SYNC_DO, rows, ddl)}`)
      const page = await t.fetch({ t: "fetch", fetchId: "f1", collection: "messages", orderBy, limit: 2 })
      expect((page as Array<Row>).map((r) => r.body)).toEqual(["B", "HELLO"])
      t.close()
    })
  }
})

describe("`like` on a host that left LIKE case-insensitive", () => {
  const rows = rowsOf(["hello", "HELLO"])
  const where = fn("like", ref("body"), val("h%"))

  it("is refused, not answered with rows the client would not match", async () => {
    const t = transportFor(`/host/${await seed(env.HOST_DO, rows)}/_sync`)
    const c = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id, where }))
    await expect(c.preload()).rejects.toThrow(/UNSUPPORTED_QUERY/)
    t.close()
  })

  it("is served once the host has set `caseSensitiveLike`", async () => {
    const t = transportFor(`/host-optin/${await seed(env.HOST_OPTIN_DO, rows)}/_sync`)
    const c = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id, where }))
    await c.preload()
    expect([...c.keys()]).toEqual(["r0"])
    t.close()
  })
})

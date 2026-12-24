import { and, BTreeIndex, compileSingleRowExpression, createCollection, createLiveQueryCollection, eq, gt, ilike, inArray, length, like, localOnlyCollectionOptions, lt, not, or, upper } from "@tanstack/db"
import { env, runInDurableObject, SELF } from "cloudflare:test"
import { describe, expect, it } from "vitest"
import { doCollectionOptions } from "../src/client/do-collection.ts"
import { WebSocketTransport, type WebSocketLike } from "../src/client/transport.ts"
import { compileSubsetQuery } from "../src/server/sql-compiler.ts"
import { createFrameCodec } from "../src/wire/frame-codec.ts"
import { testSchema, type TestApi } from "./test-worker.ts"

// WHY (docs/contract.md line 20): the server filters and sorts only what it reads
// exactly as the client does. Places where SQLite's text matching is not
// @tanstack/db's: `_` in a LIKE pattern (a code point there, a UTF-16 unit here),
// `ilike` (no such operator there), a LIKE on a value that is not text, a column
// with its own collation, and a host that left LIKE case-insensitive.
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

describe("`ilike`, and a `_` in a like pattern, are never matched by the server", () => {
  // "😀" is one character to SQLite and two to JavaScript.
  const rows = rowsOf(["a", "😀", "ab", "B", "é"])

  for (const [name, pattern] of [["like", "_"], ["ilike", "_"], ["ilike", "b%"]] as const) {
    it(`eager ${name}(body, "${pattern}") is refused`, async () => {
      const t = transportFor(`/sync/${await seed(env.SYNC_DO, rows)}`)
      const c = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id, where: fn(name, ref("body"), val(pattern)) }))
      await expect(c.preload()).rejects.toThrow(/UNSUPPORTED_QUERY/)
      t.close()
    })
  }

  // `sent`: the operator of the `where` that reaches the server.
  const CASES: Record<string, { where: (m: any) => any; sent: string | undefined }> = {
    'like "_"': { where: (m) => like(m.body, "_"), sent: undefined },
    'ilike "_"': { where: (m) => ilike(m.body, "_"), sent: undefined },
    "ilike with no underscore": { where: (m) => ilike(m.body, "b%"), sent: undefined },
    "and with an ilike": { where: (m) => and(gt(m.body, "a"), ilike(m.body, "A%")), sent: "gt" },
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

// The adapter asks the server's own compiler what it accepts, so this holds for
// whatever the compiler refuses for its shape: one case per kind of refusal.
describe("on-demand: what the server refuses for its shape, the client filters", () => {
  const rows = rowsOf(["a", "ab", "b", "B", "bb"])
  const long = `a${"%".repeat(50)}`
  const strings = Array.from({ length: 101 }, (_, i) => `x${i}`)
  const all = (es: Array<any>) => (and as (...es: Array<any>) => any)(...es)
  const any = (es: Array<any>) => (or as (...es: Array<any>) => any)(...es)
  // `sent`: the operator that reaches the server, and how many conjuncts it has.
  const CASES: Record<string, { where: (m: any) => any; sent: string | undefined }> = {
    "a function on a column": { where: (m) => eq(upper(m.body), "B"), sent: undefined },
    "length": { where: (m) => gt(length(m.body), 1), sent: undefined },
    "and with a function": { where: (m) => and(gt(m.body, "a"), eq(upper(m.body), "B")), sent: "gt" },
    "not of an and with a function": { where: (m) => not(and(gt(m.body, "a"), eq(upper(m.body), "B"))), sent: undefined },
    "a like pattern over 50 bytes": { where: (m) => like(m.body, long), sent: undefined },
    "two columns": { where: (m) => and(gt(m.body, "a"), not(eq(m.id, m.body))), sent: "gt" },
    "one conjunct over a limit": { where: (m) => and(gt(m.body, "a"), any(strings.map((s) => eq(m.body, s)).concat(eq(m.body, "b")))), sent: "gt" },
  }
  for (const [name, { where, sent }] of Object.entries(CASES)) {
    it(name, async () => {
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

  it("conjuncts that only together are over a limit: some still reach the server", async () => {
    const build = (m: any) => (q: any) => q.from({ m }).where(({ m }: any) => all([gt(m.body, "a"), ...strings.map((s) => not(eq(m.body, s)))])).orderBy(({ m }: any) => m.id)
    const wire: Wire = []
    const t = transportFor(`/sync/${await seed(env.SYNC_DO, rows)}`, wire)
    const lq = createLiveQueryCollection(build(createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id, syncMode: "on-demand" }))))
    await lq.preload()
    expect(lq.toArray.map((r: any) => r.id)).toEqual(await expected(rows, build))
    const [sub] = wire.filter((f) => f.t === "sub")
    expect((sub!.where as { args: Array<{ name: string }> }).args[0]!.name).toBe("gt")
    t.close()
  })

  it("a window whose next page is over a limit only with its cursor still grows", async () => {
    // 94 conjuncts fit, and do not with the cursor's own.
    const many = strings.slice(0, 94)
    const opts = { direction: "asc", nulls: "last", stringSort: "lexical" } as const
    const build = (m: any) => (q: any) =>
      q.from({ m }).where(({ m }: any) => all(many.map((s) => not(eq(m.body, s))))).orderBy(({ m }: any) => m.body, opts).limit(2)
    const wire: Wire = []
    const t = transportFor(`/sync/${await seed(env.SYNC_DO, rows)}`, wire)
    const messages = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id, syncMode: "on-demand" }))
    messages.createIndex((m) => m.body, { indexType: BTreeIndex, options: { compareOptions: opts } })
    const lq = createLiveQueryCollection(build(messages))
    await lq.preload()
    expect((wire.find((f) => f.t === "sub") as { limit?: number }).limit).toEqual(expect.any(Number)) // the first window was read as asked
    const grown = (lq as any).utils.setWindow({ offset: 0, limit: 5 })
    if (grown !== true) await grown
    expect(lq.toArray.map((r: any) => r.body)).toEqual(["B", "a", "ab", "b", "bb"])
    const pages = wire.filter((f) => f.t === "fetch") as Array<{ cursor?: unknown; limit?: unknown }>
    expect(pages.length).toBeGreaterThan(0)
    expect(pages.at(-1)!.cursor ?? null).toBeNull() // read without the cursor
    t.close()
  })

  it("an eager collection with a function in its where is refused", async () => {
    const t = transportFor(`/sync/${await seed(env.SYNC_DO, rows)}`)
    const where = fn("eq", fn("upper", ref("body")), val("B"))
    const c = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id, where }))
    await expect(c.preload()).rejects.toThrow(/UNSUPPORTED_QUERY/)
    t.close()
  })
})

describe("`like` matches text only", () => {
  // The evaluator gives false for a value that is not text, and unknown for NULL.
  const stored = [["int", 123], ["real", 12.5], ["text", "123"], ["blob", new TextEncoder().encode("123").buffer], ["null", null]] as const
  const CASES: Array<[string, unknown, Array<string>]> = [
    ["like", fn("like", ref("body"), val("12%")), ["text"]],
    ["not like", fn("not", fn("like", ref("body"), val("12%"))), ["blob", "int", "real"]],
  ]
  for (const [name, where, ids] of CASES) {
    it(name, async () => {
      const room = await seed(env.SYNC_DO, [], "CREATE TABLE messages (id TEXT PRIMARY KEY, body)")
      await runInDurableObject(env.SYNC_DO.get(env.SYNC_DO.idFromName(room)), (_i, s) => {
        for (const [id, body] of stored) s.storage.sql.exec("INSERT INTO messages(id, body) VALUES (?, ?)", id, body)
      })
      const matches = compileSingleRowExpression(where as never) as (row: unknown) => boolean | null
      expect(stored.filter(([, body]) => matches({ body }) === true).map(([id]) => id).sort()).toEqual(ids)

      const t = transportFor(`/sync/${room}`)
      const c = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id, where }))
      await c.preload()
      expect([...c.keys()].sort()).toEqual(ids)
      t.close()
    })
  }
})

describe("`eq` never matches a value of another kind", () => {
  // SQLite converts by the column's affinity: 1 finds the text "1.0", "1" the number 1.
  const DDL = "CREATE TABLE messages (id TEXT PRIMARY KEY, body TEXT, n INTEGER)"
  const stored = [{ id: "one", body: "1.0", n: 1 }, { id: "two", body: "2", n: 2 }, { id: "none", body: null, n: null }]
  const CASES: Array<[string, unknown, (m: any) => any, Array<string>]> = [
    ["eq(text, 1)", fn("eq", ref("body"), val(1)), (m) => eq(m.body, 1), []],
    ['eq(text, "1.0")', fn("eq", ref("body"), val("1.0")), (m) => eq(m.body, "1.0"), ["one"]],
    ['eq(number, "1")', fn("eq", ref("n"), val("1")), (m) => eq(m.n, "1"), []],
    ["eq(number, 1)", fn("eq", ref("n"), val(1)), (m) => eq(m.n, 1), ["one"]],
    ["not(eq(text, 1))", fn("not", fn("eq", ref("body"), val(1))), (m) => not(eq(m.body, 1)), ["one", "two"]],
    ['not(eq(number, "1"))', fn("not", fn("eq", ref("n"), val("1"))), (m) => not(eq(m.n, "1")), ["one", "two"]],
    ["eq(text, null)", fn("eq", ref("body"), val(null)), (m) => eq(m.body, null), []],
  ]
  for (const syncMode of ["eager", "on-demand"] as const) {
    for (const [name, where, build, ids] of CASES) {
      it(`${syncMode} ${name}`, async () => {
        const matches = compileSingleRowExpression(where as never) as (row: unknown) => boolean | null
        expect(stored.filter((r) => matches(r) === true).map((r) => r.id)).toEqual(ids)
        const room = await seed(env.SYNC_DO, [], DDL)
        await runInDurableObject(env.SYNC_DO.get(env.SYNC_DO.idFromName(room)), (_i, s) => {
          for (const r of stored) s.storage.sql.exec("INSERT INTO messages(id, body, n) VALUES (?, ?, ?)", r.id, r.body, r.n)
        })
        const t = transportFor(`/sync/${room}`)
        const c = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id, syncMode, where: syncMode === "eager" ? where : undefined }))
        if (syncMode === "eager") await c.preload()
        else await createLiveQueryCollection((q) => q.from({ m: c }).where(({ m }) => build(m))).preload()
        expect([...c.keys()].sort()).toEqual(ids) // what the server sent
        t.close()
      })
    }
  }

  it("an eq on an indexed column still uses its index", async () => {
    const room = await seed(env.SYNC_DO, [], DDL)
    const plans = await runInDurableObject(env.SYNC_DO.get(env.SYNC_DO.idFromName(room)), (_i, s) => {
      const sql = s.storage.sql
      sql.exec("CREATE INDEX by_body ON messages(body)")
      sql.exec("CREATE INDEX by_n ON messages(n)")
      const plan = (where: unknown): Array<unknown> => {
        const q = compileSubsetQuery("messages", { pk: "id", where })
        return sql.exec("EXPLAIN QUERY PLAN " + q.sql, ...(q.params as Array<string>)).toArray().map((r) => r.detail)
      }
      const eq = (col: string, v: unknown) => fn("eq", ref(col), val(v))
      return [eq("id", "a"), eq("body", "a"), eq("n", 1), fn("and", eq("body", "a"), fn("gt", ref("n"), val(1))), fn("or", eq("id", "a"), eq("id", "b"))].map(plan)
    })
    const byId = "SEARCH messages USING INDEX sqlite_autoindex_messages_1 (id=?)"
    const byBody = "SEARCH messages USING INDEX by_body (body=?)"
    expect(plans).toEqual([
      [byId],
      [byBody],
      ["SEARCH messages USING INDEX by_n (n=?)"],
      [byBody],
      ["MULTI-INDEX OR", "INDEX 1", byId, "INDEX 2", byId, "USE TEMP B-TREE FOR ORDER BY"],
    ])
  })
})

describe("a comparison value SQLite reads in another way is left to the client", () => {
  // The evaluator compares a Date by its time, false as 0, and so on. SQLite gets
  // text for the first two, and has no NaN.
  const rows = [{ id: "low", body: 1 }, { id: "high", body: 200 }] as unknown as Array<Row>
  const VALUES: Record<string, unknown> = { Date: new Date(100), boolean: true, NaN: Number.NaN, bytes: new Uint8Array([1]) }
  for (const [kind, value] of Object.entries(VALUES)) {
    it(`${kind}: on-demand gives the client's answer, eager is refused`, async () => {
      const room = await seed(env.SYNC_DO, rows, "CREATE TABLE messages (id TEXT PRIMARY KEY, body)")
      const t = transportFor(`/sync/${room}`)
      for (const op of [gt, lt]) {
        const build = (m: any) => (q: any) => q.from({ m }).where(({ m }: any) => op(m.body, value as never)).orderBy(({ m }: any) => m.id)
        const lq = createLiveQueryCollection(build(createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id, syncMode: "on-demand" }))))
        await lq.preload()
        expect(lq.toArray.map((r: any) => r.id), op.name).toEqual(await expected(rows, build))
      }
      const c = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id, where: fn("gt", ref("body"), val(value)) }))
      await expect(c.preload()).rejects.toThrow(/UNSUPPORTED_QUERY/)
      t.close()
    })
  }
})

describe("an `in` list with a bytes member is left to the client", () => {
  // The client holds a stored BLOB as a Uint8Array and equates it with an equal one.
  // The server's own evaluator sees an ArrayBuffer and never does.
  const bytes = (n: number) => new Uint8Array([n])
  const stored = { one: bytes(1), two: bytes(2), text: "a", number: 5, null: null }
  const DDL = "CREATE TABLE messages (id TEXT PRIMARY KEY, body)"
  const CASES: Record<string, { where: (m: any) => any; ids: Array<string>; sent: string | undefined }> = {
    "bytes alone": { where: (m) => inArray(m.body, [bytes(1)]), ids: ["one"], sent: undefined },
    "bytes and ordinary keys": { where: (m) => inArray(m.body, ["a", bytes(1), 5]), ids: ["number", "one", "text"], sent: undefined },
    "not in": { where: (m) => not(inArray(m.body, ["a", bytes(1)])), ids: ["number", "two"], sent: undefined },
    "inside an or": { where: (m) => or(eq(m.id, "two"), inArray(m.body, [bytes(1)])), ids: ["one", "two"], sent: undefined },
    "beside a readable part": { where: (m) => and(gt(m.id, "o"), inArray(m.body, [bytes(1), 5])), ids: ["one"], sent: "gt" },
    "control: no bytes": { where: (m) => inArray(m.body, ["a", 5]), ids: ["number", "text"], sent: "in" },
  }
  const seedBytes = (): Promise<string> => seed(env.SYNC_DO, Object.entries(stored).map(([id, body]) => ({ id, body })) as unknown as Array<Row>, DDL)

  for (const [name, { where, ids, sent }] of Object.entries(CASES)) {
    it(`on-demand and eager show the same rows: ${name}`, async () => {
      const room = await seedBytes()
      const wire: Wire = []
      for (const syncMode of ["eager", "on-demand"] as const) {
        const t = transportFor(`/sync/${room}`, syncMode === "eager" ? [] : wire)
        const m = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id, syncMode }))
        if (syncMode === "eager") await m.preload()
        const lq = createLiveQueryCollection((q) => q.from({ m }).where(({ m }) => where(m)))
        await lq.preload()
        expect(lq.toArray.map((r: any) => r.id).sort(), syncMode).toEqual(ids)
        t.close()
      }
      expect(wire.filter((f) => f.t === "sub").map((f) => (f.where as { name?: string } | undefined)?.name)).toEqual([sent])
    })
  }

  it("an eager collection with one in its where is refused", async () => {
    const t = transportFor(`/sync/${await seedBytes()}`)
    const where = fn("in", ref("body"), val(["a", bytes(1)]))
    const c = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id, where }))
    await expect(c.preload()).rejects.toThrow(/UNSUPPORTED_QUERY/)
    t.close()
  })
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

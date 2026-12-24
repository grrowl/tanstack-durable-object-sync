import { createCollection, createLiveQueryCollection, eq } from "@tanstack/db"
import { env, runInDurableObject, SELF } from "cloudflare:test"
import { describe, expect, it } from "vitest"
import { doCollectionOptions } from "../src/client/do-collection.ts"
import { WebSocketTransport, type WebSocketLike } from "../src/client/transport.ts"
import { createFrameCodec } from "../src/wire/frame-codec.ts"
import type { ClientFrame, ReadErrorCode, ServerFrame } from "../src/wire/frames.ts"
import type { TestApi } from "./test-worker.ts"
import { sayHello } from "./hello.ts"

// WHY (docs/contract.md line 6): a read the server could not serve is answered
// with an error that names the request. An empty answer always means "no rows
// match", so a typo'd table or an off-floor query cannot render as "no rows".

const codec = createFrameCodec()
const ref = (col: string) => ({ type: "ref", path: [col] })
const val = (value: unknown) => ({ type: "val", value })
const fn = (name: string, ...args: Array<unknown>) => ({ type: "func", name, args })
const ILIKE = fn("ilike", ref("body"), val("%b%")) // outside the SQL predicate floor (ADR-0013)
const HALF_CURSOR = { whereFrom: fn("gt", ref("body"), val("")) } // whereCurrent missing (ADR-0005)

async function openWs(path: string): Promise<WebSocket> {
  const res = await SELF.fetch(`https://example.com${path}`, { headers: { Upgrade: "websocket" } })
  const ws = res.webSocket!
  await sayHello(ws)
  return ws
}

type Correlated = ServerFrame & { fetchId?: string; sub?: string; id?: string }

/** Send `f`, resolve with the first frame correlated to it that is not a row
 *  (`snap`/`d`). A missing reply resolves `undefined`. */
function reply(ws: WebSocket, f: ClientFrame, id: string, timeoutMs = 2000): Promise<Correlated | undefined> {
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      ws.removeEventListener("message", onMsg)
      resolve(undefined)
    }, timeoutMs)
    const onMsg = (e: MessageEvent): void => {
      const x = codec.decode(e.data as ArrayBuffer) as Correlated
      if (x.t === "snap" || x.t === "d") return
      if (x.fetchId === id || x.sub === id || x.id === id) {
        clearTimeout(timer)
        ws.removeEventListener("message", onMsg)
        resolve(x)
      }
    }
    ws.addEventListener("message", onMsg)
    ws.send(codec.encode(f))
  })
}

async function seed(ns: DurableObjectNamespace, room: string): Promise<void> {
  await runInDurableObject(ns.get(ns.idFromName(room)), (inst, s) => {
    for (let i = 1; i <= 3; i++) s.storage.sql.exec("INSERT INTO messages(id, body) VALUES (?, ?)", `m${i}`, `b${i}`)
    ;(inst as unknown as { sync: { drainAndBroadcast(): void } }).sync.drainAndBroadcast()
  })
}

type FetchBody = Omit<Extract<ClientFrame, { t: "fetch" }>, "t" | "fetchId">
type SubBody = Omit<Extract<ClientFrame, { t: "sub" }>, "t" | "subId">
type WireCase = { name: string; kind: "fetch" | "sub"; code: ReadErrorCode; run: () => Promise<Correlated | undefined> }

// Each case on a fresh LimitsTestDO (maxSubsPerSocket = 2) seeded with 3 rows.
async function onLimitsSocket<T>(fn: (ws: WebSocket) => Promise<T>): Promise<T> {
  const room = `f5-wire-${crypto.randomUUID()}`
  await seed(env.LIMITS_DO, room)
  const ws = await openWs(`/limits/${room}`)
  try {
    return await fn(ws)
  } finally {
    ws.close()
  }
}
const fetchCase = (name: string, code: ReadErrorCode, body: FetchBody): WireCase => ({
  name: `fetch refused for ${name}`,
  kind: "fetch",
  code,
  run: () => onLimitsSocket((ws) => reply(ws, { t: "fetch", fetchId: "f1", ...body }, "f1")),
})
const subCase = (name: string, code: ReadErrorCode, body: SubBody): WireCase => ({
  name: `sub refused for ${name}`,
  kind: "sub",
  code,
  run: () => onLimitsSocket((ws) => reply(ws, { t: "sub", subId: "s1", ...body }, "s1")),
})
const WIRE_CASES: Array<WireCase> = [
  fetchCase("unknown collection", "UNKNOWN_COLLECTION", { collection: "nope" }),
  fetchCase("malformed cursor (missing whereCurrent)", "UNSUPPORTED_QUERY", { collection: "messages", cursor: HALF_CURSOR as never }),
  fetchCase("unsupported predicate (ilike)", "UNSUPPORTED_QUERY", { collection: "messages", where: ILIKE }),
  subCase("unknown collection", "UNKNOWN_COLLECTION", { collection: "nope" }),
  subCase("unsupported predicate (ilike)", "UNSUPPORTED_QUERY", { collection: "messages", where: ILIKE }),
  {
    name: "sub refused over maxSubsPerSocket",
    kind: "sub",
    code: "LIMIT",
    run: () =>
      onLimitsSocket(async (ws) => {
        await reply(ws, { t: "sub", subId: "s1", collection: "messages" }, "s1")
        await reply(ws, { t: "sub", subId: "s2", collection: "files" }, "s2")
        return reply(ws, { t: "sub", subId: "s3", collection: "validated" }, "s3")
      }),
  },
]

describe("F5 wire: a refusal is distinguishable from an empty result", () => {
  it("control: a genuinely empty fetch is `page rows:[]` and a genuinely empty sub is `snap-end`", async () => {
    const none = fn("eq", ref("body"), val("none"))
    const [page, snap] = await onLimitsSocket(async (ws) => [
      await reply(ws, { t: "fetch", fetchId: "f-empty", collection: "messages", where: none }, "f-empty"),
      await reply(ws, { t: "sub", subId: "s-empty", collection: "messages", where: none }, "s-empty"),
    ])
    expect(page).toMatchObject({ t: "page", rows: [] })
    expect(snap?.t).toBe("snap-end")
  })

  for (const c of WIRE_CASES) {
    it(`${c.name}: one error that names the request and why`, async () => {
      const id = c.name.includes("maxSubsPerSocket") ? "s3" : c.kind === "sub" ? "s1" : "f1"
      expect(await c.run()).toEqual({ t: "error", request: c.kind, id, code: c.code })
    })
  }
})

function realTransport(path: string): WebSocketTransport<TestApi> {
  return new WebSocketTransport<TestApi>({
    url: `https://example.com${path}`,
    timeoutMs: 5000,
    open: async () => (await openWs(path)) as unknown as WebSocketLike,
  })
}

/** How a promise settles within `ms`; never throws. */
async function outcome(p: Promise<unknown>, ms = 1500): Promise<string> {
  return Promise.race([
    p.then(
      () => "resolved",
      (e: unknown) => `rejected: ${String(e)}`,
    ),
    new Promise<string>((r) => setTimeout(() => r("pending"), ms)),
  ])
}

// `status` is set for eager collections: a refused eager sub fails the collection.
type AppCase = { name: string; run: () => Promise<{ o: string; status?: string }> }

async function withTransport<T>(path: "sync" | "limits", fn: (t: WebSocketTransport<TestApi>) => Promise<T>): Promise<T> {
  const room = `f5-app-${crypto.randomUUID()}`
  await seed(path === "sync" ? env.SYNC_DO : env.LIMITS_DO, room)
  const t = realTransport(`/${path}/${room}`)
  try {
    return await fn(t)
  } finally {
    t.close()
  }
}
const fetchApp = (name: string, body: FetchBody): AppCase => ({
  name: `transport.fetch with ${name} rejects instead of resolving []`,
  run: () =>
    withTransport("sync", async (t) => {
      await t.connect()
      return { o: await outcome(t.fetch({ t: "fetch", fetchId: "f1", ...body })) }
    }),
})
const APP_CASES: Array<AppCase> = [
  {
    name: "eager collection on an unknown table: preload() rejects and the collection is in error",
    run: () =>
      withTransport("sync", async (t) => {
        const c = createCollection(doCollectionOptions({ transport: t, table: "nope" as "messages", getKey: (r) => r.id }))
        return { o: await outcome(c.preload()), status: c.status }
      }),
  },
  {
    name: "eager collection with an unsupported static `where`: preload() rejects and the collection is in error",
    run: () =>
      withTransport("sync", async (t) => {
        const c = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id, where: ILIKE }))
        return { o: await outcome(c.preload()), status: c.status }
      }),
  },
  {
    name: "eager collection past the sub cap: its preload() rejects and it is in error",
    run: () =>
      withTransport("limits", async (t) => {
        // maxSubsPerSocket = 2; three collections share one socket
        await createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id })).preload()
        await createCollection(doCollectionOptions({ transport: t, table: "files", getKey: (r) => r.id })).preload()
        const c = createCollection(doCollectionOptions({ transport: t, table: "validated", getKey: (r) => r.id }))
        return { o: await outcome(c.preload()), status: c.status }
      }),
  },
  {
    name: "on-demand live query on an unknown table: preload() rejects",
    run: () =>
      withTransport("sync", async (t) => {
        const c = createCollection(doCollectionOptions({ transport: t, table: "nope" as "messages", getKey: (r) => r.id, syncMode: "on-demand" }))
        return { o: await outcome(createLiveQueryCollection((qb) => qb.from({ n: c })).preload()) }
      }),
  },
  {
    name: "on-demand live query on a column the table does not have: preload() rejects",
    run: () =>
      withTransport("sync", async (t) => {
        const messages = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (m) => m.id, syncMode: "on-demand" }))
        const q = createLiveQueryCollection((qb) => qb.from({ m: messages }).where(({ m }) => eq((m as unknown as { nope: string }).nope, "b1")))
        return { o: await outcome(q.preload()) }
      }),
  },
  fetchApp("an unknown collection", { collection: "nope" }),
  fetchApp("a malformed cursor", { collection: "messages", cursor: HALF_CURSOR as never }),
  fetchApp("an unsupported predicate (ilike)", { collection: "messages", where: ILIKE }),
]

describe("F5 app: a refused load rejects instead of settling ready + empty", () => {
  it("control: an eager collection on a registered table preloads ready with its rows", async () => {
    const { o, size } = await withTransport("sync", async (t) => {
      const c = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id }))
      return { o: await outcome(c.preload()), size: c.size }
    })
    expect(o).toBe("resolved")
    expect(size).toBe(3)
  })

  for (const c of APP_CASES) {
    it(c.name, async () => {
      const { o, status } = await c.run()
      expect(o).toMatch(/^rejected/)
      if (status !== undefined) expect(status).toBe("error")
    })
  }
})

import { env, runInDurableObject } from "cloudflare:test"
import { describe, expect, it } from "vitest"

// WHY (docs/contract.md line 16): a server render reads rows out of the DO without
// a WebSocket. Each read runs through the same gate as the upgrade, sees the object
// at one moment (a page with a cursor too), and fails with the code a socket read
// would get. It carries no position: the browser takes its own snapshot.

type SnapshotReq = { collection: string; where?: unknown; cursor?: { whereFrom: unknown; whereCurrent: unknown }; orderBy?: unknown; limit?: number }
type SnapshotRes = { rows: Array<Record<string, unknown>> }

function stubFor(room: string): DurableObjectStub {
  return env.SYNC_DO.get(env.SYNC_DO.idFromName(room))
}

/** Call over the binding like an SSR worker would (real RPC, not instance
 *  poking), passing the same claims-bearing Request the WS upgrade gets. */
async function readSyncSnapshot(room: string, req: SnapshotReq, user = "anon"): Promise<SnapshotRes> {
  const stub = stubFor(room) as unknown as {
    readSyncSnapshot: (r: SnapshotReq, request: Request) => Promise<SnapshotRes>
  }
  return stub.readSyncSnapshot(req, new Request("https://example.com/ssr", { headers: { "x-user": user } }))
}

describe("readSyncSnapshot RPC (SSR read path, ADR-0011 D1)", () => {
  it("runs the SAME gate as the WS upgrade: a rejecting parseAttachment rejects the read", async () => {
    const room = `snap-gate-${crypto.randomUUID()}`
    await runInDurableObject(stubFor(room), (_i, s) => {
      s.storage.sql.exec("INSERT INTO messages(id,body) VALUES('a','secret')")
    })
    // The author's one auth hook guards both paths — a tenant check cannot be
    // silently bypassed by the snapshot read.
    await expect(readSyncSnapshot(room, { collection: "messages" }, "forbidden")).rejects.toThrow()
    // ...and a passing identity reads normally.
    const { rows } = await readSyncSnapshot(room, { collection: "messages" })
    expect(rows).toHaveLength(1)
  })

  it("answers a cursor with the rows that tie with the boundary, all of them, then the bounded page", async () => {
    const room = `snap-cursor-${crypto.randomUUID()}`
    await runInDurableObject(stubFor(room), (_i, s) => {
      s.storage.sql.exec("INSERT INTO messages(id,body) VALUES('a','1'),('b','2'),('c','2'),('d','3'),('e','4'),('f','5')")
    })
    const on = (name: string, value: string) => ({ type: "func", name, args: [{ type: "ref", path: ["body"] }, { type: "val", value }] })
    const orderBy = [{ expression: { type: "ref", path: ["body"] }, compareOptions: { direction: "asc", stringSort: "lexical" } }]
    const page = { collection: "messages", where: on("lt", "5"), orderBy, limit: 1 }
    const { rows } = await readSyncSnapshot(room, { ...page, cursor: { whereCurrent: on("eq", "2"), whereFrom: on("gt", "2") } })
    expect(rows.map((r) => r.id)).toEqual(["b", "c", "d"])
    // Half a cursor would read the ties of nothing: every row.
    expect(await readSyncSnapshot(room, { ...page, cursor: { whereFrom: on("gt", "2") } as never })).toEqual({ error: "UNSUPPORTED_QUERY" })
  })

  it("pushes the where predicate into the read", async () => {
    const room = `snap-where-${crypto.randomUUID()}`
    await runInDurableObject(stubFor(room), (_i, s) => {
      s.storage.sql.exec("INSERT INTO messages(id,body) VALUES('a','keep'),('b','drop')")
    })
    // The serialized @tanstack/db IR shape a collection's `where` carries.
    const where = { type: "func", name: "gt", args: [{ type: "ref", path: ["id"] }, { type: "val", value: "a" }] }
    const { rows } = await readSyncSnapshot(room, { collection: "messages", where })
    expect(rows.map((r) => r.id)).toEqual(["b"])
  })

  it("answers an unknown collection with its error code (not empty-success)", async () => {
    const room = `snap-unknown-${crypto.randomUUID()}`
    await runInDurableObject(stubFor(room), () => {}) // materialize schema
    expect(await readSyncSnapshot(room, { collection: "nope" })).toEqual({ error: "UNKNOWN_COLLECTION" })
  })

  it("normalizes BLOB values to Uint8Array — parity with the wire codec (ADR-0017)", async () => {
    const room = `snap-blob-${crypto.randomUUID()}`
    await runInDurableObject(stubFor(room), (_i, s) => {
      // SQLite affinity doesn't coerce blobs: a TEXT column stores this as BLOB
      // and reads it back as ArrayBuffer — exactly what RPC structured clone
      // would leak through where the WS codec normalizes to Uint8Array.
      s.storage.sql.exec("INSERT INTO messages(id,body) VALUES('a', ?)", new Uint8Array([1, 2, 3]))
    })
    const { rows } = await readSyncSnapshot(room, { collection: "messages" })
    expect(rows[0]!.body).toBeInstanceOf(Uint8Array)
    expect(Array.from(rows[0]!.body as Uint8Array)).toEqual([1, 2, 3])
  })
})

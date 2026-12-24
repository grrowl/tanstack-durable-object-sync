import { createCollection, createLiveQueryCollection, createTransaction, eq } from "@tanstack/db"
import { env, runInDurableObject, SELF } from "cloudflare:test"
import { describe, expect, it } from "vitest"
import { doCollectionOptions } from "../src/client/do-collection.ts"
import { type SubHandler, WebSocketTransport, type WebSocketLike } from "../src/client/transport.ts"
import type { TestApi } from "./test-worker.ts"

// WHY (docs/contract.md lines 2 and 3): what a subscription delivers lands whole,
// over whatever core holds. Core queues incoming rows while a local write is in
// flight, so the rows it shows are not all the rows it has. An adapter that looked
// at the shown ones brought deleted rows back, and tried to insert a row twice and
// then stayed stale with clean health. And an answer that cannot be applied ends
// the collection's sync, loudly, before a later one could pass for proof.

const stubFor = (r: string) => env.SYNC_DO.get(env.SYNC_DO.idFromName(r))
const newRoom = (tag: string): string => `aa-${tag}-${crypto.randomUUID()}`
const exec = (r: string, ...statements: Array<string>): Promise<void> =>
  runInDurableObject(stubFor(r), (instance, s) => {
    for (const sql of statements) s.storage.sql.exec(sql)
    ;(instance as unknown as { drainAndBroadcast(): void }).drainAndBroadcast()
  })

function link(r: string) {
  const state = { down: false, frames: 0 }
  const t = new WebSocketTransport<TestApi>({
    url: "unused",
    reconnectDelay: () => 5,
    open: async () => {
      if (state.down) throw new Error("down")
      const ws = (await SELF.fetch(`https://example.com/sync/${r}`, { headers: { Upgrade: "websocket" } })).webSocket!
      ws.accept()
      ws.addEventListener("message", () => void state.frames++)
      return ws as unknown as WebSocketLike
    },
  })
  const drop = async (): Promise<void> => {
    state.down = true
    await runInDurableObject(stubFor(r), (_i, s) => s.getWebSockets().forEach((ws) => ws.close(1000, "drop")))
  }
  return Object.assign(state, { t, drop })
}
type Mode = "eager" | "on-demand"
type Row = { id: string; body: string }
const messages = (t: WebSocketTransport<TestApi>, syncMode: Mode, getKey = (m: Row): string => m.id) =>
  createCollection(doCollectionOptions({ transport: t, table: "messages", getKey, syncMode }))
type Messages = ReturnType<typeof messages>

/** A local write in flight: core queues every incoming change until `settle`. */
function park(col: Messages): () => Promise<void> {
  let settle!: () => void
  const parked = new Promise<void>((res) => (settle = res))
  const tx = createTransaction({ mutationFn: () => parked })
  tx.mutate(() => col.insert({ id: "local", body: "x" }))
  return async () => {
    settle()
    await tx.when("settled")
  }
}
/** A mounted query, so an on-demand collection has a subscription. */
const mount = async (col: Messages, mode: Mode): Promise<void> => {
  if (mode === "eager") return col.preload()
  await createLiveQueryCollection((q) => q.from({ m: col })).preload()
}

describe("rows that arrive while a local write is in flight", () => {
  it("eager: a reload does not bring back a row that was queued and then deleted", async () => {
    const r = newRoom("resurrect")
    const l = link(r)
    const col = messages(l.t, "eager")
    await col.preload()
    const settle = park(col)
    const before = l.frames
    await exec(r, "INSERT INTO messages(id,body) VALUES('a','1')")
    await expect.poll(() => l.frames).toBeGreaterThanOrEqual(before + 2) // the row and its boundary
    expect(col.has("a")).toBe(false) // premise: core has queued it

    await l.drop()
    await exec(r, "DELETE FROM messages")
    const reloaded = col.reload()
    l.down = false
    await reloaded
    await settle()
    expect(col.toArray).toEqual([])
    await exec(r, "INSERT INTO messages(id,body) VALUES('b','2')")
    await expect.poll(() => [...col.keys()]).toEqual(["b"])
    expect(col.health.hasErrors).toBe(false)
    l.t.close()
  })

  for (const mode of ["eager", "on-demand"] as const) {
    it(`${mode}: a queued row that is replaced shows its last value`, async () => {
      const r = newRoom(`replace-${mode}`)
      const l = link(r)
      const col = messages(l.t, mode)
      await mount(col, mode)
      const settle = park(col)
      for (const body of ["1", "2", "3"]) {
        const before = l.frames
        await exec(r, `INSERT OR REPLACE INTO messages(id,body) VALUES('a','${body}')`)
        await expect.poll(() => l.frames).toBeGreaterThanOrEqual(before + 2)
      }
      await l.drop() // and again across a catch-up
      await exec(r, "INSERT OR REPLACE INTO messages(id,body) VALUES('a','4')")
      const before = l.frames
      l.down = false
      await expect.poll(() => l.frames).toBeGreaterThanOrEqual(before + 3) // hello, the row, the boundary
      expect(col.has("a")).toBe(false) // premise: still queued
      await settle()
      expect(col.get("a")).toMatchObject({ body: "4" })
      expect(col.health.hasErrors).toBe(false)
      l.t.close()
    })
  }
})

describe("a snapshot replaces the rows in one commit", () => {
  it("on a reload: what is gone goes, what is new comes, and nothing blinks", async () => {
    const r = newRoom("one-commit")
    await exec(r, "INSERT INTO messages(id,body) VALUES('a','1'),('b','1')")
    const l = link(r)
    const col = messages(l.t, "eager")
    await col.preload()
    await l.drop()
    await exec(r, "DELETE FROM messages WHERE id='b'", "INSERT INTO messages(id,body) VALUES('c','1')")
    const sizes: Array<number> = []
    const batches: Array<Array<string>> = []
    col.subscribeChanges((changes) => {
      batches.push(changes.map((c) => `${c.type} ${c.key}`).sort())
      sizes.push(col.size)
    }, { includeInitialState: true })
    batches.length = sizes.length = 0
    const reloaded = col.reload()
    l.down = false
    await reloaded
    expect([...col.keys()].sort()).toEqual(["a", "c"])
    expect(batches).toEqual([["delete a", "delete b", "insert a", "insert c"]]) // one batch
    expect(sizes).toEqual([2])
    l.t.close()
  })

  it("on a reset: rows kept from an older log go, though the new log never had them", async () => {
    const r = newRoom("reset")
    await exec(r, "INSERT INTO messages(id,body) VALUES('a','1'),('b','1')")
    const l = link(r)
    const col = messages(l.t, "eager")
    await col.preload()
    await l.drop()
    await exec(r, "DELETE FROM messages WHERE id='b'", "DELETE FROM _sync_changes") // older than retention
    l.down = false
    await expect.poll(() => [...col.keys()]).toEqual(["a"])
    expect(col.health.hasErrors).toBe(false)
    l.t.close()
  })
})

describe("a change that cannot be applied", () => {
  const strict = (m: Row): string => {
    if (m.body === "bad") throw new Error("no key for this row")
    return m.id
  }
  for (const mode of ["eager", "on-demand"] as const) {
    it(`${mode}: ends the collection's sync with the error, with nothing of its group applied`, async () => {
      const r = newRoom(`throw-${mode}`)
      await exec(r, "INSERT INTO messages(id,body) VALUES('a','1')")
      const l = link(r)
      const col = messages(l.t, mode, strict)
      const files = createCollection(doCollectionOptions({ transport: l.t, table: "files", getKey: (f) => f.id }))
      await Promise.all([mount(col, mode), files.preload()])
      await exec(r, "INSERT INTO messages(id,body) VALUES('b','1'),('c','bad')")
      await expect.poll(() => col.health.hasErrors).toBe(true)
      expect([...col.keys()]).toEqual(["a"])

      // A later good change must not make it look right again.
      await exec(r, "INSERT INTO messages(id,body) VALUES('d','1')", "INSERT INTO files(id,name) VALUES('f','1')")
      await expect.poll(() => files.has("f")).toBe(true)
      expect([...col.keys()]).toEqual(["a"])
      expect(files.health.hasErrors).toBe(false)

      // The row is mended, and a reload starts again.
      await exec(r, "UPDATE messages SET body='1' WHERE id='c'")
      await col.reload()
      await expect.poll(() => [...col.keys()].sort()).toEqual(["a", "b", "c", "d"])
      expect(col.health.hasErrors).toBe(false)
      l.t.close()
    })
  }

  it("a first snapshot that cannot be applied fails the first load", async () => {
    const r = newRoom("throw-first")
    await exec(r, "INSERT INTO messages(id,body) VALUES('a','1'),('b','bad')")
    const l = link(r)
    const col = messages(l.t, "eager", strict)
    await expect(col.preload()).rejects.toThrow("no key for this row")
    expect([col.status, col.size]).toEqual(["error", 0])
    const od = messages(l.t, "on-demand", strict)
    const one = createLiveQueryCollection((q) => q.from({ m: od }).where(({ m }) => eq(m.body, "bad")))
    await expect(one.preload()).rejects.toThrow("no key for this row")
    expect(od.size).toBe(0)
    l.t.close()
  })

  it("a load whose commit is refused is an error, not a success", async () => {
    const handlers: Array<SubHandler> = []
    const transport = {
      subscribe: (_id: string, _c: string, h: SubHandler) => void handlers.push(h),
      unsubscribe: () => {},
      close: () => {},
    } as unknown as WebSocketTransport<TestApi>
    const options = doCollectionOptions({ transport, table: "messages", getKey: (m) => m.id, syncMode: "on-demand" })
    const run = (options as unknown as { sync: { sync: (p: unknown) => { loadSubset: (o: object) => Promise<void> } } }).sync.sync({
      begin: () => {},
      write: () => {},
      commit: () => {
        if (handlers.length === 0) return true
        const refused = Promise.reject(new Error("refused"))
        refused.catch(() => {}) // as core does
        return refused
      },
      markReady: () => {},
    })
    const load = run.loadSubset({})
    handlers[0]!.onSnapshot([{ id: "a", body: "x" }])
    await expect(load).rejects.toThrow("refused")
  })
})

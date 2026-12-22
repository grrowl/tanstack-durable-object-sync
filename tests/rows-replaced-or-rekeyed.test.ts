import { createCollection } from "@tanstack/db"
import type { SqlStorage } from "@cloudflare/workers-types"
import { env, runInDurableObject, SELF } from "cloudflare:test"
import { describe, expect, it } from "vitest"
import { doCollectionOptions, type WebSocketLike, WebSocketTransport } from "../src/client/index.ts"
import { ensureTriggers, initSchema, readChangesSince } from "../src/server/changes.ts"
import type { TestApi } from "./test-worker.ts"

// WHY: a row can leave a table without a DELETE statement. `INSERT OR REPLACE`
// removes the row that holds a conflicting UNIQUE value, and an UPDATE of the
// primary key leaves no row under the old key. The change log must say so, or
// every subscriber keeps a row the object no longer has until it takes a fresh
// snapshot: later deltas never name that key again.

type ServerApi = { runSyncedWrite: <T>(fn: (sql: SqlStorage) => T) => T }
const api = (i: unknown): ServerApi => i as unknown as ServerApi

/** `op:key` of every logged change, in order. */
function logged(sql: SqlStorage): Array<string> {
  return readChangesSince(sql, 0).map((r) => `${r.op}:${r.key}`)
}

async function waitFor(pred: () => boolean, timeoutMs = 3000): Promise<void> {
  const start = Date.now()
  while (!pred()) {
    if (Date.now() - start > timeoutMs) throw new Error("waitFor timeout")
    await new Promise((r) => setTimeout(r, 5))
  }
}

/** A connected collection over `messages`, seeded with k1, where `body` is unique. */
async function connected() {
  const room = `replaced-${crypto.randomUUID()}`
  const stub = env.SYNC_DO.get(env.SYNC_DO.idFromName(room))
  const transport = new WebSocketTransport<TestApi>({
    url: `https://example.com/sync/${room}`,
    open: async () => {
      const res = await SELF.fetch(`https://example.com/sync/${room}`, { headers: { Upgrade: "websocket" } })
      const ws = res.webSocket
      if (!ws) throw new Error("no webSocket")
      ws.accept()
      return ws as unknown as WebSocketLike
    },
  })
  await transport.connect()
  const write = (query: string) =>
    runInDurableObject(stub, (i) => {
      api(i).runSyncedWrite((sql) => sql.exec(query))
    })
  await runInDurableObject(stub, (_i, s) => {
    s.storage.sql.exec("CREATE UNIQUE INDEX messages_body ON messages(body)")
  })
  await write("INSERT INTO messages(id,body) VALUES('k1','taken')")
  const messages = createCollection(doCollectionOptions({ transport, table: "messages", getKey: (r) => r.id }))
  await messages.preload()
  expect([...messages.keys()]).toEqual(["k1"])
  return { transport, messages, write }
}

describe("a row that leaves without a DELETE statement is logged as deleted", () => {
  it("logs the row INSERT OR REPLACE takes away", async () => {
    await runInDurableObject(env.TEST_DO.get(env.TEST_DO.idFromName(crypto.randomUUID())), (_i, state) => {
      const sql = state.storage.sql
      sql.exec("PRAGMA recursive_triggers = ON") // the mixin's default over a bare DurableObject
      initSchema(sql)
      sql.exec("CREATE TABLE a (id TEXT PRIMARY KEY, slug TEXT UNIQUE)")
      ensureTriggers(sql, [{ table: "a", pk: "id" }])
      sql.exec("INSERT INTO a VALUES('a1','x')")
      sql.exec("INSERT OR REPLACE INTO a VALUES('a2','x')")
      expect(Array.from(sql.exec("SELECT id FROM a"))).toEqual([{ id: "a2" }])
      expect(logged(sql)).toEqual(["insert:a1", "delete:a1", "insert:a2"])
    })
  })

  it("logs the old key of a row whose primary key changed, and only then", async () => {
    await runInDurableObject(env.TEST_DO.get(env.TEST_DO.idFromName(crypto.randomUUID())), (_i, state) => {
      const sql = state.storage.sql
      initSchema(sql)
      sql.exec("CREATE TABLE a (id TEXT PRIMARY KEY, slug TEXT UNIQUE)")
      ensureTriggers(sql, [{ table: "a", pk: "id" }])
      sql.exec("INSERT INTO a VALUES('a1','x')")
      sql.exec("UPDATE a SET slug='y' WHERE id='a1'")
      expect(logged(sql)).toEqual(["insert:a1", "update:a1"])
      sql.exec("UPDATE a SET id='a2' WHERE id='a1'")
      // Sorted: SQLite doesn't promise an order between two AFTER UPDATE triggers.
      expect(logged(sql).sort()).toEqual(["insert:a1", "update:a1", "delete:a1", "update:a2"].sort())
    })
  })

  it("a connected client drops the replaced row", async () => {
    const { transport, messages, write } = await connected()
    await write("INSERT OR REPLACE INTO messages(id,body) VALUES('k2','taken')")
    await waitFor(() => messages.has("k2"))
    expect([...messages.keys()]).toEqual(["k2"])
    transport.close()
  })

  it("a connected client drops the old key of a re-keyed row", async () => {
    const { transport, messages, write } = await connected()
    await write("UPDATE messages SET id='k2' WHERE id='k1'")
    await waitFor(() => messages.has("k2"))
    expect([...messages.keys()]).toEqual(["k2"])
    transport.close()
  })
})

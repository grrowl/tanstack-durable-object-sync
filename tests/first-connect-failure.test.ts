import { createCollection, createLiveQueryCollection, eq } from "@tanstack/db"
import { env, runInDurableObject, SELF } from "cloudflare:test"
import { describe, expect, it } from "vitest"
import { doCollectionOptions } from "../src/client/do-collection.ts"
import { WebSocketTransport, type WebSocketLike } from "../src/client/transport.ts"
import type { TestApi } from "./test-worker.ts"

// WHY (docs/contract.md lines 1 and 14): a first load ends, with its rows or with
// an error. A failed dial is retried, so a short outage at page load costs a wait
// and nothing else. An outage longer than the time limit rejects the load with the
// cause, and the app starts again: `reload()` for a collection, a new query for an
// on-demand one.

const room = (tag: string): string => `fcf-${tag}-${crypto.randomUUID()}`
const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms))

interface Dial {
  down: boolean
  failed?: number
}
/** A real transport to the DO whose dial fails while `dial.down`. */
function transportFor(r: string, dial: Dial, timeoutMs = 5_000): WebSocketTransport<TestApi> {
  return new WebSocketTransport<TestApi>({
    url: `https://example.com/sync/${r}`,
    reconnectDelay: () => 5,
    timeoutMs,
    open: async () => {
      if (dial.down) {
        dial.failed = (dial.failed ?? 0) + 1
        throw new Error("dial failed: server unreachable")
      }
      const res = await SELF.fetch(`https://example.com/sync/${r}`, { headers: { Upgrade: "websocket" } })
      const ws = res.webSocket
      if (!ws) throw new Error("no webSocket")
      ws.accept()
      return ws as unknown as WebSocketLike
    },
  })
}
/** A room whose DO has its schema and one row. */
async function seededRoom(tag: string): Promise<string> {
  const r = room(tag)
  const t = transportFor(r, { down: false })
  await t.connect() // the upgrade creates the schema
  await runInDurableObject(env.SYNC_DO.get(env.SYNC_DO.idFromName(r)), (_i, s) => {
    s.storage.sql.exec("INSERT INTO messages(id,body) VALUES('seed','hi')")
  })
  t.close()
  return r
}
/** Reject if `p` has not settled in time: a hang must fail the assertion that
 *  awaits it, not time the whole test out. */
function within<T>(p: Promise<T>, ms = 1500): Promise<T> {
  return Promise.race([p, sleep(ms).then(() => Promise.reject(new Error(`still pending after ${ms} ms`)))])
}

describe("a server that is unreachable at the first load", () => {
  const collection = (t: WebSocketTransport<TestApi>, syncMode: "eager" | "on-demand") =>
    createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (m) => m.id, syncMode }))
  const query = (messages: ReturnType<typeof collection>) =>
    createLiveQueryCollection((q) => q.from({ m: messages }).where(({ m }) => eq(m.body, "hi")))

  for (const syncMode of ["eager", "on-demand"] as const) {
    it(`${syncMode}: a load that waited out a short outage gets its rows`, async () => {
      const dial: Dial = { down: true }
      const t = transportFor(await seededRoom(syncMode), dial)
      const hi = query(collection(t, syncMode))
      const loaded = hi.preload()
      await expect.poll(() => dial.failed).toBeGreaterThan(2)
      expect(hi.status).toBe("loading")
      dial.down = false
      await within(loaded)
      expect(hi.get("seed")).toMatchObject({ id: "seed", body: "hi" })
      t.close()
    })
  }

  it("eager: past the time limit preload() rejects with the cause, and reload() recovers", async () => {
    const dial: Dial = { down: true }
    const t = transportFor(await seededRoom("eager-limit"), dial, 500)
    const messages = collection(t, "eager")
    await expect(within(messages.preload())).rejects.toThrow(/no answer within 500 ms.*dial failed: server unreachable/)
    expect(messages.status).toBe("error")

    dial.down = false
    await within(messages.reload())
    expect(messages.get("seed")).toMatchObject({ id: "seed", body: "hi" })
    t.close()
  })

  it("on-demand: past the time limit the query fails with the cause, and a new query loads", async () => {
    const dial: Dial = { down: true }
    const t = transportFor(await seededRoom("od-limit"), dial, 500)
    const messages = collection(t, "on-demand")
    await within(messages.preload()) // usable with no socket: its queries wait for their own rows
    const failed = query(messages)
    await expect(within(failed.preload())).rejects.toThrow(/dial failed: server unreachable/)
    expect(messages.health.hasErrors).toBe(false)

    dial.down = false
    const hi = query(messages) // the same request: the failed load was not kept
    await within(hi.preload())
    expect(hi.get("seed")).toMatchObject({ id: "seed", body: "hi" })
    t.close()
  })
})

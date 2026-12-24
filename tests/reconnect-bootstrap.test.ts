import { createCollection, createLiveQueryCollection, eq, gt } from "@tanstack/db"
import { env, runInDurableObject, SELF } from "cloudflare:test"
import { describe, expect, it } from "vitest"
import { doCollectionOptions } from "../src/client/do-collection.ts"
import { WebSocketTransport, type WebSocketLike } from "../src/client/transport.ts"
import { silent } from "./handlers.ts"
import type { TestApi } from "./test-worker.ts"

// WHY: a sub that drops before its first snapshot is complete has no place in the
// log. It must start again from a snapshot, not from a place another sub reached,
// and what the partial first snapshot brought must not outlive the restart.

const room = (tag: string): string => `rb-${tag}-${crypto.randomUUID()}`
const stubFor = (r: string) => env.SYNC_DO.get(env.SYNC_DO.idFromName(r))
async function waitFor(pred: () => boolean, timeoutMs = 3000): Promise<void> {
  const start = Date.now()
  while (!pred()) {
    if (Date.now() - start > timeoutMs) throw new Error("waitFor timeout")
    await new Promise((r) => setTimeout(r, 5))
  }
}
const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms))
async function seed(r: string, bodies: Array<string>): Promise<void> {
  await runInDurableObject(stubFor(r), (instance, s) => {
    bodies.forEach((b, i) => s.storage.sql.exec("INSERT INTO messages(id,body) VALUES(?,?)", `m${String(i).padStart(2, "0")}`, b))
    ;(instance as unknown as { drainAndBroadcast(): void }).drainAndBroadcast()
  })
}
async function serverExec(r: string, sql: string, ...args: Array<unknown>): Promise<void> {
  await runInDurableObject(stubFor(r), (instance, s) => {
    s.storage.sql.exec(sql, ...args)
    ;(instance as unknown as { drainAndBroadcast(): void }).drainAndBroadcast()
  })
}
const dropSocket = (r: string) =>
  runInDurableObject(stubFor(r), (_i, state) => {
    for (const sock of state.getWebSockets()) sock.close(1000, "drop")
  })

interface Gate {
  hold: boolean
  queue: Array<() => void>
}
/** A real transport whose inbound frames can be held (in order) while `hold`. */
function transportFor(r: string, gate: Gate): WebSocketTransport<TestApi> {
  return new WebSocketTransport<TestApi>({
    url: `https://example.com/sync/${r}`,
    reconnectDelay: () => 0,
    open: async () => {
      const res = await SELF.fetch(`https://example.com/sync/${r}`, { headers: { Upgrade: "websocket" } })
      const ws = res.webSocket
      if (!ws) throw new Error("no webSocket")
      ws.accept()
      return {
        send: (d) => ws.send(d as never),
        close: (c, reason) => ws.close(c, reason),
        addEventListener: (type, fn) => {
          if (type !== "message") return ws.addEventListener(type as never, fn as never)
          ws.addEventListener("message", (ev) => {
            if (gate.hold) gate.queue.push(() => fn(ev as never))
            else fn(ev as never)
          })
        },
        removeEventListener: () => {},
      } satisfies WebSocketLike
    },
  })
}

describe("reconnect before a sub's first snapshot", () => {
  it("a sub that never bootstrapped restarts from a snapshot, not a catch-up", async () => {
    // A drop after a new sub was sent but before its snap-end, with another sub
    // already further on, used to resume it from there: the DO
    // answered a catch-up (changed keys only), its rows never loaded and its
    // load hung.
    const r = room("f7")
    const gate: Gate = { hold: false, queue: [] }
    const t = transportFor(r, gate)
    await seed(r, ["01", "02", "03", "04", "05", "06"])
    const messages = createCollection(
      doCollectionOptions({ transport: t, table: "messages", getKey: (m) => m.id, syncMode: "on-demand" }),
    )
    const q1 = createLiveQueryCollection((q) => q.from({ m: messages }).where(({ m }) => gt(m.body, "04")))
    await q1.preload()
    await waitFor(() => q1.size === 2)

    gate.hold = true
    const q2 = createLiveQueryCollection((q) => q.from({ m: messages }).where(({ m }) => eq(m.body, "01")))
    const loaded = q2.preload()
    await waitFor(() => gate.queue.length === 2) // q2's sub was sent and answered; the answer is lost in the drop
    gate.queue.length = 0 // the dead socket's frames never arrive
    gate.hold = false
    await dropSocket(r)
    await loaded
    await waitFor(() => q2.size === 1)
    expect(q1.size).toBe(2)
    t.close()
  })

  it("an eager sub restarted after a partial first snapshot carries no deleted row over", async () => {
    // Part of the first snapshot arrived, then the socket dropped and the DO
    // deleted one of those rows.
    const r = room("eager-partial")
    const gate: Gate = { hold: false, queue: [] }
    const t = transportFor(r, gate)
    await seed(r, ["a", "b", "c"])
    const messages = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (m) => m.id }))
    await t.connect()
    gate.hold = true
    void messages.preload().catch(() => {})
    await waitFor(() => gate.queue.length === 4) // snap m00, snap m01, snap m02, snap-end are held
    gate.queue.splice(0).slice(0, 2).forEach((deliver) => deliver()) // m00, m01 arrive; the rest is lost
    await serverExec(r, "DELETE FROM messages WHERE id = ?", "m01")
    await waitFor(() => gate.queue.length === 2)
    gate.queue.length = 0 // its delta and the boundary die with the socket
    gate.hold = false
    await dropSocket(r)
    await waitFor(() => messages.size === 2)
    await sleep(50)
    expect(messages.get("m01")).toBeUndefined()
    expect([...messages.keys()].sort()).toEqual(["m00", "m02"])
    t.close()
  })
})

describe("a fetch page from an abandoned socket", () => {
  it("rejects its fetch instead of delivering rows the fresh socket may already have replaced", async () => {
    // The fresh socket's catch-up may delete a row the old socket's in-flight page
    // still carries. Installing that page would bring the row back for good,
    // because no later delta mentions it, so the page ends with an error.
    const r = room("stale-page")
    const gate: Gate = { hold: false, queue: [] }
    const t = transportFor(r, gate)
    await seed(r, ["a", "b"])
    await new Promise<void>((loaded) => t.subscribe("A", "messages", silent({ onSnapshot: () => loaded() })))

    gate.hold = true
    const settled = t.fetch({ t: "fetch", fetchId: "f-stale", collection: "messages", limit: 10 }).then(
      () => "resolved",
      (e: Error) => `rejected: ${e.message}`,
    )
    await waitFor(() => gate.queue.length >= 1) // the page is held on the old socket
    const held = gate.queue.splice(0)
    gate.hold = false
    await dropSocket(r)
    await t.connect()
    held.forEach((deliver) => deliver()) // the old socket's page lands after the switch
    expect(await settled).toMatch(/^rejected: .*connection lost before the page arrived/)
    t.close()
  })
})

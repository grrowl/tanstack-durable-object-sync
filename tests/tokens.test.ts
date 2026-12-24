import { env, evictDurableObject, runInDurableObject, SELF } from "cloudflare:test"
import { describe, expect, it } from "vitest"
import { type SubHandler, WebSocketTransport, type WebSocketLike } from "../src/client/transport.ts"
import type { ClientFrame, Token } from "../src/wire/frames.ts"
import { type Fake, fakes } from "./fake-socket.ts"
import { recorder, silent } from "./handlers.ts"

// WHY (docs/contract.md lines 2, 4 and 5): a token vouches for every row its
// subscription holds, so it may move only with an answer of that subscription's
// own, whole and applied. Everything else that carries a position (a receipt, a
// page, a neighbour's answer, a group cut short) must leave it alone, or a reconnect
// skips changes and nothing ever repairs that. The first half reads the tokens a
// client sends on its next socket. The second half checks the rows against a real
// object whose log was replaced or outran the client.

/** The token each subscription sent on `socket`. */
const tokens = (socket: Fake): Record<string, Token | null> =>
  Object.fromEntries(socket.sent.filter((f) => f.t === "sub").map((f) => [(f as Extract<ClientFrame, { t: "sub" }>).subId, (f as { token?: Token }).token ?? null]))
const at = (seq: string, logId = "log-1"): Token => ({ logId, seq })

describe("what moves a token", () => {
  /** Two subscriptions, `a` answered at 5 and `b` not at all; `next` drops the
   *  socket and says what each resumes from. */
  async function pair(a: SubHandler = silent(), b: SubHandler = silent()) {
    const { t, sockets } = fakes()
    t.subscribe("a", "messages", a)
    t.subscribe("b", "files", b)
    await t.connect()
    sockets[0]!.frame({ t: "snap-end", sub: "a", seq: "5" })
    const next = async (): Promise<Record<string, Token | null>> => {
      const n = sockets.length
      sockets.at(-1)!.drop(1006)
      await expect.poll(() => sockets[n]?.sent.length).toBe(3)
      return tokens(sockets[n]!)
    }
    return { t, sockets, next }
  }

  it("its own snapshot, and nobody else's", async () => {
    const { t, next } = await pair()
    expect(await next()).toEqual({ a: at("5"), b: null })
    t.close()
  })

  it("its own catch-up, also an empty one, and nobody else's", async () => {
    const { t, sockets, next } = await pair()
    sockets[0]!.frame({ t: "snap-end", sub: "b", seq: "5" })
    await next()
    sockets[1]!.frame({ t: "uptodate", sub: "a", seq: "9" })
    expect(await next()).toEqual({ a: at("9"), b: at("5") })
    t.close()
  })

  it("not a receipt, and not a page", async () => {
    const { t, sockets, next } = await pair()
    const write = t.sendMut({ t: "mut", txId: "w", collection: "messages", ops: [{ type: "delete", key: "x" }] })
    const page = t.fetch({ t: "fetch", fetchId: "p", collection: "messages" })
    sockets[0]!.frame({ t: "committed", txId: "w", seq: "7" })
    sockets[0]!.frame({ t: "page", fetchId: "p", rows: [], seq: "8" })
    await Promise.all([write, page])
    expect(await next()).toEqual({ a: at("5"), b: null })
    t.close()
  })

  it("a broadcast, for a subscription that is live on this socket and no other", async () => {
    const { t, sockets, next } = await pair()
    sockets[0]!.frame({ t: "snap-end", sub: "b", seq: "6" })
    sockets[0]!.frame({ t: "uptodate", seq: "7" }) // for both, though neither changed
    expect(await next()).toEqual({ a: at("7"), b: at("7") })
    // On the new socket only `a` has caught up when a live write is broadcast.
    sockets[1]!.frame({ t: "uptodate", sub: "a", seq: "8" })
    sockets[1]!.frame({ t: "uptodate", seq: "9" })
    expect(await next()).toEqual({ a: at("9"), b: at("7") })
    t.close()
  })

  it("not a group that a drop cut short: it is not delivered, then or later", async () => {
    const a = recorder()
    const b = recorder()
    const { t, sockets, next } = await pair(a.handler, b.handler)
    sockets[0]!.frame({ t: "snap", sub: "b", key: "f", row: { id: "f" }, seq: "6" })
    sockets[0]!.frame({ t: "d", sub: "a", key: "x", op: "insert", cols: { id: "x" }, seq: "6" })
    expect(await next()).toEqual({ a: at("5"), b: null })
    sockets[1]!.frame({ t: "uptodate", sub: "a", seq: "5" })
    sockets[1]!.frame({ t: "snap-end", sub: "b", seq: "5" })
    expect(a.events).toEqual([["snap-end"]])
    expect(b.events).toEqual([["snap-end"]])
    t.close()
  })

  it("a reset takes it away at once, also when the snapshot that follows is cut short", async () => {
    // Kept, it could pass for proof once this log has grown past it.
    const a = recorder()
    const { t, sockets, next } = await pair(a.handler)
    await next()
    sockets[1]!.frame({ t: "reset", sub: "a" })
    sockets[1]!.frame({ t: "snap", sub: "a", key: "x", row: { id: "x" }, seq: "2" })
    expect(await next()).toEqual({ a: null, b: null })
    expect(a.events).toEqual([["snap-end"], ["reset"]])
    t.close()
  })

  it("a new log's answer, also to a lower position", async () => {
    const { t, sockets } = fakes({ greet: false })
    t.subscribe("a", "messages", silent())
    await expect.poll(() => sockets.length).toBe(1)
    sockets[0]!.hello("old")
    sockets[0]!.frame({ t: "snap-end", sub: "a", seq: "90" })
    sockets[0]!.drop(1006)
    await expect.poll(() => sockets.length).toBe(2)
    sockets[1]!.hello("new")
    expect(tokens(sockets[1]!)).toEqual({ a: at("90", "old") }) // the server says what it is worth
    sockets[1]!.frame({ t: "reset", sub: "a" })
    sockets[1]!.frame({ t: "snap-end", sub: "a", seq: "3" })
    sockets[1]!.drop(1006)
    await expect.poll(() => sockets.length).toBe(3)
    sockets[2]!.hello("new")
    expect(tokens(sockets[2]!)).toEqual({ a: at("3", "new") })
    t.close()
  })

  it("not an answer its handler could not apply: the subscription ends instead", async () => {
    const errors: Array<string> = []
    const bad: SubHandler = {
      onSnapshot: () => {},
      onChanges: () => {
        throw new Error("cannot apply")
      },
      onError: (e) => errors.push(e.message),
    }
    const { t, sockets } = await pair(bad)
    sockets[0]!.frame({ t: "d", sub: "a", key: "x", op: "delete", seq: "6" })
    sockets[0]!.frame({ t: "uptodate", seq: "6" })
    sockets[0]!.frame({ t: "uptodate", seq: "7" })
    expect(errors).toEqual(["cannot apply"])
    expect(sockets[0]!.sent.at(-1)).toEqual({ t: "unsub", subId: "a" })
    sockets[0]!.drop(1006)
    await expect.poll(() => sockets[1]?.sent.length).toBe(2)
    expect(tokens(sockets[1]!)).toEqual({ b: null }) // the other one goes on
    t.close()
  })
})

describe("a token that cannot prove the rows, against a real object", () => {
  const stubFor = (r: string) => env.SYNC_DO.get(env.SYNC_DO.idFromName(r))
  const write = (r: string, ...ids: Array<string>): Promise<void> =>
    runInDurableObject(stubFor(r), (instance, s) => {
      for (const id of ids) s.storage.sql.exec("INSERT INTO messages(id,body) VALUES(?, 'x')", id)
      ;(instance as unknown as { drainAndBroadcast(): void }).drainAndBroadcast()
    })

  /** A live subscription that holds `ids`. While `down` it cannot reconnect. */
  async function live(r: string) {
    const rows = new Set<string>()
    const state = { down: false, resets: 0, answers: 0 }
    const t = new WebSocketTransport({
      url: "unused",
      reconnectDelay: () => 5,
      open: async () => {
        if (state.down) throw new Error("down")
        const ws = (await SELF.fetch(`https://example.com/sync/${r}`, { headers: { Upgrade: "websocket" } })).webSocket!
        ws.accept()
        return ws as unknown as WebSocketLike
      },
    })
    t.subscribe("s", "messages", {
      onSnapshot: (all) => {
        state.answers++
        rows.clear()
        for (const row of all) rows.add((row as { id: string }).id)
      },
      onChanges: (changes) => {
        for (const { op, key } of changes) op === "delete" ? rows.delete(key as string) : rows.add(key as string)
      },
      onReset: () => void state.resets++,
      onError: () => {},
    })
    await expect.poll(() => state.answers).toBe(1)
    const drop = async (): Promise<void> => {
      state.down = true
      await runInDurableObject(stubFor(r), (_i, s) => s.getWebSockets().forEach((ws) => ws.close(1000, "drop")))
    }
    return { t, state, drop, ids: () => [...rows].sort() }
  }

  it("storage was recreated, and the new log has passed the old position", async () => {
    const r = `tok-recreated-${crypto.randomUUID()}`
    await write(r, "old1", "old2", "old3")
    const c = await live(r)
    await c.drop()
    await runInDurableObject(stubFor(r), (_i, s) => s.storage.deleteAll())
    await evictDurableObject(stubFor(r)) // the next access runs the constructor on empty storage
    await write(r, "new1", "new2", "new3", "new4", "new5")
    c.state.down = false
    await expect.poll(c.ids).toEqual(["new1", "new2", "new3", "new4", "new5"])
    expect(c.state.resets).toBe(1)
    c.t.close()
  })

  it("after such a reset the next reconnect resumes in the new log", async () => {
    // The old position used to stay, above the new head. Once the log passed it the
    // client resumed from there and missed what lay between.
    const r = `tok-next-${crypto.randomUUID()}`
    await write(r, "old1", "old2", "old3", "old4", "old5")
    const c = await live(r)
    await c.drop()
    await runInDurableObject(stubFor(r), (_i, s) => s.storage.deleteAll())
    await evictDurableObject(stubFor(r))
    await write(r, "a")
    c.state.down = false
    await expect.poll(c.ids).toEqual(["a"])

    await c.drop()
    await write(r, "b1", "b2", "b3", "b4", "b5", "b6")
    c.state.down = false
    await expect.poll(c.ids).toEqual(["a", "b1", "b2", "b3", "b4", "b5", "b6"])
    expect(c.state).toMatchObject({ resets: 1, answers: 2 }) // a catch-up, not a third snapshot
    c.t.close()
  })
})

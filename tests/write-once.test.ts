import { env, evictDurableObject, runInDurableObject, SELF } from "cloudflare:test"
import { describe, expect, it } from "vitest"
import { type SubHandler, WebSocketTransport, type WebSocketLike } from "../src/client/transport.ts"
import { createFrameCodec } from "../src/wire/frame-codec.ts"
import type { ClientFrame, ServerFrame } from "../src/wire/frames.ts"
import type { GatedApi, GatedTestDO } from "./test-worker.ts"

// WHY: the client sends a write again when its socket drops, so the object must
// know, also after a restart, whether that write already ran. A mutation's
// receipt is part of its transaction. A command is not a transaction, so it
// reserves its txId before it runs, and an interrupted one is never run again
// (contract 8 and 10).

const codec = createFrameCodec()
// A new stub each time: a stub to an object that was aborted stays broken.
const stub = (room: string) => env.GATED_DO.get(env.GATED_DO.idFromName(room)) as DurableObjectStub<GatedTestDO>
const parked = (room: string, tag: string) => runInDurableObject(stub(room), (i: GatedTestDO) => i.gateParked(tag))
const release = (room: string, tag: string) => runInDurableObject(stub(room), (i: GatedTestDO) => i.gateRelease(tag))
const rows = (room: string) =>
  runInDurableObject(stub(room), (_i, s) => Array.from(s.storage.sql.exec("SELECT body FROM gated")))

async function openWs(room: string): Promise<WebSocket> {
  const ws = (await SELF.fetch(`https://example.com/gated/${room}`, { headers: { Upgrade: "websocket" } })).webSocket!
  ws.accept()
  return ws
}

/** Send `frame` and resolve with the receipt for its txId on `ws`. */
function sendForReceipt(ws: WebSocket, frame: Extract<ClientFrame, { t: "mut" | "call" }>): Promise<ServerFrame> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`no receipt for ${frame.txId}`)), 2000)
    ws.addEventListener("message", (e) => {
      const f = codec.decode(e.data as ArrayBuffer) as ServerFrame
      if ((f.t !== "committed" && f.t !== "rejected") || f.txId !== frame.txId) return
      clearTimeout(timer)
      resolve(f)
    })
    ws.send(codec.encode(frame))
  })
}

const append = (txId: string, tag: string) => ({ t: "call", txId, name: "append", args: { tag } }) as const

describe("a mutation and its receipt are one transaction", () => {
  it("a mutation whose receipt cannot be stored has not applied", async () => {
    const room = "once-mut"
    const ws = await openWs(room)
    await release(room, "once-mut-tag")
    await runInDurableObject(stub(room), (_i, s) => {
      s.storage.sql.exec(`CREATE TRIGGER no_receipt BEFORE INSERT ON _sync_seen_tx WHEN NEW.ok = 1
                          BEGIN SELECT RAISE(ABORT, 'no receipt'); END`)
    })
    const receipt = await sendForReceipt(ws, {
      t: "mut",
      txId: "M",
      collection: "gated",
      ops: [{ type: "insert", key: "r", cols: { id: "r", body: "once-mut-tag" } }],
    })
    expect(receipt).toMatchObject({ t: "rejected", error: { code: "EXECUTE_FAILED" } })
    expect(await rows(room)).toEqual([])
    ws.close()
  })
})

describe("a command runs at most once for its txId", () => {
  it("the object restarts while it awaits: the resend is refused with OUTCOME_UNKNOWN", async () => {
    const room = "once-restart"
    const tag = "once-restart-tag"
    let opens = 0
    const t = new WebSocketTransport<GatedApi>({
      url: `https://example.com/gated/${room}`,
      reconnectDelay: () => 5,
      open: async () => {
        opens++
        return (await openWs(room)) as unknown as WebSocketLike
      },
    })
    const handler: SubHandler = { onSnap() {}, onSnapEnd() {}, onDelta() {}, onUptodate() {}, onReset() {} }
    await t.subscribe("s1", "gated", handler) // a resend needs a live subscription

    const outcome = t.call.append({ tag }).catch((e: unknown) => e)
    await expect.poll(() => parked(room, tag)).toBe(1)
    await runInDurableObject(stub(room), (_i, state) => state.abort("restart")).catch(() => {})
    // A second run would now finish, and add a second row.
    await runInDurableObject(stub(room), (i: GatedTestDO) => i.gateOpen(tag))

    expect(await outcome).toMatchObject({ name: "MutationRejectedError", code: "OUTCOME_UNKNOWN" })
    expect(opens).toBe(2)
    expect(await rows(room)).toEqual([{ body: tag }])
    t.close()
  })

  it("a resend while it still runs waits for its result, and is not refused", async () => {
    const room = "once-running"
    const tag = "once-running-tag"
    const [ws1, ws2] = [await openWs(room), await openWs(room)]
    const first = sendForReceipt(ws1, append("C", tag))
    await expect.poll(() => parked(room, tag)).toBe(1)
    const second = sendForReceipt(ws2, append("C", tag))
    // Frames on one socket dispatch in order, so the resend is waiting by now.
    await sendForReceipt(ws2, { t: "call", txId: "barrier", name: "echo", args: null })
    await release(room, tag)

    expect(await first).toMatchObject({ t: "committed", result: { rows: 1 } })
    expect(await second).toMatchObject({ t: "committed", result: { rows: 1 } })
    ws1.close()
    ws2.close()
  })

  it("the object restarts after it settled: the resend gets its result", async () => {
    const room = "once-settled"
    const tag = "once-settled-tag"
    const ws = await openWs(room)
    await release(room, tag)
    const first = await sendForReceipt(ws, append("C", tag))
    expect(first).toMatchObject({ t: "committed", result: { rows: 1 } })
    await evictDurableObject(stub(room))
    expect(await sendForReceipt(ws, append("C", tag))).toEqual(first)
    expect(await rows(room)).toEqual([{ body: tag }])
    ws.close()
  })
})

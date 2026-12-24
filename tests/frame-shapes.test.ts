import { env, runInDurableObject, SELF } from "cloudflare:test"
import { expect, it } from "vitest"
import { createFrameCodec } from "../src/wire/frame-codec.ts"
import type { ClientFrame, ServerFrame } from "../src/wire/frames.ts"
import { sayHello } from "./hello.ts"

// WHY: a position on a frame says "you have everything up to here". Only the end of
// an answer, or of a broadcast, can say that. A number on a row, a page or a receipt
// is one that a client could resume from and lose changes. This is the exact shape of
// every frame the server sends in a session, so none comes back unnoticed.

const codec = createFrameCodec()

it("only the frame that ends an answer or a broadcast carries a position", async () => {
  const room = `shapes-${crypto.randomUUID()}`
  const stub = env.SYNC_DO.get(env.SYNC_DO.idFromName(room))
  await runInDurableObject(stub, (instance, s) => {
    s.storage.sql.exec("INSERT INTO messages(id,body) VALUES('a','1')")
    ;(instance as unknown as { drainAndBroadcast(): void }).drainAndBroadcast()
  })
  const ws = (await SELF.fetch(`https://example.com/sync/${room}`, { headers: { Upgrade: "websocket" } })).webSocket!
  const logId = await sayHello(ws)
  const frames: Array<ServerFrame> = []
  ws.addEventListener("message", (e) => void frames.push(codec.decode(e.data as ArrayBuffer) as ServerFrame))
  /** Send one frame and return what comes back, up to `last`. */
  const ask = async (f: ClientFrame, last: ServerFrame["t"]): Promise<Array<ServerFrame>> => {
    frames.length = 0
    ws.send(codec.encode(f))
    await expect.poll(() => frames.at(-1)?.t).toBe(last)
    return [...frames]
  }

  const row = { id: "a", body: "1" }
  const added = { id: "b", body: "2" }
  const insert: ClientFrame = { t: "mut", txId: "t1", collection: "messages", ops: [{ type: "insert", key: "b", cols: added }] }
  expect(await ask({ t: "sub", subId: "s", collection: "messages" }, "snap-end")).toEqual([
    { t: "snap", sub: "s", row },
    { t: "snap-end", sub: "s", seq: "1" },
  ])
  expect(await ask(insert, "committed")).toEqual([
    { t: "d", sub: "s", key: "b", op: "insert", cols: added },
    { t: "uptodate", seq: "2" },
    { t: "committed", txId: "t1" },
  ])
  expect(await ask(insert, "committed")).toEqual([{ t: "committed", txId: "t1", result: null }]) // the replayed receipt
  expect(await ask({ t: "call", txId: "t2", name: "echo", args: 1 }, "committed")).toEqual([{ t: "committed", txId: "t2", result: { echoed: 1 } }])
  expect(await ask({ t: "fetch", fetchId: "f", collection: "messages" }, "page")).toEqual([{ t: "page", fetchId: "f", rows: [row, added] }])
  expect(await ask({ t: "sub", subId: "c", collection: "messages", token: { logId, seq: "1" } }, "uptodate")).toEqual([
    { t: "d", sub: "c", key: "b", op: "insert", cols: added },
    { t: "uptodate", sub: "c", seq: "2" },
  ])
  ws.close()
})

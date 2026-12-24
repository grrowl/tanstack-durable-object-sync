import { env, runInDurableObject, SELF } from "cloudflare:test"
import { createCollection } from "@tanstack/db"
import { describe, expect, it } from "vitest"
import { doCollectionOptions } from "../src/client/do-collection.ts"
import { WebSocketTransport, type WebSocketLike } from "../src/client/transport.ts"
import { createFrameCodec } from "../src/wire/frame-codec.ts"
import type { TestApi } from "./test-worker.ts"

// WHY: a frame that is lost and followed by a good boundary leaves the client
// wrong for ever, because the boundary claims a position whose change it never
// got. The side that knows a frame was lost ends the socket, and the normal
// reconnect repairs the gap (contract 7).

const codec = createFrameCodec()
const stubFor = (room: string) => env.SYNC_DO.get(env.SYNC_DO.idFromName(room))

type Inbound = (data: unknown) => unknown

/** A real client whose inbound messages pass through `inbound`. */
async function client(room: string, inbound: Inbound = (d) => d) {
  const sockets: Array<WebSocket> = []
  const closeCodes: Array<number> = []
  const t = new WebSocketTransport<TestApi>({
    url: `https://example.com/sync/${room}`,
    reconnectDelay: () => 5,
    open: async () => {
      const ws = (await SELF.fetch(`https://example.com/sync/${room}`, { headers: { Upgrade: "websocket" } })).webSocket!
      ws.accept()
      sockets.push(ws)
      ws.addEventListener("close", (e) => closeCodes.push(e.code))
      return {
        send: (d) => ws.send(d),
        close: (code, reason) => ws.close(code, reason),
        addEventListener: (type, l) =>
          ws.addEventListener(type as "message", (e) => l(type === "message" ? { data: inbound(e.data) } : (e as never))),
        removeEventListener: () => {},
      } satisfies WebSocketLike
    },
  })
  const messages = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id }))
  await messages.preload()
  return { t, messages, sockets, closeCodes }
}

const write = (room: string, id: string): Promise<void> =>
  runInDurableObject(stubFor(room), (instance) => {
    ;(instance as unknown as { runSyncedWrite(fn: (sql: SqlStorage) => void): void }).runSyncedWrite((sql) => {
      sql.exec("INSERT INTO messages(id, body) VALUES (?, 'x')", id)
    })
  })

describe("a stream that may have lost a frame is closed", () => {
  it("server: a send that throws closes the socket with 1011, and the client gets the row", async () => {
    const room = "lost-server-send"
    const c = await client(room)
    await write(room, "before") // the client now has a position to resume from
    await expect.poll(() => c.messages.has("before")).toBe(true)
    await runInDurableObject(stubFor(room), (_i, state) => {
      const ws = state.getWebSockets()[0]!
      ws.send = () => {
        delete (ws as { send?: unknown }).send // one failure, then the real `send` again
        throw new Error("send failed")
      }
    })

    await write(room, "lost")
    await expect.poll(() => c.messages.has("lost")).toBe(true)
    expect(c.closeCodes).toEqual([1011])
    expect(c.sockets.length).toBe(2)
    c.t.close()
  })

  it("client: a frame it cannot decode drops the socket, and the client gets the row", async () => {
    const room = "lost-client-decode"
    let corrupt = false
    const c = await client(room, (data) => {
      if (!corrupt || codec.decode(data as ArrayBuffer).t !== "d") return data
      corrupt = false
      return new Uint8Array([0xc1]).buffer // a byte MessagePack never uses
    })
    await write(room, "before")
    await expect.poll(() => c.messages.has("before")).toBe(true)

    corrupt = true
    await write(room, "lost")
    await expect.poll(() => c.messages.has("lost")).toBe(true)
    expect(c.sockets.length).toBe(2)
    c.t.close()
  })

  it("client: a text message is not a frame, so an app's own ping/pong keeps the socket", async () => {
    const room = "lost-text"
    const texts: Array<unknown> = []
    const c = await client(room, (data) => {
      if (typeof data === "string") texts.push(data)
      return data
    })
    c.sockets[0]!.send("ping") // answered "pong" by the object's auto-response
    await expect.poll(() => texts).toEqual(["pong"])
    await write(room, "after")
    await expect.poll(() => c.messages.has("after")).toBe(true)
    expect(c.sockets.length).toBe(1)
    c.t.close()
  })
})

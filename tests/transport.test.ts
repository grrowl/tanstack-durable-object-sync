import { env, runInDurableObject, SELF } from "cloudflare:test"
import { describe, expect, it } from "vitest"
import { MutationRejectedError, WebSocketTransport, type WebSocketLike } from "../src/client/transport.ts"
import type { ClientFrame } from "../src/wire/frames.ts"
import { createFrameCodec } from "../src/wire/frame-codec.ts"
import { recorder } from "./handlers.ts"
import { answersHello } from "./hello.ts"

// WHY: the transport is the client half of the inversion. These drive the real
// transport against the real DO (the workerd accepted socket is injected as the
// opener, since workerd has no `new WebSocket(url)`). They pin: snapshot frames
// reach the handler, a mutation is confirmed AND its delta applied before the
// confirmation resolves, the single cursor advances on commit boundaries, a
// rejected write surfaces as an error, and a command returns its result.

// Minimal slice of the test-worker schema Api: enough to name-check + infer the
// `echo` command's args/result through the transport's typed `sendCall`.
type TestApi = {
  commands: {
    echo: { __args?: { n: number }; __result?: { echoed: { n: number } } }
  }
}

const codec = createFrameCodec()

function connect(room: string): Promise<WebSocketTransport<TestApi>> {
  const t = new WebSocketTransport<TestApi>({
    url: `https://example.com/sync/${room}`,
    open: async () => {
      const res = await SELF.fetch(`https://example.com/sync/${room}`, { headers: { Upgrade: "websocket" } })
      const ws = res.webSocket
      if (!ws) throw new Error("no webSocket")
      ws.accept()
      return ws as unknown as WebSocketLike
    },
  })
  return t.connect().then(() => t)
}

async function waitFor(pred: () => boolean, timeoutMs = 2000): Promise<void> {
  const start = Date.now()
  while (!pred()) {
    if (Date.now() - start > timeoutMs) throw new Error("waitFor timeout")
    await new Promise((r) => setTimeout(r, 5))
  }
}

const mut = (txId: string, key: string, body: string): Extract<ClientFrame, { t: "mut" }> => ({
  t: "mut",
  txId,
  collection: "messages",
  ops: [{ type: "insert", key, cols: { id: key, body } }],
})

describe("WebSocketTransport (M3 client)", () => {
  it("routes a snapshot to the sub handler", async () => {
    const room = "tr-snap"
    const t = await connect(room)
    const stub = env.SYNC_DO.get(env.SYNC_DO.idFromName(room))
    await runInDurableObject(stub, (_i, s) => {
      s.storage.sql.exec("INSERT INTO messages(id,body) VALUES('a','hi')")
    })
    const { events, handler } = recorder()
    t.subscribe("s1", "messages", handler)
    await t.connect()
    await waitFor(() => events.some((e) => e[0] === "snap-end"))
    expect(events).toContainEqual(["snap", "a", { id: "a", body: "hi" }])
    t.close()
  })

  it("confirms a mutation only after its delta is applied", async () => {
    const t = await connect("tr-mut")
    const { events, handler } = recorder()
    t.subscribe("s1", "messages", handler)
    await t.connect()
    await waitFor(() => events.some((e) => e[0] === "snap-end"))

    const res = await t.sendMut(mut("x1", "a", "hi"))
    expect(res).toBeDefined()
    // sendMut resolved on `committed`; the delta must already be applied (C1).
    expect(events.some((e) => e[0] === "d" && e[1] === "insert")).toBe(true)
    t.close()
  })

  it("surfaces a rejected mutation as MutationRejectedError", async () => {
    const t = await connect("tr-reject")
    await expect(t.sendMut(mut("x1", "a", "FORBIDDEN"))).rejects.toBeInstanceOf(MutationRejectedError)
    t.close()
  })

  it("returns a command result via sendCall", async () => {
    const t = await connect("tr-call")
    // sendCall now takes (name, args), generates the txId internally, and
    // resolves with the command's result directly (no `{ result }` wrapper).
    const res = await t.sendCall("echo", { n: 1 })
    expect(res).toEqual({ echoed: { n: 1 } })
    t.close()
  })

  // Regression (browser-only): browsers default WebSocket.binaryType to "blob",
  // which the codec can't decode — every server frame would be dropped. The
  // transport must force "arraybuffer". (workerd delivers ArrayBuffer already,
  // so only a direct check catches this.)
  it("forces binaryType=arraybuffer on the socket", async () => {
    let onMessage!: (ev: { data?: unknown }) => void
    const fake = {
      binaryType: "blob",
      send: (data: unknown) => void answersHello(data, (_type, ev) => onMessage(ev)),
      close: () => {},
      addEventListener: (type: string, l: typeof onMessage) => void (type === "message" && (onMessage = l)),
      removeEventListener: () => {},
    }
    const t = new WebSocketTransport({ url: "ws://x", open: async () => fake as unknown as WebSocketLike })
    await t.connect()
    expect(fake.binaryType).toBe("arraybuffer")
    t.close()
  })

  it("unsubscribing while the dial is in flight sends no ghost sub", async () => {
    // The server would persist a subscription nothing consumes (ADR-0019).
    let openNow!: (ws: WebSocketLike) => void
    const sent: Array<ClientFrame> = []
    let onMessage!: (ev: { data?: unknown }) => void
    const ws: WebSocketLike = {
      send: (data) => {
        if (!answersHello(data, (_type, ev) => onMessage(ev))) sent.push(codec.decode(data as ArrayBuffer) as ClientFrame)
      },
      close: () => {},
      addEventListener: (type, l) => void (type === "message" && (onMessage = l)),
      removeEventListener: () => {},
    }
    const t = new WebSocketTransport({
      url: "wss://fake",
      reconnectDelay: 1,
      open: () => new Promise<WebSocketLike>((r) => (openNow = r)),
    })
    const { handler } = recorder()
    t.subscribe("s1", "messages", handler) // parks on the pending open
    t.unsubscribe("s1") // no socket yet: nothing to send the unsub on
    openNow(ws)
    await t.connect()
    expect(sent.filter((f) => f.t === "sub")).toEqual([])
    t.close()
  })
})

import { describe, expect, it } from "vitest"
import {
  type SubHandler,
  TransportClosedError,
  WebSocketTransport,
  type WebSocketLike,
} from "../src/client/transport.ts"
import { createFrameCodec } from "../src/wire/frame-codec.ts"
import type { ClientFrame } from "../src/wire/frames.ts"
import { answersHello } from "./hello.ts"

// WHY (docs/contract.md, "Connection"): the connect/close boundary is the client's
// most race-prone seam. `connect()` never resolves without a socket that said
// hello, `close()` is final, and it aborts a handshake that is still in flight
// (issue #38) through the AbortSignal handed to `open`.

const codec = createFrameCodec()

function noopHandler(): SubHandler {
  return { onSnap: () => {}, onSnapEnd: () => {}, onDelta: () => {}, onUptodate: () => {}, onReset: () => {}, onError: () => {} }
}

async function waitFor(pred: () => boolean, timeoutMs = 3000): Promise<void> {
  const start = Date.now()
  while (!pred()) {
    if (Date.now() - start > timeoutMs) throw new Error("waitFor timeout")
    await new Promise((r) => setTimeout(r, 5))
  }
}

interface Fake {
  ws: WebSocketLike
  sent: Array<ClientFrame>
  emit: (type: string, ev: { data?: unknown; code?: number; reason?: string }) => void
}

function makeFake(): Fake {
  const listeners = new Map<string, Array<(ev: { data?: unknown }) => void>>()
  const fake: Fake = {
    sent: [],
    emit: (type, ev) => {
      for (const l of listeners.get(type) ?? []) l(ev)
    },
    ws: {
      send: (data) => {
        if (!answersHello(data, fake.emit)) fake.sent.push(codec.decode(data as ArrayBuffer) as ClientFrame)
      },
      close: () => {},
      addEventListener: (type, l) => {
        const arr = listeners.get(type) ?? []
        arr.push(l)
        listeners.set(type, arr)
      },
      removeEventListener: () => {},
    },
  }
  return fake
}

describe("connect() contract — never resolves disconnected (#37)", () => {
  it("subscribe before the handshake completes still lands the sub frame once connected", async () => {
    const fake = makeFake()
    let release: (() => void) | null = null
    const t = new WebSocketTransport({
      url: "wss://x",
      open: () => new Promise<WebSocketLike>((res) => (release = () => res(fake.ws))),
    })

    t.subscribe("s1", "messages", noopHandler())
    await waitFor(() => release !== null)
    // Handshake still in flight: no frame has escaped.
    expect(fake.sent.length).toBe(0)

    release!() // the socket finally opens
    await t.connect()
    // The frame LANDS on the socket that finally opened — not thrown into the void.
    expect(fake.sent.some((f) => f.t === "sub" && (f as { subId?: string }).subId === "s1")).toBe(true)
    t.close()
  })

  it("close() during the handshake rejects the in-flight connect() typed — never resolves disconnected", async () => {
    const fake = makeFake()
    let aborted = false
    let resolved = false
    const t = new WebSocketTransport({
      url: "wss://x",
      // A never-resolving open that HONOURS the abort signal (the documented
      // contract): close() must be able to tear it down.
      open: (signal) =>
        new Promise<WebSocketLike>((_res, rej) => {
          signal?.addEventListener(
            "abort",
            () => {
              aborted = true
              rej(new TransportClosedError())
            },
            { once: true },
          )
        }),
    })

    const c = t.connect()
    const outcome = c.then(
      () => {
        resolved = true
        return "resolved"
      },
      (e) => e,
    )
    t.close() // tears down the in-flight handshake
    const r = await outcome
    expect(aborted).toBe(true)
    expect(resolved).toBe(false) // it did NOT resolve disconnected…
    expect(r).toBeInstanceOf(TransportClosedError) // …it rejected typed
    void fake
  })

})

describe("close() aborts an in-flight handshake — no leaked CONNECTING socket (#38)", () => {
  it("close() during a never-resolving open() aborts (closes) the still-CONNECTING socket", async () => {
    let socketClosed = false
    let opened = false
    const t = new WebSocketTransport({
      url: "wss://x",
      open: (signal) =>
        new Promise<WebSocketLike>((_res, rej) => {
          opened = true
          const ws: WebSocketLike = {
            send: () => {},
            close: () => {
              socketClosed = true
            },
            addEventListener: () => {},
            removeEventListener: () => {},
          }
          // The default browser open() closes its socket on abort; a custom one
          // that honours the signal does the same. This never resolves — only
          // the abort can free the socket.
          signal?.addEventListener(
            "abort",
            () => {
              ws.close()
              rej(new TransportClosedError())
            },
            { once: true },
          )
        }),
    })

    const c = t.connect()
    const outcome = c.then(() => "ok", (e) => e)
    await waitFor(() => opened)
    t.close()
    expect(socketClosed).toBe(true) // the CONNECTING socket was aborted, not leaked
    expect(await outcome).toBeInstanceOf(TransportClosedError)
    t.close()
  })

  it("a custom open() that IGNORES the signal still has its late socket discarded and closed (backward-compat)", async () => {
    let socketClosed = false
    let release: (() => void) | null = null
    const t = new WebSocketTransport({
      url: "wss://x",
      // Legacy open contract: takes no signal, resolves whenever. close() cannot
      // abort it mid-flight, but the epoch-discard must still close the orphan
      // the moment open() resolves — no socket installed, no leak.
      open: () =>
        new Promise<WebSocketLike>((res) => {
          const ws: WebSocketLike = {
            send: () => {},
            close: () => {
              socketClosed = true
            },
            addEventListener: () => {},
            removeEventListener: () => {},
          }
          release = () => res(ws)
        }),
    })

    const c = t.connect()
    const outcome = c.then(() => "ok", (e) => e)
    await waitFor(() => release !== null)
    t.close() // cannot abort a signal-ignoring open…
    release!() // …but when it resolves, the orphan is closed and connect() rejects
    await waitFor(() => socketClosed)
    expect(await outcome).toBeInstanceOf(TransportClosedError)
    t.close()
  })
})

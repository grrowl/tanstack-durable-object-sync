import { type TransportOptions, WebSocketTransport, type WebSocketLike } from "../src/client/transport.ts"
import { createFrameCodec } from "../src/wire/frame-codec.ts"
import { type ClientFrame, PROTOCOL_VERSION, type ServerFrame } from "../src/wire/frames.ts"

const codec = createFrameCodec()

/** One fake socket and the server at its other end. */
export interface Fake {
  ws: WebSocketLike
  /** Every frame the client sent on this socket, hello included. */
  sent: Array<ClientFrame>
  /** Every text message the client sent: its pings. */
  texts: Array<string>
  closed: boolean
  /** What `send` does before it records, for a socket that refuses frames. */
  onSend?: (f: ClientFrame) => void
  frame: (f: ServerFrame) => void
  /** A text message from the server, such as a "pong". */
  text: (s: string) => void
  hello: (logId?: string, v?: number) => void
  drop: (code: number, reason?: string) => void
}

function fakeSocket(ping: boolean): Fake {
  const listeners = new Map<string, (ev: { data?: unknown }) => void>()
  const fake: Fake = {
    sent: [],
    texts: [],
    closed: false,
    frame: (f) => listeners.get("message")!({ data: codec.encode(f) }),
    text: (data) => listeners.get("message")!({ data }),
    hello: (logId = "log-1", v = PROTOCOL_VERSION) => fake.frame({ t: "hello", v, logId, ping }),
    drop: (code, reason) => listeners.get("close")!({ code, reason } as never),
    ws: {
      send: (data) => {
        if (typeof data === "string") return void fake.texts.push(data)
        const f = codec.decode(data as ArrayBuffer) as ClientFrame
        fake.onSend?.(f)
        fake.sent.push(f)
      },
      close: () => void (fake.closed = true),
      addEventListener: (type, l) => void listeners.set(type, l),
      removeEventListener: () => {},
    },
  }
  return fake
}

/** A transport over fake sockets. `greet` answers each hello by itself. `ping` is
 *  what those hellos say about pings. */
export function fakes(opts: Partial<TransportOptions> & { greet?: boolean; ping?: boolean; prepare?: (f: Fake, n: number) => void } = {}) {
  const { greet = true, ping = false, prepare, ...rest } = opts
  const sockets: Array<Fake> = []
  const closed: Array<[number | undefined, string | undefined]> = []
  const t = new WebSocketTransport({
    url: "wss://fake",
    reconnectDelay: () => 1,
    onClosed: (code, reason) => closed.push([code, reason]),
    open: () => {
      const f = fakeSocket(ping)
      const n = sockets.push(f)
      if (greet) f.onSend = (x) => void (x.t === "hello" && queueMicrotask(() => f.hello()))
      prepare?.(f, n)
      return f.ws
    },
    ...rest,
  })
  return { t, sockets, closed }
}

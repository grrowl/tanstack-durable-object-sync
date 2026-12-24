import { runInDurableObject } from "cloudflare:test"
import { createFrameCodec } from "../src/wire/frame-codec.ts"
import { type ClientFrame, PROTOCOL_VERSION, type ServerFrame, type Token } from "../src/wire/frames.ts"

// Every socket begins with a hello (docs/contract.md, "Connection"). Tests that
// speak raw frames to a real object say it with `sayHello`; tests that put a fake
// socket under the client answer it with `answersHello`.

const codec = createFrameCodec()

const logIds = new WeakMap<WebSocket, string>()

/** A token at `seq` in the log at the other end of `ws`, which has said hello. */
export function tokenAt(ws: WebSocket, seq: string): Token {
  return { logId: logIds.get(ws)!, seq }
}

/** The last position the object at `stub` gave out. A replayed write leaves it alone. */
export function head(stub: DurableObjectStub): Promise<string> {
  return runInDurableObject(stub, (_i, s) =>
    String(s.storage.sql.exec<{ seq: number }>("SELECT seq FROM sqlite_sequence WHERE name='_sync_changes'").toArray()[0]?.seq ?? 0),
  )
}

/** Accept a raw client socket and exchange hellos. Resolves with the log id. */
export function sayHello(ws: WebSocket): Promise<string> {
  return new Promise((resolve, reject) => {
    const onMessage = (e: MessageEvent): void => {
      ws.removeEventListener("message", onMessage)
      const f = codec.decode(e.data as ArrayBuffer) as ServerFrame
      if (f.t === "hello") {
        logIds.set(ws, f.logId)
        resolve(f.logId)
      } else reject(new Error(`expected a hello, got '${f.t}'`))
    }
    ws.addEventListener("message", onMessage)
    ws.accept()
    ws.send(codec.encode({ t: "hello", v: PROTOCOL_VERSION }))
  })
}

type Emit = (type: string, ev: { data?: unknown }) => void

/** For a fake socket's `send`: answer the client's hello as the server would, and
 *  return true, or return false for any other frame. */
export function answersHello(data: unknown, emit: Emit, logId = "log-1"): boolean {
  if ((codec.decode(data as ArrayBuffer) as ClientFrame).t !== "hello") return false
  queueMicrotask(() => emit("message", { data: codec.encode({ t: "hello", v: PROTOCOL_VERSION, logId, ping: false }) }))
  return true
}

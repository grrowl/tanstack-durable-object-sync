import { env, runInDurableObject, SELF } from "cloudflare:test"
import { describe, expect, it } from "vitest"
import { createFrameCodec } from "../src/wire/frame-codec.ts"
import type { ClientFrame, ServerFrame } from "../src/wire/frames.ts"
import { sayHello, tokenAt } from "./hello.ts"

// WHY (docs/contract.md line 5): the server resumes a subscription only from a
// token that proves its rows. A token has one spelling, so what the server
// compares is what the client meant: another one is a malformed frame, refused with
// an error. A well formed token that cannot prove the rows (another log's id, or a
// position past the head) gets `reset` and a snapshot.

const codec = createFrameCodec()
type Frame = ServerFrame & { sub?: string }

async function openWs(room: string): Promise<WebSocket> {
  const res = await SELF.fetch(`https://example.com/sync/${room}`, { headers: { Upgrade: "websocket" } })
  const ws = res.webSocket
  if (!ws) throw new Error("no webSocket")
  await sayHello(ws)
  return ws
}

/** Everything received until `done`, which must arrive within the timeout. */
function collectUntil(ws: WebSocket, done: (f: Frame) => boolean, timeoutMs = 2000): Promise<Array<Frame>> {
  return new Promise((resolve, reject) => {
    const out: Array<Frame> = []
    const timer = setTimeout(() => reject(new Error(`timeout; got [${out.map((f) => f.t).join(",")}]`)), timeoutMs)
    const onMsg = (e: MessageEvent): void => {
      out.push(codec.decode(e.data as ArrayBuffer) as Frame)
      if (done(out[out.length - 1]!)) {
        clearTimeout(timer)
        ws.removeEventListener("message", onMsg)
        resolve(out)
      }
    }
    ws.addEventListener("message", onMsg)
  })
}

const send = (ws: WebSocket, f: Record<string, unknown>): void => ws.send(codec.encode(f as ClientFrame))

/** A socket on a fresh object whose change log holds one row, and the position after it. */
async function seeded(room: string): Promise<{ ws: WebSocket; seq: string }> {
  const ws = await openWs(room)
  send(ws, { t: "mut", txId: `${room}-t1`, collection: "messages", ops: [{ type: "insert", key: "a", cols: { id: "a", body: "1" } }] })
  const frames = await collectUntil(ws, (f) => f.t === "committed")
  return { ws, seq: (frames.at(-1) as Extract<ServerFrame, { t: "committed" }>).seq }
}

const storedSubIds = (room: string): Promise<Array<string>> =>
  runInDurableObject(env.SYNC_DO.get(env.SYNC_DO.idFromName(room)), (_i, s) =>
    Array.from(s.storage.sql.exec<{ sub_id: string }>("SELECT sub_id FROM _sync_subs"), (r) => r.sub_id),
  )

describe("a subscription's token", () => {
  const malformed: Array<[string, string]> = [
    ["an exponent that overflows to Infinity", "1e400"],
    ["not a number", "abc"],
    ["negative", "-1"],
    ["a fraction", "1.5"],
    ["leading space", " 1"],
    ["empty", ""],
    ["a leading zero", "01"],
    ["hex", "0x10"],
    ["twenty digits, longer than any SQLite INTEGER", "1" + "0".repeat(19)],
    ["a very long digit string", "9".repeat(10_000)],
  ]

  for (const [name, position] of malformed) {
    it(`a position that is ${name} is refused, and nothing is stored`, async () => {
      const room = `token-bad-${name.replace(/\W+/g, "-")}`
      const { ws } = await seeded(room)
      send(ws, { t: "sub", subId: "bad", collection: "messages", token: tokenAt(ws, position) })
      // Frames on one socket are handled in order: anything sent for `bad`
      // arrives before `ok`'s snapshot ends.
      send(ws, { t: "sub", subId: "ok", collection: "messages" })
      const frames = await collectUntil(ws, (f) => f.t === "snap-end" && f.sub === "ok")
      expect(frames.map((f) => f.t).filter((t) => t !== "snap")).toEqual(["error", "snap-end"])
      expect(frames.find((f) => f.t === "error")).toEqual({ t: "error", request: "sub", id: "bad", code: "UNSUPPORTED_QUERY" })
      expect(await storedSubIds(room)).toEqual(["ok"])
      ws.close()
    })
  }

  it("a token past the current position gets reset and a snapshot, not uptodate", async () => {
    const { ws, seq } = await seeded("token-past-end")
    send(ws, { t: "sub", subId: "s", collection: "messages", token: tokenAt(ws, String(BigInt(seq) + 1n)) })
    const frames = await collectUntil(ws, (f) => f.t === "snap-end" && f.sub === "s")
    expect(frames.map((f) => f.t)).toEqual(["reset", "snap", "snap-end"])
    ws.close()
  })

  it("the largest well formed position (19 digits) is answered, with reset and a snapshot", async () => {
    const { ws } = await seeded("token-19-digits")
    send(ws, { t: "sub", subId: "s", collection: "messages", token: tokenAt(ws, "9".repeat(19)) })
    const frames = await collectUntil(ws, (f) => f.t === "snap-end" && f.sub === "s")
    expect(frames.map((f) => f.t)).toEqual(["reset", "snap", "snap-end"])
    ws.close()
  })

  it("a token at the current position catches up (control)", async () => {
    const { ws, seq } = await seeded("token-at-end")
    send(ws, { t: "sub", subId: "s", collection: "messages", token: tokenAt(ws, seq) })
    const frames = await collectUntil(ws, (f) => f.t === "uptodate")
    expect(frames.map((f) => f.t)).toEqual(["uptodate"])
    ws.close()
  })

  it("a token of another log gets reset and a snapshot, also at a position this log has", async () => {
    const { ws, seq } = await seeded("token-other-log")
    send(ws, { t: "sub", subId: "s", collection: "messages", token: { logId: crypto.randomUUID(), seq } })
    const frames = await collectUntil(ws, (f) => f.t === "snap-end" && f.sub === "s")
    expect(frames.map((f) => f.t)).toEqual(["reset", "snap", "snap-end"])
    ws.close()
  })

  it("position 0 is a place: an object that had no changes yet is resumed from it", async () => {
    const { ws, seq } = await seeded("token-zero")
    send(ws, { t: "sub", subId: "s", collection: "messages", token: tokenAt(ws, "0") })
    const frames = await collectUntil(ws, (f) => f.t === "uptodate" || f.t === "snap-end")
    expect(frames).toMatchObject([{ t: "d", key: "a", op: "insert" }, { t: "uptodate", sub: "s", seq }])
    ws.close()
  })

  for (const [name, token] of [["a string", "5"], ["without a log id", { seq: "1" }], ["with a number for a position", { logId: "x", seq: 1 }]] as const) {
    it(`a token that is ${name} is refused`, async () => {
      const { ws } = await seeded(`token-odd-${name.replace(/\W+/g, "-")}`)
      send(ws, { t: "sub", subId: "bad", collection: "messages", token })
      const frames = await collectUntil(ws, (f) => f.t !== "d")
      expect(frames.at(-1)).toEqual({ t: "error", request: "sub", id: "bad", code: "UNSUPPORTED_QUERY" })
      ws.close()
    })
  }
})

import { env, runInDurableObject, SELF } from "cloudflare:test"
import { createCollection } from "@tanstack/db"
import { describe, expect, it } from "vitest"
import { doCollectionOptions } from "../src/client/do-collection.ts"
import { WebSocketTransport, type WebSocketLike } from "../src/client/transport.ts"
import type { TestApi } from "./test-worker.ts"

// WHY: a command is not all-or-nothing, so the rows it wrote before it failed
// are in the object for good. A failure that skips the broadcast leaves every
// connected client showing rows the object no longer has (contract 11).

async function client(room: string) {
  const t = new WebSocketTransport<TestApi>({
    url: `https://example.com/sync/${room}`,
    open: async () => {
      const ws = (await SELF.fetch(`https://example.com/sync/${room}`, { headers: { Upgrade: "websocket" } })).webSocket!
      ws.accept()
      return ws as unknown as WebSocketLike
    },
  })
  const messages = createCollection(doCollectionOptions({ transport: t, table: "messages", getKey: (r) => r.id }))
  await messages.preload()
  return { t, messages }
}

describe("a command that writes and then fails", () => {
  const ways = [["throw", "EXECUTE_FAILED"], ["wide", "NON_SERIALIZABLE"], ["huge", "NON_SERIALIZABLE"]] as const
  for (const [how, code] of ways) {
    it(`reaches every client when it ends with ${code} (${how})`, async () => {
      const room = `cmd-fail-${how}`
      await runInDurableObject(env.SYNC_DO.get(env.SYNC_DO.idFromName(room)), (_i, s) => {
        s.storage.sql.exec("INSERT INTO messages(id, body) VALUES ('a', 'x')")
      })
      const caller = await client(room)
      const other = await client(room)
      expect(other.messages.size).toBe(1)

      await expect(caller.t.call.clearThenFail(how)).rejects.toMatchObject({ code })
      // The caller's own deltas precede its receipt, as on success.
      expect(caller.messages.size).toBe(0)
      await expect.poll(() => other.messages.size).toBe(0)

      caller.t.close()
      other.t.close()
    })
  }
})

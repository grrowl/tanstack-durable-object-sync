import type { SubHandler } from "../src/client/transport.ts"

/** A subscription handler that does nothing but what the test asks. */
export function silent(own: Partial<SubHandler> = {}): SubHandler {
  return { onSnapshot: () => {}, onChanges: () => {}, onError: () => {}, ...own }
}

/** A handler that writes down what it was told, one entry per row:
 *  `["snap", key, row]` … `["snap-end"]`, `["d", op, key, row]` … `["uptodate"]`. */
export function recorder(): { events: Array<Array<unknown>>; handler: SubHandler } {
  const events: Array<Array<unknown>> = []
  return {
    events,
    handler: {
      onSnapshot: (rows) => {
        for (const row of rows) events.push(["snap", (row as { id: string }).id, row])
        events.push(["snap-end"])
      },
      onChanges: (changes) => {
        for (const { op, key, cols } of changes) events.push(["d", op, key, cols])
        events.push(["uptodate"])
      },
      onReset: () => events.push(["reset"]),
      onError: (e) => events.push(["error", e.message]),
    },
  }
}

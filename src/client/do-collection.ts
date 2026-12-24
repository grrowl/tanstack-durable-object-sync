// doCollectionOptions — a TanStack DB collection-options creator backed by a
// Durable Object over a WebSocketTransport.
//
// Maps the transport's frame callbacks onto TanStack DB's sync API
// (begin/write/commit/markReady/truncate) and wraps mutations as `mut` frames
// confirmed on the single ordered stream.
//
// Two sync modes:
//   - 'eager' (default): subscribe to the whole collection (optionally filtered
//     by a static `where`) up front. A `where` also preflights writes.
//   - 'on-demand': sync nothing up front; the collection calls loadSubset as
//     live queries mount, and unloadSubset when they unmount (ADR-0023). Each
//     request loads exactly the rows it asks for: identical requests with no
//     limit share one load; a request an existing server subscription already keeps live is a
//     one-shot fetch; any other opens its own subscription. A released
//     subscription takes the rows only it held with it. Ordering/limit are
//     applied client-side by IVM over the loaded rows. A write that lands outside
//     every loaded subset is confirmed with no delta, and core drops its
//     optimistic row when the mutation settles.

import {
  compileSingleRowExpression,
  toBooleanPredicate,
  withCollectionConfigFactory,
  type CollectionConfig,
} from "@tanstack/db"
import { encode as codecEncode } from "../wire/codec.ts"
import { compileRead, UnsupportedPredicateError } from "../server/sql-compiler.ts"
import type { MutOp, RowOp } from "../wire/frames.ts"
import type { RowChange, SubHandler, Transport } from "./transport.ts"

let subSeq = 0

export class WriteOutsideSubError extends Error {
  constructor(message: string) {
    super(message)
    this.name = "WriteOutsideSubError"
  }
}

// --- Row inference from a schema Api (`typeof schema`) ----------------------
// Mirrors the transport's command projection: structural-only, recovering a
// collection's Row from the phantom `__row` the server's `CollectionEntry`
// carries. The client needs NO runtime schema value — just the Api type.
type CollectionsOf<Api> = Api extends { collections: infer C } ? C : never
/** Table names declared on the schema Api. */
export type CollectionName<Api> = keyof CollectionsOf<Api> & string
/** The Row type of collection `K` on the schema Api. */
export type RowOf<Api, K extends PropertyKey> = K extends keyof CollectionsOf<Api>
  ? CollectionsOf<Api>[K] extends { __row?: infer R }
    ? R
    : never
  : never

interface PendingMutationLike {
  type: RowOp
  key: string
  modified: unknown
  changes: unknown
}

/** `true` = applied synchronously; a Promise settles when the rows are visible
 *  (@tanstack/db's SyncAppliedReceipt — loadSubset must await it). */
type CommitReceipt = true | Promise<void>

interface SyncParams {
  /** `snapshot`: the transaction's writes replace every synced row at its commit,
   *  and core loads every live demand again. */
  begin: (options?: { snapshot?: boolean }) => void
  write: (message: { type: RowOp; value?: unknown; key?: string }) => void
  commit: (signal?: AbortSignal) => CommitReceipt
  markReady: () => void
  /** Ends the sync run with an error. Before the first ready `preload()` rejects
   *  with it; after, the rows stay and `health.hasErrors` is true. The app
   *  starts a new run with `reload()`. */
  fail: (error: unknown) => void
}

/** Subset of @tanstack/db's LoadSubsetOptions we consume. */
interface LoadSubsetOptions {
  where?: unknown
  orderBy?: unknown
  limit?: number
  offset?: number
  cursor?: { whereFrom: unknown; whereCurrent: unknown }
  signal?: AbortSignal
  /** The subscription of the query that asks. */
  subscription?: object
}

/** True when the server can read `o` exactly as asked: its own compiler accepts it.
 *  The names only fill in for the server's own. What only the server knows (the
 *  table's columns, its LIKE setting) it still refuses. */
function serverCanRead(o: LoadSubsetOptions): boolean {
  try {
    compileRead("t", { ...o, pk: "id" })
    return true
  } catch (e) {
    if (e instanceof UnsupportedPredicateError) return false
    throw e
  }
}

/** The top-level conjuncts of a `where`, flattened through nested `and`s. */
function conjuncts(e: unknown): Array<unknown> {
  const f = e as { type?: unknown; name?: unknown; args?: unknown } | null
  return f?.type === "func" && f.name === "and" && Array.isArray(f.args) ? f.args.flatMap(conjuncts) : [e]
}

/** A `where` the server can read that every row of `where` matches
 *  (ADR-0023 amendment 2026-11-17): each top-level conjunct is kept if the server
 *  can read it beside the ones kept before it, and dropped whole if not, so
 *  nothing is widened inside an `or` or a `not`. `where` itself when nothing is
 *  dropped, `undefined` when nothing is left. The rebuilt `and` keeps the original
 *  node's keys in order, so a request key matches core's own request for the same
 *  conjuncts. */
function readableWhere(where: unknown): unknown {
  if (serverCanRead({ where })) return where
  const all = (args: Array<unknown>): unknown => (args.length <= 1 ? args[0] : { ...(where as object), args })
  let kept: Array<unknown> = []
  for (const c of conjuncts(where)) {
    if (serverCanRead({ where: all([...kept, c]) })) kept = [...kept, c]
  }
  return all(kept)
}

function compilePredicate(where: unknown): (row: Record<string, unknown>) => boolean {
  if (where === undefined || where === null) return () => true
  const evaluate = compileSingleRowExpression(where as never) as (
    row: Record<string, unknown>,
  ) => boolean | null
  return (row) => toBooleanPredicate(evaluate(row))
}

/** Api-typed options: Row is inferred from the schema `Api` + `table`, so the
 *  client needs no runtime schema value. `getKey` and the row type follow. */
export interface DoApiCollectionOptions<Api, K extends CollectionName<Api>> {
  /** One transport per DO, parameterized by the same schema `Api`. In the
   *  browser a `WebSocketTransport<Api>`; during SSR an
   *  `SsrSnapshotTransport<Api>` — created PER REQUEST (ADR-0011 D2). Both
   *  satisfy the structural `Transport<Api>`. */
  transport: Transport<Api>
  /** Collection (table) name on the DO — a key of the schema's collections. */
  table: K
  /** Stable client-supplied key extractor (must match the server pk). */
  getKey: (row: RowOf<Api, K>) => string
  /** Collection id; defaults to the table name. */
  id?: string
  syncMode?: "eager" | "on-demand"
  where?: unknown
}

// The schema `Api` is the single source of truth: `Api` is inferred from the
// (branded) transport and the table key from the `table` literal, so the row
// type follows and a table that isn't a collection of `Api` is a type error.
//
//   const messages = createCollection(
//     doCollectionOptions({ transport, table: "messages", getKey: (m) => m.id }),
//   )
//
// Explicit type args are optional (`doCollectionOptions<Api, "messages">(...)`).
//
// The returned config carries @tanstack/db's collection-config factory
// (`withCollectionConfigFactory`), so `collectionOptions("id", () =>
// doCollectionOptions({...}))` descriptors materialize with FRESH adapter
// state per DbClient. The transport is the caller's: per-request SSR clients
// must construct a per-request transport inside their own descriptor factory.
export function doCollectionOptions<Api, K extends CollectionName<Api>>(
  opts: DoApiCollectionOptions<Api, K>,
): CollectionConfig<RowOf<Api, K> & object, string>
export function doCollectionOptions(opts: {
  transport: Transport<any>
  table: string
  getKey: (row: any) => string
  id?: string
  syncMode?: "eager" | "on-demand"
  where?: unknown
}): CollectionConfig<any, string> {
  const { transport, table, getKey, where } = opts
  const syncMode = opts.syncMode ?? "eager"
  const matches = compilePredicate(where)

  // The rows held are a whole snapshot of this eager collection: its own, or one a
  // server render took. With such rows it is ready when it starts, so if the
  // browser's own first load fails, they stay on the page with an error in
  // `health`. This is all that crosses from a render besides rows: no position.
  let complete = false

  const sync = (params: SyncParams): SyncConfigResult => {
    const { begin, write, commit, markReady } = params
    /** One sync transaction, whole or not at all. */
    const transact = (writes: () => void, options?: { snapshot: true }): CommitReceipt => {
      begin(options)
      try {
        writes()
      } catch (e) {
        void commit(AbortSignal.abort())
        throw e
      }
      return commit()
    }
    // Rows are whole, so an `update` is an upsert (`rowUpdateMode: "full"`). An
    // `insert` would throw for a key core holds, also one it has queued behind a
    // local write that is still in flight.
    const upsert = (row: unknown): void => write({ type: "update", value: row })

    if (syncMode === "on-demand") {
      // --- Watches, acquisitions and holds (ADR-0023) --------------------------
      // A WATCH is one live server sub: it keeps a predicate (`where`) live, i.e.
      // every delta for a row it matches arrives on it. An ACQUISITION is one
      // `loadSubset` request: identical requests with no limit share one; a request
      // that an accepted watch already covers is answered by a one-shot fetch and
      // PINS that watch; any other opens its own
      // watch, whose snapshot is shaped by the request. HOLDS record which
      // watches keep each row live. Every sub on the socket gets a frame for
      // every changed key (ADR-0002 C4): the row if it matches, else a synthetic
      // delete — also when ANOTHER watch still matches it. So a `delete` from one
      // watch drops only that watch's hold, and the row goes when no watch holds
      // it; a real delete reaches every holder, so the last one removes it. A
      // released watch takes the rows only it held with it (the release/load gap:
      // nothing would keep them live, so a later delete would never reach us).
      // Per loaded row: one `holders` entry, a small Set (usually one watch), and
      // one entry in each holding watch's `rows`. Every frame is O(1) bookkeeping.
      interface Watch {
        subId: string
        /** Encoded top-level conjuncts of its `where`, none for no filter: the watch
         *  covers any request whose conjuncts include all of them. */
        conjunctKeys: Array<string>
        pins: number
        /** Its first snapshot arrived: the DO accepted it. */
        bootstrapped: boolean
        /** Opened with no limit: once bootstrapped it holds every row of its `where`. */
        whole: boolean
        /** Settles at its first snapshot, or when it is retired; rejects with the
         *  error that ended it before that. */
        accepted: Promise<void>
        accept: () => void
        /** Aborted when it is retired: its pages end with it. */
        retired: AbortController
        rows: Set<string>
      }
      interface Acquisition {
        key: string
        refs: number
        ready: Promise<void>
        watch: Watch | null
        /** Aborted when its last owner gave it up. */
        released: AbortController
        /** Whether its page waits for the connection as long as it takes, for a query that
         *  shows rows. Null once it has loaded. */
        patient: boolean | null
        /** Resolve the load without rows: a truncate or a release overtook it. */
        settle: () => void
        /** Reject the load and evict it, so fresh demand tries again. */
        fail: (e: unknown) => void
      }
      let alive = true // false after cleanup: late async work installs nothing
      const watches = new Set<Watch>()
      const acquisitions = new Map<string, Acquisition>() // by request key
      // Loads not yet released, oldest first, by the options object core loaded
      // and releases with. One object can load again before it released a load
      // that failed or was truncated.
      const outstanding = new WeakMap<object, Array<Acquisition>>()
      const holders = new Map<string, Set<Watch>>()
      // The queries that show a result, and how many loads the others wait for. A first
      // result can take more than one: core asks for the next in the turn in which one
      // is in. So a query shows rows when such a turn ends with nothing asked for.
      const showing = new WeakSet<object>()
      const loading = new WeakMap<object, number>()
      const settled = (query: object, ok: boolean): void => {
        loading.set(query, loading.get(query)! - 1)
        if (!ok) return
        // The turn ends when its microtasks do, and core needs far fewer than these. A
        // timer can be late: a change that is handled before it would ask for loads, and
        // they would pass for more of the first result.
        let microtasks = 100
        const turn = (): void => {
          if (--microtasks > 0) queueMicrotask(turn)
          else if (loading.get(query) === 0) showing.add(query)
        }
        turn()
      }
      const requestKey = (o: LoadSubsetOptions): string => codecEncode([o.where ?? null, o.orderBy ?? null])

      const hold = (key: string, w: Watch): void => {
        let hs = holders.get(key)
        if (!hs) holders.set(key, (hs = new Set()))
        hs.add(w)
        w.rows.add(key)
      }
      /** Drop `w`'s hold on `key`; true when no watch holds it any more. */
      const unhold = (key: string, w: Watch): boolean => {
        w.rows.delete(key)
        const hs = holders.get(key)
        if (!hs) return true
        hs.delete(w)
        if (hs.size > 0) return false
        holders.delete(key)
        return true
      }
      /** Run `onApplied` once `receipt` says the rows are visible. */
      const afterApplied = (receipt: CommitReceipt, onApplied: () => void, onFail: (e: unknown) => void): void => {
        if (receipt instanceof Promise) void receipt.then(onApplied, onFail)
        else onApplied()
      }
      /** Write whole rows that `w` keeps live. */
      const holdRows = (rows: Array<unknown>, w: Watch): CommitReceipt =>
        transact(() => {
          for (const row of rows) {
            upsert(row)
            hold(getKey(row), w)
          }
        })
      /** Drop every row, also the ones core has queued: an empty snapshot. */
      const dropRows = (): CommitReceipt => transact(() => {}, { snapshot: true })
      /** Drop every hold `w` has, and the rows no other watch holds. */
      const dropHolds = (w: Watch): void => {
        const gone = [...w.rows].filter((key) => unhold(key, w))
        if (gone.length > 0) transact(() => gone.forEach((key) => write({ type: "delete", key })))
      }
      // The changes of one broadcast, from every watch that heard it. One commit, so
      // a row that moves from one watch to another is never seen gone.
      let staged: Array<[Watch, Array<RowChange>]> = []
      const applyStaged = (): void => {
        if (staged.length === 0) return
        const all = staged
        staged = []
        transact(() => {
          for (const [w, changes] of all) {
            if (!watches.has(w)) continue // released since
            for (const { op, key, cols } of changes) {
              if (op !== "delete") {
                upsert(cols)
                hold(key as string, w)
              } else if (unhold(key as string, w)) write({ type: "delete", key: key as string })
            }
          }
        })
      }
      const retireWatches = (): void => {
        for (const w of watches) {
          w.accept()
          w.retired.abort()
          transport.unsubscribe(w.subId)
        }
        watches.clear()
        holders.clear()
      }
      /** End everything this run owns. Never closes the transport: it is the
       *  caller's and may serve other collections. */
      const endRun = (settle: (a: Acquisition) => void): void => {
        alive = false
        retireWatches()
        const pending = [...acquisitions.values()]
        acquisitions.clear()
        pending.forEach(settle)
      }
      /** A live feed ended with an error, so nothing keeps this collection's
       *  rows right any more: the run ends, and its pending loads with it. */
      const failRun = (e: unknown): void => {
        if (!alive) return
        endRun((a) => a.fail(e))
        params.fail(e)
      }
      /** What a watch held cannot be proven any more, and neither can the pages
       *  attributed to it, which its own bounded snapshot would never restore. Only
       *  core knows every demand, so drop every row and let core load them all
       *  again. The watches are retired first, so their trailing frames find no
       *  handler, and the loads in flight no longer share or install anything. */
      const reloadAll = (): void => {
        retireWatches()
        const orphans = [...acquisitions.values()]
        acquisitions.clear()
        for (const a of orphans) a.released.abort()
        // A retired watch's snapshot will never arrive: settle every load still
        // waiting on one, or it would stay pending forever. Resolve, not reject —
        // core would report a rejected load as the query's error, and its
        // replay reloads them all — but only once the rows are gone (core's
        // replay barrier exists from then on).
        afterApplied(
          dropRows(),
          () => orphans.forEach((a) => a.settle()),
          (e) => orphans.forEach((a) => a.fail(e)),
        )
      }
      const unpin = (w: Watch): void => {
        if (--w.pins > 0 || !watches.delete(w)) return
        w.retired.abort()
        transport.unsubscribe(w.subId)
        dropHolds(w)
      }
      const conjunctKeys = (where: unknown): Array<string> => (where == null ? [] : conjuncts(where).map((c) => codecEncode(c)))
      /** A watch that keeps every row of `where` live: every conjunct of its
       *  predicate is a conjunct of `where` (so `where` implies it). Upstream's boundary-tie requests are
       *  `and(subscriptionWhere, tie)`; a subscription `where` may itself be an
       *  `and`. The DO may not have accepted it yet: the caller waits for it. */
      const findCover = (where: unknown): Watch | null => {
        const keys = new Set(conjunctKeys(where))
        for (const w of watches) if (w.conjunctKeys.every((k) => keys.has(k))) return w
        return null
      }
      /** One page of rows that `w` keeps live, once the DO has accepted `w`. It ends
       *  with nothing installed when `reader` or `w` is gone: nobody waits for the rows,
       *  and nothing would keep them live, or remove them. The rows win over the held ones: what
       *  was queued for this socket came before the page, and what changes later
       *  comes after it. */
      const loadPage = async (w: Watch, o: LoadSubsetOptions, reader?: AbortSignal): Promise<void> => {
        const askedAt = Date.now()
        // Two listeners and not `AbortSignal.any`, which Safari has only since 17.4.
        const owners = [w.retired.signal, reader]
        const over = new AbortController()
        const end = (): void => over.abort()
        for (const owner of owners) owner?.aborted ? end() : owner?.addEventListener("abort", end)
        try {
          await w.accepted
          if (over.signal.aborted) return
          const page = await transport.fetch(
            { t: "fetch", fetchId: `${table}#fetch#${++subSeq}`, collection: table, where: o.where, cursor: o.cursor, orderBy: o.orderBy, limit: o.limit },
            { askedAt, patient: o.subscription && showing.has(o.subscription), signal: over.signal },
          )
          if (over.signal.aborted) return
          await holdRows(page, w)
        } finally {
          for (const owner of owners) owner?.removeEventListener("abort", end) // `w` outlives its pages
        }
      }

      // Every row of this run is held by one of its watches, so nothing else may be
      // here: not the rows of a server render, and not the rows core keeps across a
      // `reload()`. Nothing would remove one the server has deleted. Core also keeps a
      // later render's rows out from here on. The queries that are mounted load
      // their own.
      dropRows()
      // Ready never waits for data or a socket: each query awaits its own load.
      // After `sync` has returned, so core has this run's handlers. A ready
      // callback of the app that throws surfaces from here: it is the app's error.
      void Promise.resolve().then(() => {
        if (alive) markReady()
      })

      const openWatch = (o: LoadSubsetOptions, onReady: () => void, onFail: (e: unknown) => void): Watch => {
        let accept!: () => void
        let failAccept!: (e: unknown) => void
        const accepted = new Promise<void>((res, rej) => {
          accept = res
          failAccept = rej
        })
        accepted.catch(() => {}) // observed by covered requests, if any
        const w: Watch = {
          subId: `${table}#${++subSeq}`, // fresh per watch: a released sub's late frames find no handler
          conjunctKeys: conjunctKeys(o.where),
          pins: 1,
          bootstrapped: false,
          whole: o.limit == null,
          accepted,
          accept,
          retired: new AbortController(),
          rows: new Set(),
        }
        watches.add(w)
        const handler: SubHandler = {
          onSnapshot: (rows) => {
            // A render's read cannot be called back, so it can answer after a release.
            if (!watches.has(w)) return
            w.bootstrapped = true
            const receipt = holdRows(rows, w)
            w.accept()
            afterApplied(receipt, onReady, onFail)
          },
          onChanges: (changes) => void staged.push([w, changes]),
          onCommit: applyStaged,
          onReset: reloadAll,
          onError: (e) => {
            if (w.bootstrapped) return failRun(e)
            // Its first load failed. Nothing else depended on it but the requests
            // waiting to be covered by it, which fail with it.
            watches.delete(w)
            failAccept(e)
            onFail(e)
          },
        }
        transport.subscribe(w.subId, table, handler, o.where, o.orderBy, o.limit)
        return w
      }

      // Cursor load-more (scroll-back). The watch on `where` already streams changes
      // for the whole subset, so this is a one-shot page of the older rows the window
      // now needs — NOT a new live registration.
      //
      // The fetch frame is a serialized `LoadSubsetOptions` (ADR-0005): TanStack's own
      // `where` and `cursor` (whereFrom/whereCurrent) verbatim. The server composes
      // `base AND whereCurrent` (ties, unbounded) and `base AND whereFrom` (next page,
      // bounded by `limit`) and reads both at one moment (ADR-0003).
      //
      // When the server cannot read the request as asked (see `sendable`), or not
      // with the cursor's own conditions added, the page is
      // the whole readable `where` subset, with no cursor, order or limit. When the
      // covering watch was opened with no limit, it already holds every row of its
      // `where`, and so of this request's: nothing to fetch.
      const loadMore = async (o: LoadSubsetOptions): Promise<void> => {
        const where = readableWhere(o.where)
        const cover = findCover(where)
        if (!cover) throw new Error(`on-demand '${table}': a cursor request with no subscription on its where`)
        if (cover.whole) return cover.accepted
        const { whereFrom, whereCurrent } = o.cursor!
        const asked = { where, cursor: { whereFrom, whereCurrent }, orderBy: o.orderBy, limit: o.limit }
        const page = where === o.where && serverCanRead(asked) ? asked : { where }
        await loadPage(cover, { ...page, subscription: o.subscription }, o.signal)
      }

      /** The request as it is sent (ADR-0023 amendment 2026-11-17): one the
       *  server can read that holds every row core asked for. The client
       *  filters, sorts and cuts the rows it holds, so a wider request gives the
       *  same query. When the server cannot read the request as asked, it is for the
       *  whole readable `where` subset (`readableWhere`): no `orderBy`, `limit` or
       *  `offset` (a limit over a wider `where` could miss rows of the narrower one). Decided here, once, so
       *  the request key, the watch, the covered fetch and the SSR read all see
       *  the same request. */
      const sendable = (o: LoadSubsetOptions): LoadSubsetOptions => {
        if (serverCanRead(o)) return o
        return { where: readableWhere(o.where), signal: o.signal, subscription: o.subscription }
      }

      /** Give up an acquisition: its place in the map and its pin. */
      const release = (acq: Acquisition): void => {
        if (acq.released.signal.aborted) return
        acq.released.abort()
        if (acquisitions.get(acq.key) === acq) acquisitions.delete(acq.key)
        if (acq.watch) unpin(acq.watch)
      }

      const loadSubset = (core: LoadSubsetOptions): Promise<void> => {
        const load = acquire(core)
        const query = core.subscription
        if (query && !showing.has(query)) {
          loading.set(query, (loading.get(query) ?? 0) + 1)
          load.then(() => settled(query, true), () => settled(query, false))
        }
        return load
      }

      const acquire = (core: LoadSubsetOptions): Promise<void> => {
        if (!alive) return Promise.reject(new Error(`on-demand '${table}': this sync run has ended`))
        if (core.cursor) return loadMore(core)
        // `outstanding` is by the object core passed, which it releases with;
        // everything else uses the sent request.
        const o = sendable(core)
        // Neither a watch's snapshot nor a fetch can skip rows without a cursor:
        // fail loud rather than answer with the wrong page. (Upstream pairs a
        // non-zero offset with a cursor.)
        if (o.offset) {
          return Promise.reject(new Error(`on-demand '${table}': a subset request with offset ${o.offset} and no cursor is unsupported`))
        }
        // A load with no limit stays true: the watch it is on brings every change of
        // its rows. A window does not: when a row leaves it, the row that takes its
        // place has not changed, so core asks again, and the answer must be read now.
        let key = o.limit == null ? requestKey(o) : ""
        const owned = outstanding.get(core) ?? []
        outstanding.set(core, owned)
        const existing = acquisitions.get(key)
        // A first load must not wait as long as a list that shows rows can.
        const patient = o.subscription !== undefined && showing.has(o.subscription)
        if (existing && (existing.patient === null || existing.patient === patient)) {
          existing.refs++
          owned.push(existing)
          return existing.ready
        }
        if (!key || existing) key = `own#${++subSeq}`
        let resolve!: () => void
        let reject!: (e: unknown) => void
        const ready = new Promise<void>((res, rej) => {
          resolve = res
          reject = rej
        })
        const fail = (e: unknown): void => {
          release(acq)
          reject(e)
        }
        const acq: Acquisition = { key, refs: 1, ready, watch: null, released: new AbortController(), patient, settle: resolve, fail }
        ready.then(() => (acq.patient = null), () => {})
        acquisitions.set(key, acq)
        owned.push(acq)
        // An error or a rejected receipt rejects THIS load (core surfaces it per
        // subscription as loadSubset:error), not the whole collection.
        //
        // A pending watch covers too: a compatible request mounted in the same
        // tick waits for it rather than opening a second subscription.
        const cover = findCover(o.where)
        if (cover) {
          cover.pins++
          acq.watch = cover
          // An acquisition can be shared, so one owner's abort does not cancel it: core
          // releases an aborted owner, and the last release aborts `released`.
          loadPage(cover, o, acq.released.signal).then(resolve, fail)
        } else {
          // Forward orderBy/limit so the snapshot is this request's bounded
          // window (recent N), not the whole where-subset. The watch's
          // predicate is still `where`, so entering rows are delivered.
          acq.watch = openWatch(o, resolve, fail)
        }
        return ready
      }

      const unloadSubset = (o: LoadSubsetOptions): void => {
        // Symmetric with loadSubset: a cursor load was a one-shot fetch that
        // never took a refcount, so its unload must not release one either.
        if (o.cursor) return
        // Idempotent (UnloadSubsetFn): core releases each acquisition once,
        // with the options object it loaded. A repeat
        // release, or an object that was never loaded, is a no-op — releasing by
        // an equal object's request key could release another owner's load.
        const acq = outstanding.get(o)?.shift()
        if (!acq || acq.released.signal.aborted || --acq.refs > 0) return
        acq.settle() // released before its rows arrived: nothing will settle it now
        release(acq)
      }

      return {
        loadSubset,
        unloadSubset,
        cleanup: () => {
          endRun((a) => a.settle())
        },
      }
    }

    // Eager: one subscription, whose snapshot replaces every row in one commit. So a
    // row the server deleted meanwhile goes, wherever it came from: a server render,
    // the run a `reload()` replaces, or a commit core still had queued. Until then
    // the old rows stay: no flash of empty.
    //
    // The sub id is fresh per sync run, so a replaced run's late frames find no
    // handler (ADR-0023 D8).
    const subId = `${table}#${++subSeq}`
    let running = true
    if (complete) markReady()
    transport.subscribe(
      subId,
      table,
      {
        onSnapshot: (rows) => {
          if (!running) return // a render's read cannot be called back
          transact(() => rows.forEach((row) => write({ type: "insert", value: row })), { snapshot: true })
          complete = true
          markReady()
        },
        onChanges: (changes) => {
          transact(() => {
            for (const { op, key, cols } of changes) op === "delete" ? write({ type: "delete", key: key as string }) : upsert(cols)
          })
        },
        onError: params.fail,
      },
      where,
    )
    return () => {
      running = false
      complete = false // core drops the rows, or a `reload()` wants new ones
      transport.unsubscribe(subId)
    }
  }

  const mutationFn = async (params: {
    transaction: { id: string; mutations: ReadonlyArray<PendingMutationLike> }
  }): Promise<void> => {
    const ops: Array<MutOp> = params.transaction.mutations.map((m) => {
      // Eager filtered preflight: a write outside the static `where` would never
      // be confirmed by a delta — reject before any I/O.
      if (where != null && m.type !== "delete" && !matches(m.modified as Record<string, unknown>)) {
        throw new WriteOutsideSubError(
          `write to '${table}' (key '${m.key}') falls outside the collection's where filter`,
        )
      }
      return {
        type: m.type,
        key: m.key,
        cols:
          m.type === "delete"
            ? undefined
            : m.type === "insert"
              ? (m.modified as Record<string, unknown>)
              : (m.changes as Record<string, unknown>),
      }
    })
    await transport.sendMut({ t: "mut", txId: params.transaction.id, collection: table, ops })
  }

  const options = {
    id: opts.id ?? table,
    getKey,
    syncMode,
    sync: {
      sync,
      rowUpdateMode: "full",
      // Core asks on `dehydrate()` and tells on `hydrate()`, for this collection alone.
      exportSyncMeta: () => (complete ? { complete } : undefined),
      importSyncMeta: () => void (complete = true),
    },
    onInsert: mutationFn,
    onUpdate: mutationFn,
    onDelete: mutationFn,
  }
  // Descriptor opt-in: a `collectionOptions("id", …)`
  // descriptor over this config materializes per DbClient through this
  // factory, giving each client FRESH adapter state.
  // The transport is deliberately not recreated — it is the caller's; SSR
  // callers construct a per-request transport in their own factory closure.
  return withCollectionConfigFactory(
    options as never,
    () => doCollectionOptions(opts as Parameters<typeof doCollectionOptions>[0]) as never,
  ) as unknown as CollectionConfig<any, string>
}

/** What our sync() returns: a cleanup fn (eager) or the on-demand handlers. */
type SyncConfigResult =
  | (() => void)
  | {
      loadSubset: (o: LoadSubsetOptions) => true | Promise<void>
      unloadSubset: (o: LoadSubsetOptions) => void
      cleanup: () => void
    }

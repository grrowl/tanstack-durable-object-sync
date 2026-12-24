// Wire protocol frames (docs/contract.md). Shared by the Durable Object server
// and the browser client.
//
// One ordered stream per DO. Each subscription resumes from its own place in the
// log, its token. Confirmation rides on the same stream as data:
// `committed`/`rejected` correlate to a client `txId`.
//
// Predicate/order fields are typed `unknown` here and tightened to the
// @tanstack/db expression IR in M5.

export type Cursor = string

/** A position in its plain decimal form, the only form the server accepts in a
 *  token: no sign, no leading zero, at most 19 digits, the length of SQLite's
 *  largest INTEGER (2^63 - 1) (ADR-0012 amendment 2026-11-17). */
export const POSITION = /^(0|[1-9][0-9]{0,18})$/

/** A subscription's place in a log: it holds every row of the object that
 *  matches it, as of `seq`. Position 0 is a place too; no token means none. */
export interface Token {
  logId: string
  seq: Cursor
}
export type TxId = string

/** The version both ends name in their hello. Raise it when a peer of the
 *  previous version would misread a frame. */
export const PROTOCOL_VERSION = 1
/** Close code for a socket that did not begin with a hello of this version. In
 *  the application range, so a client does not retry it. */
export const CLOSE_PROTOCOL = 4400

/** Why the server could not serve a read. The detail stays in the server's log. */
export type ReadErrorCode = "UNKNOWN_COLLECTION" | "UNSUPPORTED_QUERY" | "LIMIT" | "INTERNAL"
export type RowOp = "insert" | "update" | "delete"

/** Placeholder for the @tanstack/db BasicExpression IR (tightened in M5). */
export type WireExpression = unknown
export type WireOrderBy = unknown

/** One row operation inside a `mut` frame. `cols` is a getChanges() diff; for
 *  an insert it is the full row (ADR-0001 D19). */
export interface MutOp {
  type: RowOp
  key: unknown
  cols?: Record<string, unknown>
}

export type ClientFrame =
  // The first frame on every socket. The client sends nothing else until the
  // server's hello arrives.
  | { t: "hello"; v: number }
  | {
      t: "sub"
      subId: string
      collection: string
      where?: WireExpression
      orderBy?: WireOrderBy
      limit?: number
      offset?: number
      /** Resume from here. Without it, or when it cannot prove the rows, the answer is a snapshot. */
      token?: Token
    }
  | { t: "unsub"; subId: string }
  | { t: "mut"; txId: TxId; collection: string; ops: Array<MutOp> }
  | { t: "call"; txId: TxId; name: string; args: unknown }
  // One-shot paginated page fetch — a subset snapshot with NO live
  // subscription. Used for cursor load-more (scroll-back); deltas for the
  // window already flow via the live `sub` on the query's `where`.
  //
  // The frame is a serialized subset of @tanstack/db's `LoadSubsetOptions`
  // (ADR-0005): `where` is the base filter and `cursor` is its `CursorExpressions`,
  // carried RAW (whereFrom/whereCurrent exclude the base `where`, exactly as
  // TanStack defines them). The server composes `base AND whereCurrent` (ties, unbounded)
  // and `base AND whereFrom` (next page, bounded by `limit`). The cursor
  // double-read is ONE frame so the server reads both halves at a single `seq`
  // (atomic) and the client applies the page in stream order before any later
  // delta — see ADR-0003. Ties must be unbounded while next is limited, an
  // asymmetry a single (where, limit) can't express, hence two predicates.
  | {
      t: "fetch"
      fetchId: string
      collection: string
      where?: WireExpression
      cursor?: { whereFrom: WireExpression; whereCurrent: WireExpression }
      orderBy?: WireOrderBy
      limit?: number
    }

export type ServerFrame =
  // Answers the client's hello. `logId` names the object's log: made once with
  // its storage, so another id means another history. `ping` is true when the runtime
  // answers a text "ping" with "pong" for the object, so a client may send one.
  | { t: "hello"; v: number; logId: string; ping: boolean }
  // Every row a subscription matches, then a boundary: the client replaces what
  // the subscription held, and its token becomes `seq`.
  | { t: "snap"; sub: string; row: unknown }
  | { t: "snap-end"; sub: string; seq: Cursor }
  // The latest state of a changed row, whole; `cols` is absent for a delete.
  | { t: "d"; sub: string; key: unknown; op: RowOp; cols?: Record<string, unknown> }
  // Batch boundary: the client applies the deltas before it. With `sub`, that one
  // subscription's catch-up is complete. Without, a broadcast is, for every
  // subscription that is already live on this socket.
  | { t: "uptodate"; seq: Cursor; sub?: string }
  // Mutation receipt (the no-subscription-match path lives here; ADR-0002 C1/C2).
  | { t: "committed"; txId: TxId; result?: unknown }
  | { t: "rejected"; txId: TxId; error: { code?: string; message: string } }
  // The one answer to a `sub` or `fetch` the server could not serve. `id` is the
  // subId or the fetchId. A refused sub is not registered.
  | { t: "error"; request: "sub" | "fetch"; id: string; code: ReadErrorCode }
  // The token cannot prove this subscription's rows; a snapshot follows.
  | { t: "reset"; sub: string }
  // Response to a `fetch`: the page's rows, in one frame (no live sub).
  | { t: "page"; fetchId: string; rows: Array<unknown> }

export type Frame = ClientFrame | ServerFrame
export type FrameTag = Frame["t"]

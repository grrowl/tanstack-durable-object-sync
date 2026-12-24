# tanstack-durable-object-sync

> Real-time sync for your
> [Cloudflare Durable Object](https://developers.cloudflare.com/durable-objects/)
> using [TanStack DB](https://tanstack.com/db). Optimistic writes, live queries,
> and efficient reconnect catch-up. Your DO is the global source of truth, with
> zero extra infrastructure dependencies.

Your data already lives in a Durable Object, which is a strongly-consistent
little SQLite database running close to your users. This library adds
instantaneous sync to browsers in real time: subscribe to live queries, mutate
it optimistically, and real-time changes sync via DO to clients. Simple, secure,
and with low overhead.

It's built on [TanStack DB](https://tanstack.com/db) — the reactive-store
sibling of TanStack Query. If you've used `useQuery`, this will feel familiar:
`useLiveQuery` for reads, `collection.insert()` / `.update()` / `.delete()` for
writes. TanStack DB gives the client its reactive layer; this library handles
the sync to your DO. It's as at home streaming an LLM's output token-by-token as
it is doing ordinary CRUD.

It's a deliberately plain topology, each part doing what it does best. One
authoritative writer keeps one ordered change log, and one stream carries live
changes, reconnect catch-up, and write confirmation
alike — no second ack channel, no CRDT to merge, no Postgres to mirror. The
Durable Object holds authoritative state and assigns order; TanStack DB gives
the client its reactive layer (live queries, IVM, optimistic rollback); this
library carries the diffs between. You stop trading one good thing for another
— optimistic CRUD *and* a single source of truth, a simple transport *and* a
fully reactive client, at once.

---

## Why this exists

If you reach for sync on Cloudflare today, the good options each ask you to
give something up. CRDT engines — Cloudflare's own
[PartyKit](https://github.com/cloudflare/partykit) — are superb for
collaborative editing, but they're [Yjs](https://github.com/yjs/yjs)-shaped
(merge semantics, document baggage) with a thin authorization story.
[Zero](https://zero.rocicorp.dev/) is excellent for authz-filtered CRUD but
wants a Postgres to mirror into and doesn't run on a DO.
[LiveStore](https://dev.docs.livestore.dev/) *does* sync against DO SQLite, but
it's event-log-based: events are what's stored at rest, so a token-by-token LLM
stream [grows the log without bound](https://github.com/livestorejs/livestore/issues/136),
and there's no plain SQL or ORM underneath. So this library takes the third
path — the DO is the source of truth, its own SQLite is what's stored, and the
entire client-side reactive layer (live queries, incremental view maintenance,
optimistic rollback) comes from TanStack DB for free.

| | This library |
|---|---|
| **Source of truth** | The Durable Object's own SQLite. No Postgres, no external sync service. |
| **Transport** | One WebSocket per DO. Hibernation-native. |
| **Writes** | Bidirectional. Optimistic on the client; authoritative in the DO. |
| **Confirmation** | A receipt in the one stream the client already reads, after the changes the write made. |
| **Reads** | Live queries via TanStack DB's client-side IVM. The DO never joins or aggregates. |
| **Consistency** | Server-authoritative. Single writer per DO. No CRDTs, no multi-DO transactions. |

---

## The model in 30 seconds

- **One DO instance = one sync scope** (a session, a workspace, a document —
  whatever you shard by). It owns a SQLite database with one or more
  collections.
- **Change-data-capture via triggers.** Every write to a collection table
  fires a trigger appending to a single per-DO change log. That log is the
  one ordered stream — the source of truth for live deltas, reconnect
  catch-up, *and* write confirmation.
- **Each subscription resumes from its own place.** A subscription is one live
  read of a collection. It remembers how far into the log its rows are complete.
  Only its own answers move that place, and only after its rows are applied.
  After a lost connection it asks for the changes since then. If the log no longer
  reaches back that far, or the object's storage was replaced, it gets a fresh
  snapshot that replaces its rows.
- **A write is confirmed by its receipt.** The Durable Object sends the changes a
  write made to your own subscriptions first, and then the receipt. So when
  `insert()` settles, your collection already has the confirmed row.
- **Client-supplied keys.** The client mints the primary key (ULID / UUIDv7),
  so the optimistic row and the confirmed row are *the same row* — the write
  applies locally under the chosen id and the server confirms that same id, with
  no key reconciliation or id swap on commit.
- **Bounded retention.** The change log stays light: compaction keeps only the
  latest op per key, and old changes are swept after a retention window (2 days by
  default, configurable). A client reconnecting from beyond that window gets a
  fresh snapshot instead of a delta. Bounded storage, no event-log explosion.

[The contract](./docs/contract.md) lists everything this library promises, and what
it does not. The [ADRs](./docs/adr/) are the history of how it got there.

---

## Quick start

The example is a chat room. A member writes and deletes their own messages. The owner of
the room may delete any message and clear the room. There are three parts: the Durable
Object that owns the data, the Worker that decides who may enter, and the browser.

You need a Cloudflare Worker with `wrangler`, and a React app (18 or later) that you
bundle for the browser. Install the release candidates of this library and of
`@tanstack/db`:

```sh
npm install "tanstack-durable-object-sync@^1.0.0-rc.0" @tanstack/db @tanstack/react-db ulid
npm install --save-dev @cloudflare/workers-types
```

Tell `wrangler` about the Durable Object. It must be a SQLite class:

```jsonc
// wrangler.jsonc
{
  "name": "chat",
  "main": "src/worker.ts",
  "compatibility_date": "2026-03-10",
  "durable_objects": { "bindings": [{ "name": "SESSION_DO", "class_name": "SessionDO" }] },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["SessionDO"] }],
  "assets": { "directory": "./public" } // your page and its bundle
}
```

The browser code imports types from the server code. In a single `tsconfig.json`, set
`"types": ["@cloudflare/workers-types"]`, `"lib": ["ES2022", "DOM"]` and
`"skipLibCheck": true`.

### 1. Define your Durable Object

```ts
// src/session-do.ts
import { defineSync, SyncDurableObject } from "tanstack-durable-object-sync"

/** What the Worker has proven about the user. See step 2. */
export interface Claims { userId: string; role: "owner" | "member" }
export interface Env { SESSION_DO: DurableObjectNamespace<SessionDO> /* and your other bindings */ }
export interface Message { id: string; author: string; content: string; created_at: number }

// defineSync binds identity (Claims) and binding-env (Env) once and returns
// three co-located helpers. They flow `user`/`env` into every handler ctx.
const sync = defineSync<Claims, Env>()

// The schema VALUE is both the DO registration and the client contract. The
// collection KEY ("messages") is the DB table name. `pk` must be a real column
// of Row — the sole TEXT, client-supplied key (ADR-0007).
export const chatSchema = sync.schema({
  collections: {
    messages: sync.collection<Message>({
      pk: "id",
      // The closed mutation trio { insert?; update?; delete? } — a 4th key is a
      // type error. op.cols is typed per op: full Row on insert, Partial on
      // update, absent on delete.
      mutations: {
        insert: {
          // authorize runs BEFORE the tx (async ok); throw to deny.
          // op.cols is typed Message here — no cast.
          authorize: ({ user, op }) => {
            if (op.cols.author !== user.userId) {
              throw new Error("author mismatch")
            }
          },
          // execute runs INSIDE transactionSync — synchronous only.
          execute: ({ op, sql }) => {
            const m = op.cols // Message
            sql.exec(
              "INSERT INTO messages(id, author, content, created_at) VALUES (?, ?, ?, ?)",
              m.id, m.author, m.content, m.created_at,
            )
          },
          // afterCommit (optional): fire-and-forget AFTER the commit + receipt —
          // the home for external side effects execute can't do (delete an R2
          // object, enqueue a job). Receives `env`; owns its own idempotency.
          // afterCommit: async ({ op, env }) => { await env.BUCKET.delete(op.key) },
        },
        delete: {
          // A delete carries op.key only, so look up whose message it is. With no
          // authorize here, everyone in the room could delete every message.
          authorize: ({ user, op, sql }) => {
            const [message] = sql.exec<{ author: string }>("SELECT author FROM messages WHERE id = ?", op.key)
            if (message && message.author !== user.userId && user.role !== "owner") {
              throw new Error("only the author or the owner may delete a message")
            }
          },
          execute: ({ op, sql }) => {
            sql.exec("DELETE FROM messages WHERE id = ?", op.key)
          },
        },
      },
    }),
  },
  // Commands are the escape hatch for writes that aren't a single typed row op.
  // Their own SQL still flows through the CDC triggers, and they can return a
  // result. Type-only Args is curried (call the factory twice); Result is
  // inferred from the return. If you have commands you MUST declare them inline
  // here so Args/Result inference flows into the Api type.
  commands: {
    clearRoom: sync.command()({
      authorize: ({ user }) => {
        if (user.role !== "owner") throw new Error("only the owner may clear the room")
      },
      execute: ({ sql }) => {
        const before = sql.exec<{ c: number }>("SELECT count(*) AS c FROM messages").one().c
        sql.exec("DELETE FROM messages")
        return { deleted: before }
      },
    }),
  },
})

// Export the schema type as the client contract.
export type Api = typeof chatSchema

export class SessionDO extends SyncDurableObject<Env, Claims> {
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env)

    // You own your schema — migrate with anything (raw DDL, Drizzle, …), then
    // call registerSync to wire CDC. blockConcurrencyWhile runs it before the
    // first request.
    ctx.blockConcurrencyWhile(async () => {
      this.sql.exec(`CREATE TABLE IF NOT EXISTS messages (
        id         TEXT PRIMARY KEY,        -- client-supplied TEXT key (ULID/UUIDv7)
        author     TEXT NOT NULL,
        content    TEXT NOT NULL,
        created_at INTEGER NOT NULL
      ) STRICT`) // STRICT: an INTEGER column then never holds text

      // registerSync takes the schema VALUE — it compiles it, validates pk
      // affinity, and wires the CDC triggers.
      this.registerSync(chatSchema)
    })
  }

  // The gate of this object, for every socket and every server render. What it
  // returns is `user` in the handlers above. No claims means nobody checked this
  // request, so refuse it. If you leave this method out, everyone gets in.
  protected override parseAttachment(req: Request): Claims {
    const claims = req.headers.get("x-claims")
    if (!claims) throw new Error("this request did not come through enterRoom")
    return JSON.parse(claims) as Claims
  }
}
```

A mutation or a command with no `authorize` is open to everyone who can connect. A
thrown message is shown to the client, so write it for the user.

> [!IMPORTANT]
> **Schema & migrations.** You own the table — create it with anything (raw
> `CREATE TABLE`, Drizzle, a versioned migrator), then call `registerSync` to
> wire CDC. The pk must have **TEXT affinity** (`TEXT`, `VARCHAR`, `CHAR`, …) so
> it stores the client-supplied id verbatim; an `INTEGER` key is rejected — it
> aliases rowid (server-assigned) and breaks optimistic id parity. `registerSync`
> also rejects a `WITHOUT ROWID` table, a column named `rowid` (generated or
> not), and a column named `__proto__`. It throws, and the whole object fails on
> every wake, so rename such a column in a migration that runs before
> `registerSync` (ADR-0007). A table or command name over 128 bytes fails
> `registerSync` (ADR-0012). You can call `registerSync` again on every wake.

> [!IMPORTANT]
> **A migration that changes rows without writing them.** Clients hear about a row
> when an insert, an update or a delete touches it. `ALTER TABLE` touches no row, so
> `ADD COLUMN` with a default changes what every existing row looks like, and no
> client is told. Clients keep the old shape until they reload. After such a change,
> touch the rows with an update, once, after `registerSync`:
>
> ```ts
> // In the constructor, on the one wake that runs this migration.
> this.sql.exec("ALTER TABLE messages ADD COLUMN pinned INTEGER NOT NULL DEFAULT 0")
> this.registerSync(chatSchema)
> this.runSyncedWrite((sql) => sql.exec("UPDATE messages SET pinned = pinned"))
> ```
>
> This sends every row to every connected client.

> [!NOTE]
> Server-side writes outside the client flow — an agent inserting a row, a
> webhook, a cron job, a bulk seed — go through `this.runSyncedWrite(sql => …)`:
> it applies your write and broadcasts it to connected clients (ADR-0006).

> [!NOTE]
> The library turns `PRAGMA recursive_triggers` on, so that a row
> `INSERT OR REPLACE` takes away reaches clients as a delete. It holds for your
> own triggers too: one that writes the table it watches now runs itself, and
> needs a `WHEN` that ends it. Over another host base it is off unless you call
> `this.sync.configure({ recursiveTriggers: true })`.

### 2. Decide who may enter, in your Worker (the trust boundary)

Everyone who is connected to a Durable Object can read all of its synced tables. So
the question to answer before you connect anyone is: may this user read this whole
room? Answer it in one function, and use that function for the WebSocket and for
server rendering (step 4). Then neither path can forget the check.

```ts
// src/enter-room.ts
import { authenticate, roleInRoom } from "./auth" // YOUR code, see below
import type { Claims, Env } from "./session-do"

/** Who is asking, and may they enter this room? Returns the room's object, and the
 *  request with claims the object can trust. Throws a `Response` if they may not. */
export async function enterRoom(req: Request, env: Env, roomId: string) {
  const user = await authenticate(req)
  if (!user) throw new Response("sign in first", { status: 401 })
  const role = await roleInRoom(env, user.id, roomId)
  if (!role) throw new Response("not a member of this room", { status: 403 })

  const claims: Claims = { userId: user.id, role }
  const headers = new Headers(req.headers)
  headers.set("x-claims", JSON.stringify(claims)) // replaces anything the client sent
  return {
    room: env.SESSION_DO.get(env.SESSION_DO.idFromName(roomId)),
    request: new Request(req, { headers }),
  }
}
```

You write `auth.ts`, because only your app knows its users:

- `authenticate(req)` reads your session cookie or token, and returns `{ id: string }`, or
  `null` for a visitor who is not signed in.
- `roleInRoom(env, userId, roomId)` looks up the membership, and returns `"owner"`,
  `"member"` or `null`.

The Worker sends every `/sync/<roomId>` upgrade through `enterRoom`:

```ts
// src/worker.ts
import { enterRoom } from "./enter-room"
import type { Env } from "./session-do"
export { SessionDO } from "./session-do"

export default {
  async fetch(req: Request, env: Env): Promise<Response> {
    const roomId = new URL(req.url).pathname.match(/^\/sync\/([\w-]+)$/)?.[1]
    if (!roomId || req.headers.get("Upgrade") !== "websocket") return new Response("not found", { status: 404 })
    // A browser lets any page open a WebSocket to your Worker, and can send your user's
    // cookie with it. So accept only your own pages.
    if (req.headers.get("Origin") !== new URL(req.url).origin) return deny()
    try {
      const { room, request } = await enterRoom(req, env, roomId)
      return await room.fetch(request)
    } catch (e) {
      if (e instanceof Response) return deny()
      throw e
    }
  },
} satisfies ExportedHandler<Env>

/** Say no on an open socket. A browser cannot see the status of a refused upgrade, so
 *  a 401 or 403 looks like a server that is down, and the client would try again.
 *  A close code from 4000 to 4999 ends its transport at once. */
function deny(): Response {
  const { 0: client, 1: server } = new WebSocketPair()
  server.accept()
  server.close(4403, "denied")
  return new Response(null, { status: 101, webSocket: client })
}
```

If your page is on another origin than your Worker, compare `Origin` with that one.

The claims are read once, when the socket opens, and hold for as long as it stays open.
When you remove a member or change a role, close that user's sockets from inside the
Durable Object. Their client then ends and signs in again:

```ts
import { SYNC_TAG } from "tanstack-durable-object-sync" // at the top of session-do.ts

// A method inside the class SessionDO. Your Worker calls it after it has changed the membership.
removeUser(userId: string): void {
  for (const ws of this.ctx.getWebSockets(SYNC_TAG)) {
    if ((ws.deserializeAttachment() as Claims).userId === userId) ws.close(4403, "denied")
  }
}
```

### 3. Use it from the browser

```tsx
// src/room.tsx
import { createCollection } from "@tanstack/db"
import { useLiveQuery } from "@tanstack/react-db"
import { useState } from "react"
import { doCollectionOptions, WebSocketTransport } from "tanstack-durable-object-sync/client"
import { ulid } from "ulid"
import type { Api } from "./session-do" // TYPE-ONLY — nothing server-side is bundled

/** What one signed-in user needs for one room. */
export function openRoom(roomId: string, onDenied: () => void) {
  const transport = new WebSocketTransport<Api>({
    url: `${location.origin.replace(/^http/, "ws")}/sync/${roomId}`,
    onClosed: (code) => { if (code === 4403) onDenied() },
  })
  // Api-driven: the row type is inferred from the schema Api + table name, so
  // there's no runtime schema value and no explicit Row generic. `m` is Message.
  const messages = createCollection(
    doCollectionOptions<Api, "messages">({ transport, table: "messages", getKey: (m) => m.id }),
  )
  return { transport, messages }
}

export function ChatRoom({ room, userId }: { room: ReturnType<typeof openRoom>; userId: string }) {
  const { data, isLoading, isLoadingError, isSyncError } = useLiveQuery((q) =>
    q.from({ m: room.messages }).orderBy(({ m }) => m.created_at, "asc"),
  )
  const [error, setError] = useState("")
  const report = (e: Error) => setError(e.message)
  const send = (content: string) =>
    // Shows at once. The promise resolves when the server has confirmed the write, and
    // rejects when it refused it. The row is then taken back.
    room.messages.insert({ id: ulid(), author: userId, content, created_at: Date.now() }).when("settled").catch(report)
  // Commands run over the transport (not the collection). `call` is a typed
  // Proxy — the name autocompletes and the result is checked against the Api.
  const clear = () => room.transport.call.clearRoom().catch(report) // Promise<{ deleted: number }>

  if (isLoading) return <p>Loading…</p>
  // The first read failed, so there is nothing to show. An empty room is not an error.
  if (isLoadingError) {
    return <p>The room did not load. <button onClick={() => location.reload()}>Try again</button></p>
  }
  return (
    <>
      {isSyncError && <p>These messages may be out of date.</p>}
      {error && <p>{error}</p>}
      <ul>{data.map((m) => <li key={m.id}>{m.author}: {m.content}</li>)}</ul>
      <button onClick={() => send("Hello")}>Say hello</button>
      <button onClick={clear}>Clear the room</button>
    </>
  )
}
```

Your app puts it on the page. It knows who has signed in:

```tsx
// src/main.tsx
import { createRoot } from "react-dom/client"
import { ChatRoom, openRoom } from "./room"
import { signedInUserId } from "./your-app" // YOUR code

const userId = signedInUserId()
const room = openRoom("lobby", () => location.assign("/sign-in"))
createRoot(document.getElementById("root")!).render(<ChatRoom key={`${userId}/lobby`} room={room} userId={userId} />)
```

**One transport per user and room.** Call `openRoom` when a user enters a room. When the
user signs out, or another user signs in, call `room.transport.close()`, drop the old
`room`, and call `openRoom` again. The old collections still hold what the previous
user could see. The React `key` of `<ChatRoom>` holds the user id and the room id, so
that it starts afresh. Without it, `useLiveQuery` throws when it gets another
collection with the same id. Do not create a transport or a collection at the top of a
module that a server also runs, because every request would share it.

Every collection of the room shares that transport and its one socket. Pass `where` to
`doCollectionOptions` (eager mode) to sync only a matching subset. Commands go through the
same socket: `transport.call.<name>(args)` (typed sugar) or the low-level
`transport.sendCall("clearRoom", undefined)` — both mint the txId for you and
resolve with the command's result on `committed`. A mutation is all-or-nothing; a
command is not: the rows it wrote before it threw stay written, and every client
receives them. Both run at most once per call, even when the socket drops and the
client sends them again, for as long as the server remembers the call (see "One time
limit" below). If the Durable Object restarts while a command runs, the
call rejects with `ConnectionLostError`: the command may have run in part, so
look at the state before you call it again. Arguments and results may be
null, booleans, numbers, strings, bigints of up to 64 bits, valid Dates,
`Uint8Array`s, and arrays and plain objects of those; anything else is refused
with an error. On the wire `undefined` arrives as `null`, `-0` as `0`, and bytes always
as a `Uint8Array`.

#### Transport lifecycle and reconnect

Every read and write ends: with its answer, with an error, or because its owner
released it. You never have to guess whether something is still waiting.

**Connecting.** The transport opens its socket with the first read or write. Both
sides first say hello with their protocol version. If the versions differ, the
transport ends with an error that says so. This happens when a browser still runs
an old bundle after a deploy, and a page reload fixes it.

**A lost connection** is retried with jittered backoff for as long as a read or a
write needs it. Your collections stay usable and catch up on what they missed. A
write that was in flight is sent again and runs once. Set the pace with
`reconnectDelay`: a base delay in ms, or a function
`(attempt, closeCode?, closeReason?) => number | null`. When the browser reports
that it is back online, a transport that is waiting for its next try retries at once. To
do so yourself, call `transport.connect()`.

A write made while offline waits for the connection, is sent as soon as there is
one, and fails if there is none within its time limit.

A connection can also die without a close. After 25 seconds with nothing received
the client sends a ping, and it reconnects if no answer comes within 10 seconds. The
runtime answers the ping, so the Durable Object stays asleep.

**One time limit.** `timeoutMs` (default 10 000) is the longest a first read or a
write waits, retries included. It does not restart when
rows arrive. If an eager collection is so large that its first snapshot can take
longer on a slow network, raise the limit or load it with
`syncMode: "on-demand"`. The whole snapshot of an eager collection is also held in
memory until it is complete, in the Durable Object and in the browser, so read a
very large table on demand. Timers can run late when a page is suspended, e.g. in a
background tab or on a sleeping phone, so an error can come later than the limit.

The server remembers each write for `dedupRetentionMs`, one hour by default. "At most
once" holds for that long, so keep `timeoutMs` well below it.

The same limit bounds the catch-up after a lost connection, and the next rows of a list
that already shows some, e.g. for "load older". For
these it counts only the time with a connection open, and at least a tenth of the limit
for each connection that drops before the answer is complete. While there is none, your
collections keep their rows and the transport keeps trying. A "load older" made offline
waits, and loads when the connection is back.

**The end.** `close()`, a close code from 4000 to 4999 (whatever `reconnectDelay`
says), or a `reconnectDelay` function that returns `null` ends the transport for
good. Everything pending
settles with an error, and so does every later read and write. `onClosed(code,
reason)` tells you when it was not your own `close()`. Build a new transport, and
new collections on it, to connect again. Do not call `close()` from a
React effect cleanup, because Strict Mode runs effects twice in development.

What your code sees:

| Error | Meaning |
| --- | --- |
| `MutationRejectedError` | The server said no. The write did not apply, or a command failed. `code` says why. |
| `ConnectionLostError` | A write was sent and its outcome is unknown: no receipt came in time, the object restarted while a command ran, or its storage was replaced. The write may still land. An absent row does not prove that it failed, and trying again makes a new write. |
| `ReadRejectedError` | The server could not serve a read. `code` is `UNKNOWN_COLLECTION`, `UNSUPPORTED_QUERY`, `LIMIT` or `INTERNAL`. The detail is in the Durable Object's log. |
| `TransportClosedError` | The transport has ended. `cause` holds the reason. |
| any other `Error` | A read had no answer in time, or a write was over its limit before there was a connection. The message of such a write ends with "it was never sent", and it did not run. |

A read error reaches you through the collection. If the first load of an eager
collection fails, `preload()` rejects and its status is `error`. A failed on-demand
query fails by itself, and the collection stays usable. If a collection was already
showing rows and its live feed ends with an error, the rows stay and
`collection.health.hasErrors` is true: show that they may be out of date. On a transport
that still works, start again with `collection.reload()`, and mount a failed live query
again. If a "load older" fails, show that and offer it again: until the window moves
again, `@tanstack/db` can leave that list unchanged while its health looks fine.
`utils.setWindow()` rejects then. `fetchNextPage()` does not, but `pages` has not grown.
A row the collection cannot accept ends its live feed in the same way, e.g. when your
`getKey` throws for it. Nothing that arrived together with that row is applied. An error
thrown by your own `subscribeChanges` callback ends the live feed too, because
`@tanstack/db` passes it on, so catch errors there.

**Auth tokens.** If your auth is a token and not a cookie, pass your own `open`. It
runs for every connection, so refresh the token there:

```ts
const openTransport = (url: string, onDenied: () => void) =>
  new WebSocketTransport<Api>({
    url,
    open: async (signal) => {
      const token = await getFreshToken() // from your auth library
      return new Promise((resolve, reject) => {
        const ws = new WebSocket(`${url}?token=${encodeURIComponent(token)}`)
        // Close it if the dial is given up, or a connecting socket leaks.
        const abort = () => { ws.close(); reject(signal?.reason) }
        if (signal?.aborted) return abort()
        signal?.addEventListener("abort", abort, { once: true })
        ws.addEventListener("open", () => resolve(ws))
        ws.addEventListener("error", () => reject(new Error("websocket error")))
      })
    },
    // The server denied this user, so a retry cannot help. Sign in again, then
    // build a new transport and new collections.
    onClosed: (code) => { if (code === 4403) onDenied() },
  })
```

A token in the URL can end up in logs, so make it one that is valid for a short time.

### 4. Server rendering

A server render reads rows from the Durable Object and puts them in the page. The
browser shows those rows at once, and then loads its own. The page carries
rows, and what `@tanstack/db` needs to match them to a query. It carries no position in
the change log, so nothing the render read can make the browser miss a change.

On the server, make a new `DbClient` and a new `SsrSnapshotTransport` for each
request. Preload each query the page shows, and put the dehydrated state in the
page:

```ts
// src/messages.ts: shared by the server and the browser
import { collectionOptions, type InitialQueryBuilder } from "@tanstack/db"
import { doCollectionOptions, type Transport } from "tanstack-durable-object-sync/client"
import type { Api } from "./session-do"

export const messages = collectionOptions("messages", (client) =>
  doCollectionOptions<Api, "messages">({
    transport: client.requireDependency<Transport<Api>>("transport"),
    table: "messages",
    getKey: (m) => m.id,
  }),
)
export const latest = (q: InitialQueryBuilder) =>
  q.from({ m: messages }).orderBy(({ m }) => m.created_at, "asc")
```

```ts
// src/load-room.ts: call it from your route loader or server handler
import { DbClient } from "@tanstack/react-db"
import { SsrSnapshotTransport } from "tanstack-durable-object-sync/client"
import { enterRoom } from "./enter-room"
import { latest } from "./messages"
import type { Api, Env } from "./session-do"

export async function loadRoom(req: Request, env: Env, roomId: string) {
  // The same check as for the WebSocket. For a stranger it throws a 401 or 403 Response.
  const { room, request } = await enterRoom(req, env, roomId)
  const transport = new SsrSnapshotTransport<Api>({ read: (r) => room.readSyncSnapshot(r, request) })
  const db = new DbClient({ transport })
  await db.preloadLiveQuery({ query: latest })
  return { db, dbState: db.dehydrate() }
}
```

The page now holds rows that this user may see, so do not store it in a cache that
other users share.

The page is a component that reads the same query. It is not the `ChatRoom` of step 3,
because it gets its collection from the `DbClient`:

```tsx
// src/room-page.tsx: rendered on the server, hydrated in the browser
import { type DbClient, DbProvider, type DehydratedDbState, HydrationBoundary, useLiveQuery } from "@tanstack/react-db"
import { latest } from "./messages"

function LatestMessages() {
  const { data, isLoading, isLoadingError } = useLiveQuery({ query: latest })
  if (isLoading) return <p>Loading…</p>
  if (isLoadingError) return <p>The room did not load.</p>
  return <ul>{data.map((m) => <li key={m.id}>{m.author}: {m.content}</li>)}</ul>
}

export function RoomPage({ db, dbState }: { db: DbClient; dbState: DehydratedDbState }) {
  return (
    <DbProvider client={db}>
      <HydrationBoundary state={dbState}>
        <LatestMessages />
      </HydrationBoundary>
    </DbProvider>
  )
}
```

On the server, render `<RoomPage>` with the `db` and `dbState` from `loadRoom`, and send
`dbState` along with the HTML. In the browser, hydrate it with that `dbState` and with a
client of its own, one per user and room as in step 3:

```tsx
// src/hydrate.tsx
import { DbClient, type DehydratedDbState } from "@tanstack/react-db"
import { hydrateRoot } from "react-dom/client"
import { WebSocketTransport } from "tanstack-durable-object-sync/client"
import { RoomPage } from "./room-page"
import type { Api } from "./session-do"

export function hydrateRoom(root: Element, roomId: string, dbState: DehydratedDbState) {
  const url = `${location.origin.replace(/^http/, "ws")}/sync/${roomId}`
  const db = new DbClient({ transport: new WebSocketTransport<Api>({ url }) })
  hydrateRoot(root, <RoomPage db={db} dbState={dbState} />)
}
```

**Send `dbState` in a form that keeps the types of your rows.** `JSON.stringify` is enough
when the rows hold only text, finite numbers and NULL. It turns a BLOB into a plain
object, with no error. For such rows use a serializer that keeps `Uint8Array`, such as
[`seroval`](https://github.com/lxsmnsyc/seroval). If you put JSON in a `<script>`, replace
each `<` with `\u003c`, or a message that contains `</script>` can run code.

With TanStack Start, `routerWithDbClient` does the dehydrate and hydrate steps for
you. See [`examples/ssr`](./examples/ssr).

What happens in the browser:

- `useLiveQuery` shows the rendered rows from the first paint and does not report
  `isLoading`. It keeps them until the browser's own rows have arrived.
- An eager collection takes a fresh snapshot. It replaces the rendered rows in one
  step, so a row that was deleted in the meantime goes and the list is never empty
  in between.
- An on-demand collection drops the rendered rows when it starts, and each mounted
  query loads its own. Preload the query with `preloadLiveQuery`, as above. With
  only the collection's rows in the page, the query can show a loading state after
  the first paint.
- If the browser's own load fails, `useLiveQuery` reports the error. To keep the
  rendered rows of an eager collection on the page in that case, also call
  `await db.collection(messages).preload()` on the server. The collection then
  starts `ready` with its rendered rows, and a failed load shows in
  `collection.health.hasErrors`.
- `useLiveSuspenseQuery` returns an empty list when the browser's own load fails, so
  check `collection.health`, or use `useLiveQuery` where rendered rows must stay on
  the screen.
- The eager rows travel twice, once in the page and once over the socket. For a
  large collection, use `syncMode: "on-demand"`.

A render refuses writes and answers every read. A mutation during a render throws
`SsrReadOnlyError`. Every request an on-demand collection makes is read from the
Durable Object, including the ones `@tanstack/db` makes on its own, and each is
answered as of one moment. A read the Durable Object refuses fails the render with
the `ReadRejectedError` the browser would get, and so does one with no answer
within `timeoutMs` (default 10 000).

> [!WARNING]
> A limited on-demand query can put **every matching row** in the page, not only the
> ones it shows. `@tanstack/db` asks for all of them in two cases:
>
> - The query is ordered by text with the default sort. This includes `orderBy(id)`,
>   because the primary key is text. Ask for `stringSort: "lexical"` (see the note on
>   text ordering below), and a top 10 puts 10 rows in the page.
> - The order column has an index, and the first page ends on a NULL. NULLs sort first
>   by default in both directions, so `orderBy(dueDate).limit(10)` reads everything
>   when ten or more rows have no `dueDate`.
>
> With an index, the rows that tie with the last row of the page are also read, all of
> them.

Any Worker that has the Durable Object binding can call `readSyncSnapshot`. Its
`request` goes through `parseAttachment`, as the request of a WebSocket does, so a
render that did not go through `enterRoom` is refused.

---

## Examples

Each is a runnable Worker + browser client (`npm install && npm run dev`),
browser-verified.

- **[`examples/chat`](./examples/chat)** — eager sync of a room's messages;
  multi-tab live updates. The smallest end-to-end shape.
- **[`examples/on-demand`](./examples/on-demand)** — `syncMode: 'on-demand'`:
  categorised items where each panel loads only its subset (`loadSubset`/
  `unloadSubset`) and unopened categories are never synced.
- **[`examples/board`](./examples/board)** — the at-scale stress test: 5,000
  tasks on one DO with a bounded window, `useLiveInfiniteQuery` cursor
  scroll-back, and a mutable order key so voting bumps a task to the top
  (move-in). Its firehose makes the deferred bounded-window-under-churn
  limitation visible — `loaded` climbs past `window`.
- **[`examples/multi-do`](./examples/multi-do)** — two separate DOs (a room and
  an inbox) behind one Worker: one transport per DO, each typed by its own `Api`
  so `transport.call.*` is scoped to that DO's commands, and a cross-DO feed
  merged client-side (the DO never joins — ADR-0001).
- **[`examples/ssr`](./examples/ssr)** — TanStack Start on Cloudflare with
  `routerWithDbClient`: a loader-preloaded page (rows in the server HTML, then
  the browser's own over the WebSocket) and a Suspense-streaming page
  (`useLiveSuspenseQuery`, result streamed into the document).

> [!TIP]
> Using on-demand with `orderBy` + `limit`? Add a **range index** on the order
> column (`collection.createIndex((r) => r.field, { indexType: BTreeIndex })`) —
> without it the window can't page lazily: growing it re-requests the whole
> window from the start instead of fetching only the next page. For a text column
> the index must name the same order as the query, or it is not used:
> `options: { compareOptions: { direction: "asc", nulls: "first", stringSort: "lexical" } }`.
> See `examples/board`.
>
> That index is in the browser. The table in the Durable Object needs its own, or each page
> scans the whole table. Create it with the table, with the primary key last:
>
> ```sql
> CREATE INDEX IF NOT EXISTS messages_by_time ON messages (created_at, id);
> -- The server compares text exactly. A column declared COLLATE NOCASE needs this:
> CREATE INDEX IF NOT EXISTS messages_by_author ON messages (author COLLATE BINARY, id);
> ```

> [!NOTE]
> Ordering a limited query by a **text** column? The server sorts text by bytes,
> because SQLite in a Durable Object has no locale collation, while
> `@tanstack/db` sorts strings by locale unless you say otherwise. The first
> window the server returns can then differ from the one the client would pick
> (by bytes `Banana` comes before `apple`). The client then loads the whole
> matching subset to correct the window. Ask for lexical order on such a query
> and the two sides use the same order, so only the window is loaded (plus any
> rows that tie with its last row, and everything when that row's value is NULL;
> see the SSR section):
>
> ```ts
> q.from({ m: messages }).orderBy(({ m }) => m.author, { direction: "asc", stringSort: "lexical" }).limit(20)
> ```
>
> Do not use `stringSort: "lexical"` with a `limit`, or a range such as `gt`, on text that
> your users type freely. The server orders text by its UTF-8 bytes and JavaScript by its
> UTF-16 units. They differ when text mixes characters above U+FFFF (most emoji) with
> characters from U+E000 to U+FFFF (e.g. full-width letters), and the query can then show
> other rows with no error. For a window, leave `stringSort` out, and the client sorts all
> matching rows itself. For a range, use an eager collection, which filters in the browser.

> [!NOTE]
> The server can only sort by, and filter on, a column of the table. When an
> on-demand query orders by or filters on something else, the client asks for
> **every row the rest of its `where` matches** and filters, sorts and cuts them
> itself. The query is right, on the socket and in a server render, but its
> `limit` saves nothing, and a `where` with nothing else in it loads the whole
> collection. This happens for a nested field such as `m.title.length`, in an
> `orderBy` or a `where`. Two costs follow. A server render ships every one of
> those rows in the page. And when the whole collection was loaded this way, it stays loaded and
> live for as long as any other query on that collection is mounted, because
> that one subscription now covers them all.

---

## Common patterns and recipes

Task-oriented guides in [`recipes/`](./recipes):

- **[Commands vs mutations](./recipes/commands-vs-mutations.md)** — when a write
  is a typed `insert`/`update`/`delete` and when it's a named command.
- **[End-to-end types](./recipes/end-to-end-types.md)** — share one schema type
  between server and client so the transport, commands, and collections are typed.
- **[On-demand and windows](./recipes/on-demand-and-windows.md)** — sync only the
  rows a query asks for, and grow a bounded window as the user scrolls.
- **[Server-originated writes](./recipes/server-originated-writes.md)** — write
  rows from the DO itself (webhooks, jobs, seeds) so clients still see them.
- **[Cohosting](./recipes/cohosting.md)** — add sync to a DO that already
  extends a framework base (`Agent`, `Think`), and how to compose with
  `@cloudflare/actors`.

---

## Cohosting: `Syncable` over a framework base

`SyncDurableObject` is the trivial application of a mixin, `Syncable(Base)`, that
adds the sync machinery to **any** Durable Object subclass. Use it when a DO
already extends a framework base — the Cloudflare Agents SDK `Agent`,
`@cloudflare/think`'s `Think` — and you want that same DO to also be a sync
source, instead of standing up a second DO and mirror-writing to it (ADR-0015).

```ts
import { Syncable } from "tanstack-durable-object-sync" // or ".../server/mixin"

// Curried: pin Env and your claims type, then apply over the runtime base.
class FeedAgent extends Syncable<Env, Claims>()(Agent<Env, State>) {
  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env) // host constructor first
    this.sync.configure({
      // The gate for every sync socket and server render. Throw when the claims are
      // missing. Without this hook everyone gets in.
      parseAttachment: (req) => readClaims(req),
      // Off by default over a host. Without it, a row that INSERT OR REPLACE takes away
      // stays on your clients. It also lets the host's own triggers run themselves.
      recursiveTriggers: true,
    })
    ctx.blockConcurrencyWhile(async () => {
      migrate(ctx.storage.sql) // you create the tables…
      this.sync.registerSync(feedSchema) // …then register (ADR-0007)
    })
  }
}
```

The sync API lives behind one facade, `this.sync` (`registerSync`,
`runSyncedWrite`, `drainAndBroadcast`, `parseAttachment`, `configure`,
`registry`), so the only public names the mixin adds to your class are `sync`,
`readSyncSnapshot` (the SSR read — public so DO RPC can reach it), and the four
WebSocket/`fetch` handlers. Sync
sockets carry a reserved tag and a plain attachment, and the mixin claims only
upgrades whose path ends in `/_sync` (configurable) — everything else is delegated to
your host base, so the two protocols never cross. No framework is added to this
library's dependency graph; you supply `Base`.

Without `recursiveTriggers`, never write a synced table with `INSERT OR REPLACE`,
`UPDATE OR REPLACE` or a `UNIQUE … ON CONFLICT REPLACE` column. SQLite then removes the
row that was in the way without telling the change log, and clients keep showing it, with
no error.

Turn the ping answer on with `this.sync.configure({ autoResponse: true })`, unless your
host's own clients send a text `"ping"`. It is off over a host base, and without it a client cannot
notice a connection that died without a close.

Cohosting has a few conventions — reach `this.ctx.storage.sql` (not `this.sql`),
keep `__pk` out of your claims, opt in to three DO-global side effects, sync only
your own tables — and one caveat: a `@cloudflare/actors` `Actor` won't cohost
out of the box, since its `Sockets` helper takes over socket connections
completely. You can still compose the Actors features you do use — `Alarms`,
`Storage` — over a plain `DurableObject` base, as [Actors' own
examples](https://github.com/cloudflare/actors/tree/main/examples/durable-objects)
show. The conventions, what's verified and how, and the full
`@cloudflare/actors` story live in **[recipes/cohosting.md](./recipes/cohosting.md)**.

---

## Known limitations

These are the things [the contract](./docs/contract.md) does not promise.

- **Integers beyond 2^53, positive or negative.** A Durable Object's SQLite rounds them on
  read, before they are synced, and cannot store a JS `bigint`. Keep exact values as decimal strings in a
  TEXT column ([workerd#4195](https://github.com/cloudflare/workerd/issues/4195),
  [issue #10](https://github.com/grrowl/tanstack-durable-object-sync/issues/10)).
- **Changes that `ALTER TABLE` makes to existing rows** are not sent. Touch the rows with
  a synced update after it (see the migration note in step 1).
- **Transactions across Durable Objects.** A transaction writes to one object.
- **Read rules per row.** Reads are authorized for the whole object, at the WebSocket
  upgrade and at each server render. Use more objects for finer rules.
- **Ids chosen by the server.** The client chooses the id, so that the optimistic row and
  the confirmed row are the same row.
- **`gt`, `gte`, `lt` and `lte` across kinds**: a text column compared with a number, or a
  number column with text that is not a number. The server and the client can disagree.
- **Columns that mix kinds of value.** A column that the server sorts by, or compares with
  `gt`, `gte`, `lt` or `lte`, must hold only text or only numbers, besides NULL. A declared
  type does not ensure that, because SQLite stores text in an `INTEGER` column. A `STRICT`
  table does.
- **Text order as JavaScript or a locale has it.** The server orders text by its UTF-8
  bytes. A limited or ranged query on text that mixes emoji with characters from U+E000 to
  U+FFFF can show another window. See the note on text ordering above.
- **A NUL character inside text that `like` matches.** SQLite stops reading there.
- **Updates of single columns.** A changed row is sent whole.
- **A limited list while offline.** When a row leaves a limited on-demand list, the list
  asks the server for the next row and applies no further change until the answer arrives.
  Offline, that lasts until the connection is back: a write that was refused can stay on
  screen and a newer one can stay hidden, with no error. The list is right within a moment
  of reconnecting. Show the transport's connection state beside such a list.
- **A "load older" that failed on a dead connection** can make `@tanstack/db` load the
  whole collection when it recovers. The rows shown are right.
- **Protection of a `txId` from someone who already holds it.** Every write has a random
  id, its `txId`, and the server never sends it to anyone else. A person who has it, and
  is connected to the same object, can read the stored result of that write, or make a
  later write with that id do nothing. So do not choose predictable ids for
  `createTransaction` or `transport.sendMut`, and do not show client error messages to
  other users, because some contain the id.

### Queries and values that are refused

A read that the server cannot serve fails with `ReadRejectedError`. It never looks like
an empty result. These are the cases to know:

- A `where` or `orderBy` on a column that the table does not have. The name must have the
  same letter case as in the table, and `rowid` is refused too.
- An eager collection's own `where` with a condition the server cannot read exactly as the
  client does: a nested field, a function on a column such as `upper()`, `ilike`, a `like`
  pattern with a `_` or over 50 bytes, a comparison with a `Date`, a boolean or bytes, or an
  `in` list that holds bytes. In an on-demand query it works, but the query loads every
  row the rest of its `where` matches, or the whole collection when nothing else is left.

A `txId` you supply may be at most 256 bytes. A longer one is rejected with
`LIMIT_EXCEEDED`.

---

## Non-goals

- **Server-side joins and live query computation.** The object stores and sends rows. The
  client combines them.
- **An event log.** The change log keeps the latest state of each changed row, and only for
  a while. It is not an audit trail.

---

## Acknowledgements

The design is indebted to, and learns directly from, the open-source work of
[ElectricSQL](https://github.com/electric-sql/electric) and
[TanStack DB](https://github.com/TanStack/db). This library is offered back to
that community under the MIT license.

## License

[MIT](./LICENSE) © Tom McKenzie

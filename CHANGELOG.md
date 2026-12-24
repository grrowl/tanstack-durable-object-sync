# Changelog

All notable changes to `tanstack-durable-object-sync` are documented here.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Before 1.0, the public API changed between 0.x releases.

## [1.0.0] — unreleased

[`docs/contract.md`](./docs/contract.md) lists everything 1.0 promises.

### Upgrading from 0.8

- **`@tanstack/db` 1.x only**, which today means its release candidates. On an older
  version, stay on 0.8.x.
- **Deploy the Durable Object and the browser bundle together, and have open pages
  reloaded.** Every socket now begins with a hello, and an old peer does not know it. The
  object disconnects its old sockets when it wakes. A tab that still runs the old bundle
  can then show stale data, or stay loading, until it is reloaded. Neither an old client
  nor a new client on an old server gets an error that names the version.
- **`close()` is final.** Build a new transport and new collections to connect again, also
  after the server denied the user with a 4000 to 4999 close.
- **The cursor API is gone:** `appliedCursor`, `hasPosition`, `seedCursor()`, `awaitSeq()`
  and the `since` argument of `subscribe()`. To wait for a write, await the write.
- **A refused read is an error**, no longer an empty result. Handle `ReadRejectedError`
  where you load data.
- **The `codec` option is gone.** The wire is always MessagePack.
- **Read "Breaking" below if you** wrote your own `Transport` or `SubHandler`, render on the
  server, set `timeoutMs`, pass a `where` to an eager collection, use `like` over a host with
  its own base class, or index a `COLLATE NOCASE` column.

### Breaking

- **Only `@tanstack/db` 1.x is supported.** The peer range is `>=1.0.0-rc.1`. A collection
  whose first load failed starts again with `collection.reload()`, and no collection
  leaves `error` by itself (ADR-0030).
- **Every socket begins with a hello.** The client and the server exchange their protocol
  version before any read or write. The server closes any other socket with 4400, and an
  older client stops there. A client of this release gets no hello from an older server,
  so its reads and writes fail at the time limit. If you speak the protocol yourself, send
  `{ t: "hello", v: 1 }` and wait for the answer.
- **A read the server cannot serve fails with `ReadRejectedError`.** Its `code` is
  `UNKNOWN_COLLECTION`, `UNSUPPORTED_QUERY`, `LIMIT` or `INTERNAL`. Such a read used to look
  like a query with no rows, or never ended. An empty result now means that no rows
  match. `readSyncSnapshot` resolves with `{ error: code }`, where it used to throw, so check
  for it if you call it yourself.
- **Every read and write has one time limit, and `timeoutMs` defaults to 10 seconds.** It was
  5 seconds, and the first load of a collection could wait for ever. The limit counts from
  the moment the read or write was asked for, retries included. Raise it for a large
  eager collection, or use `syncMode: "on-demand"`. Reads of a server render have the same
  limit. The catch-up of a live collection after a drop, and the next rows of a list that
  already shows some, are the exception: their limit counts only the time with a connection open.
- **A transport that ended stays ended.** After `close()`, a 4000 to 4999 close or a
  `reconnectDelay` that returned `null`, `connect()` and later reads and writes reject with
  `TransportClosedError`. They used to revive it. A 4000 to 4999 close ends the transport
  before a `reconnectDelay` function is asked, and `defaultReconnectDelay` no longer looks at
  close codes. Everything pending settles, and collections that showed rows keep them with
  `health.hasErrors` set.
- **A write with an unknown outcome always ends with `ConnectionLostError`.** This now
  includes a write with no receipt in time, a write in flight at `close()`, and a command
  that the object restarted under. These used to be a plain `Error`.
- **A server render hands over rows and no position.** The browser takes its own snapshot,
  which replaces the rendered rows of an eager collection. An on-demand collection drops
  them, and each mounted query loads its own. To show rendered rows from the first paint
  with no loading state, preload the query with `db.preloadLiveQuery()`, or use
  `routerWithDbClient`. The rows of an eager collection are sent once more than before.
- **`SyncDurableObject` serves only the sockets it accepted for sync.** A hibernating
  WebSocket you accept yourself is now left alone. A sync socket that was opened under 0.4.0
  or older and is still open gets no changes until its client reconnects.
- **A custom `Transport` or `SubHandler` must change.** `onSnapshot(rows)` replaces `onSnap` and
  `onSnapEnd`. `onChanges(changes)` replaces `onDelta` and `onUptodate`, and the optional
  `onCommit()` follows it. The new `onError` gets every failure. `onRestart` is gone and
  `onReset` is optional. A handler that throws ends its subscription. `subscribe()` returns
  nothing, and `Transport` no longer has `connect()`. `fetch(frame, options)` gets a second
  argument, the exported type `PageOptions`: `askedAt` is when the reader asked, `patient`
  says that the time limit counts only time with a connection open, and `signal` aborts
  when nobody reads the page any more. Then end the page at once, with no rows.
- **An eager collection's `where` is refused if the server would match other rows than the
  client.** This is new for a `like` pattern with a `_`, for a comparison with a `Date`, a
  boolean, `NaN` or bytes, and for an `in` list with bytes. Compare with a string or a number
  instead.
- **`like` on a host with its own base class needs `configure({ caseSensitiveLike: true })`.**
  Without it a query that uses `like` is refused, because SQLite ignores case there.
- **An index with its own collation no longer serves a synced query.** Every column is
  compared and sorted by its exact text. If you index a `COLLATE NOCASE` column, add an
  index with `COLLATE BINARY`.
- **Raw clients only: the frames changed.** A `sub` carries `token: { logId, seq }` in place of
  `since`. `reset` always names its subscription, and a snapshot always follows it. Only
  `snap-end` and `uptodate` carry a `seq`. `snap` has no `key`. The server's `hello` has
  `ping: true` when it answers a text `ping` with `pong`. A refused `sub` or `fetch` is
  answered with `{ t: "error", request, id, code }`.

### Added

- **Server rendering is stable.** It was experimental.
- **An on-demand query works with any condition the client can check.** A function on a column
  such as `upper()`, `ilike`, a `like` pattern over 50 bytes and a query over a limit of
  SQLite used to be refused. Now the client checks each part of an `and` that the server
  cannot read. The query loads every row the rest of its `where` matches, or the whole
  collection when nothing else is left.
- **`readSyncSnapshot` takes a `cursor`** and answers the whole page as of one moment. A render
  used to read such a page in two parts, and a row could move between them.
- **`ReadRejectedError`**, and the types `ReadErrorCode` and `RowChange`.
- **`docs/contract.md`**, the list of what this library promises. Each line has a test. It is
  in the npm package too.

### Fixed

- **No subscription skips changes after two drops in a row.** All subscriptions used to resume
  from one shared position. If the connection dropped again before all of them had caught
  up, the others missed changes for good, with no error. Now each one resumes from its
  own place, and only its own answers move it.
- **A collection cannot look healthy while the server never catches it up.** A collection that
  has not caught up after a drop within `timeoutMs` of open connection keeps its rows and gets
  `health.hasErrors`. While there is no connection, it waits as long as `reconnectDelay` says.
- **A connection that died without a close is replaced.** It used to stay in use: changes stopped
  with no sign, and every write timed out. Now the client sends a ping after 25 seconds with
  nothing received, and reconnects when no answer comes within 10 seconds. The runtime
  answers, so the object is not woken. Over a host with its own base class this needs
  `configure({ autoResponse: true })`.
- **A write made while offline waits for the connection.** It used to fail with the next failed
  dial, about a second later. Now it is sent as soon as there is a connection, and fails only
  at its time limit.
- **A write is never sent after its time limit.** After a suspended tab or a busy main thread, a
  write that was already over its limit could be sent, or sent again. If its receipt had
  expired by then, a "clear the room" ran twice. Now it fails: with `ConnectionLostError` if
  it was sent before, else with a plain `Error` that says it was never sent.
- **The client reconnects at once when the browser comes back online**, also in the middle of a
  long backoff.
- **A first load waits out a short outage.** A failed first dial used to fail the collection
  at once. An on-demand collection is now ready without a connection, and each of its
  queries waits for its own rows. So `preload()` of an on-demand collection no longer tells
  you that the server can be reached.
- **A write in flight is sent again after a drop, also when no collection is loaded.** It used
  to fail at once in that case.
- **A write runs at most once per `txId`, also across a restart.** A command that was waiting
  when the object restarted ran a second time when the client sent it again. Now the call
  ends with `ConnectionLostError`. A mutation's receipt is stored in the same transaction as
  its writes. A command whose result is too large to store (about 2 MB) is rejected with
  `NON_SERIALIZABLE`; it used to get no reply.
- **A write is never sent again to a recreated object.** If the storage was replaced while a
  write was in flight, the new storage did not know the write and ran it again. An old
  "clear the room" could delete new messages. It now ends with `ConnectionLostError`.
- **A client keeps up with an object whose storage was recreated.** The place of a subscription
  names its log, so a place in the old log is never taken for one in the new log.
- **Deleting an object's storage reconnects its clients.** After `storage.deleteAll()` a
  connected client kept the old rows and got no changes.
- **What a command wrote reaches clients when the command fails.** Connected clients used to
  keep rows that the command had deleted. A command is still not all-or-nothing: what it
  wrote before it threw stays written.
- **A lost frame ends the connection instead of leaving wrong rows.** The server ignored an
  error from `send`, and the client ignored a frame it could not decode, so a change could
  be missing with no sign. Now the connection is closed, and the reconnect fetches what was
  missed. Text messages are never frames, so a `ping` and `pong` of your own still work.
- **A limited on-demand query keeps the right rows after a change.** When a row moved out of
  the window, the query could keep that row and miss the one that took its place. Each
  request with a limit now reads its rows again.
- **A limited on-demand list comes back right after an outage.** When the list had asked for
  its next rows and the connection went, that request failed. The list stayed short, or
  stopped taking changes, until the user loaded older rows. Now the request waits for the
  connection. It is sent again after the list has caught up on what it missed. It ends when
  nobody waits for it any more.
- **A row that moves between two on-demand queries is not seen gone in between.** The changes
  of one broadcast to one collection are applied in one step.
- **`reload()` no longer brings back a deleted row.** This happened when the row arrived while a
  local write was in flight and was deleted before the reload.
- **A row replaced while a local write is in flight shows its last value.** A second
  `INSERT OR REPLACE` of the row left the first value there. A change that cannot be applied
  now ends the collection's live feed with an error, and nothing that arrived with it is
  applied.
- **A server-rendered page can no longer leave out or keep rows for good.** Depending on
  when the page arrived, older rows could stay missing, deleted rows could come back, and a
  column added after the render never reached the browser.
- **A server render does not use a read whose query was released.** Its answer could put a
  deleted row into the next query.
- **The server matches the same rows as the client.** SQLite read some conditions in another
  way, so a row could be missing, or show and then go at its next change:
  - a `_` in a `like` pattern matched an emoji;
  - `like` matched numbers and bytes as if they were text;
  - `eq` found the text `"1.0"` for the number 1, and the number 1 for the text `"1"`;
  - a `Date`, a boolean or `NaN` to compare with became another value;
  - bytes in an `in` list matched nothing;
  - a column with `COLLATE NOCASE` or `RTRIM` was compared and sorted by that collation;
  - `like` ignored case on a host with its own base class.
- **A reconnect after the change log was emptied by its age limit** no longer loads everything
  again when nothing was missed.

### Removed

- From `WebSocketTransport` and `Transport`: `appliedCursor`, `hasPosition`, `seedCursor()`,
  `awaitSeq()`, and the `since` argument of `subscribe()`.
- The `codec` option of `WebSocketTransport`, and the JSON frames. The server never read them,
  so a transport with that option could not sync.
- The type `DoSyncMeta`, and the `cursor` in the answer of `readSyncSnapshot`.
- The empty sync commit after each on-demand mutation. `@tanstack/db` 1.x does not need it.

## [0.8.0] — unreleased

The last line that supports `@tanstack/db` before 1.0.

### Changed

- **BREAKING:** `registerSync` refuses a table with a generated column named
  `rowid` (virtual or stored) or a column named `__proto__`. Both used to
  register. With the first, every read with no `orderBy` was sorted by the
  generated value instead of by insertion order. The second cannot be carried
  on a row object, so no snapshot or delta held it, and a `where` on it
  disagreed with the deltas. `registerSync` runs in your constructor on every
  wake, so the throw fails the whole Durable Object, not only that collection.
  Rename the column with `ALTER TABLE … RENAME COLUMN` in a migration that
  runs before `registerSync`, and deploy the two together. `RENAME COLUMN`
  works for a generated column too. Do not drop a stored generated column and
  add it back, which fails on a table with rows (ADR-0007 amendment).
- **An on-demand query that orders by or filters on something other than a
  column loads the rest of its `where` subset.** This covers a nested field
  such as `m.title.length`, in an `orderBy` or a `where`, on every
  `@tanstack/db` version. On 0.8.x it also covers an `orderBy` on a field of
  a subquery, or one with clauses on two collections of a join. The adapter
  sends a request the server can read and the client filters, sorts and cuts
  the rows itself. The query is right on the socket and in a server render,
  but its `limit` no longer saves loading, and a `where` on a nested field
  alone loads the whole collection, which then stays loaded while any other
  query on that collection is mounted. Before, the server sorted such a query
  by another column or by nothing, so a limited query could show the wrong
  rows, and a `where` on a nested field showed none (ADR-0023 amendment).
- **BREAKING: ids and names have a length limit.** A `subId`, `fetchId` or
  `txId` may be at most 256 UTF-8 bytes, and a collection or command name at
  most 128. A frame whose id is over the limit gets its own refusal, with
  nothing stored: `reset` for a sub, an empty `page` for a fetch, and
  `rejected` with `LIMIT_EXCEEDED` for a mutation or command. An `unsub`
  over the limit is ignored. A receipt stored under a longer `txId` before
  this release still replays. A mutation or command whose name is over the
  limit is rejected with `LIMIT_EXCEEDED` and recorded like any other
  rejection. A schema with a table or command name over 128 bytes now fails
  `registerSync`, with a message that names the limit. The client of this
  library builds ids of at most 158 bytes from such names. It reaches the
  limit only through ids the app chose: a transaction id over 256 bytes passed
  to `createTransaction({ id })`, which is now rejected with
  `LIMIT_EXCEEDED`; a `table` option the server does not register, which
  reads as an empty collection, as before; or direct transport calls
  (ADR-0012 amendment).
- **A `since` above the head of the change log gets `reset` and a
  snapshot.** It used to get `uptodate`, so a client of an object whose
  storage was recreated kept the rows of the old object for ever. Now it gets
  the right rows on that connection: eager collections resnapshot, and
  on-demand collections reload their queries. The `reset` does not repair the
  cursor of the client, which stays above the head. So each reconnect
  snapshots again until the object passes the cursor. If the object passes it
  while the client is away, the rows written in between are missed. This is
  the known limitation "No incarnation epoch" of ADR-0011.
- **SSR reads what the browser reads.** On `@tanstack/db` 0.9 and later,
  core asks for every matching row in two cases: a limited query ordered by
  text with the default sort, and a first page that ends on a NULL in the
  order column. A render now reads and dehydrates those rows. Top 10 of
  100 000 rows under the default text sort dehydrates 100 000. With
  `stringSort: "lexical"` it dehydrates 10. A NULL boundary is not helped by
  `lexical`. See the SSR section of the README.
- **Predicates within a few levels of SQLite's expression depth limit of 100
  are now refused.** The server checks depth on a safe bound before it runs a
  query, so it can refuse a little early. Examples are an `or` of 98 or 99
  comparisons, an `or` of 95 or more one-value `in` terms, or a flat `and`
  that is both tall and wide. A `like` pattern over 50 bytes is refused even
  when no row would be checked (see Known limitations in the README).
- **The examples run on `@tanstack/db` and `@tanstack/react-db` 1.0.0-rc.1.5.**
  The ssr example also moves `@tanstack/react-router-with-db` to
  `^1.0.0-rc.1`, because 0.1.0 cannot be installed beside the release
  candidate. No example source changed. On 1.0, if the first WebSocket dial of
  chat or multi-do fails, the page must be reloaded. On 0.9 it recovered by
  itself (ADR-0024 amendment, ADR-0028 D2).
- **BREAKING (raw clients only):** the server rejects an insert or update
  whose `cols` carry the primary key with a value different from the op
  `key`, answering with a `VALIDATION` rejection before `authorize` runs.
  Before, such a row was stored under the `cols` pk, so its optimistic row
  never reconciled (ADR-0001 D9). The collection client always sends
  matching keys and is unaffected. An insert that omits the pk from `cols`
  is still accepted (ADR-0025 amendment).

### Fixed

- **A row that left a table without a `DELETE` statement stayed on clients.**
  `INSERT OR REPLACE` that took away another row (the one holding a conflicting
  `UNIQUE` value), and an `UPDATE` of the primary key, logged only the new key.
  Subscribers kept the old row until their next full snapshot. The first is
  fixed by `PRAGMA recursive_triggers = ON`, by default over a bare
  `DurableObject` and with `configure({ recursiveTriggers: true })` over another
  host; a trigger of your own that writes the table it watches now runs itself.
  The second is fixed by a fourth trigger per collection. Rows left behind
  before this release stay until the client takes a fresh snapshot.
- **SSR: a render answers every read an on-demand collection makes.** A
  render failed when a query was answered by a fetch: a request that an
  earlier query covers (for example a list and a detail row of one table), on
  `@tanstack/db` 0.9 and later the extra requests core sends for a single
  query with `orderBy` and `limit`, and a window that grows during the
  render. `SsrSnapshotTransport` now answers a fetch without a cursor with
  one snapshot read, and a fetch with a cursor with the two reads the server
  makes (the rows tied at the boundary, then the next page). All of them join
  the resume cursor of the render. A cursor that lacks either half is
  refused, as the server refuses it. Mutations during SSR still throw
  `SsrReadOnlyError` (ADR-0011 amendment 2026-11-17).
- **A fetched page writes each key once.** A row that both reads of a render
  return no longer fails the load (ADR-0003 note 2026-11-17).
- **A `sub` or `fetch` whose `where` has an `in` list of more than 100
  values now works.** Before, the subscription got no reply and its live query
  stayed loading forever, and a fetch timed out. Durable Object SQLite allows
  100 bound parameters per statement. `@tanstack/db`'s join loader sends one
  `inArray` over every join key, so a join over more than 100 keys hit this
  (ADR-0013 amendment).
- **A query over one of Durable Object SQLite's limits is now refused**
  (`reset`, an empty page, or a rejected `readSyncSnapshot`) instead of
  hanging. The limits are bound parameters, expression depth, statement
  length, value size, ORDER BY terms, and a LIKE pattern over 50 bytes. The
  same applies to a `limit` or `offset` of 2^63 or more, a bigint comparison
  value, and a predicate too large to store. A refused subscription no longer
  stays registered, and a refused re-sub drops the subscription it would have
  replaced (ADR-0012 amendment).
- **`in` now matches the way `@tanstack/db` does.** A number no longer
  matches text in a TEXT column ("1.0" for `1`), and a string no longer
  matches a number in a numeric column. A `null` in the list no longer empties
  `not(in(…))`, and `not(in(col, []))` no longer includes rows where `col` is
  NULL. A Date matches by its time value. Booleans, bigints, bytes and objects
  in the list are ignored, since no row can hold them (ADR-0013 amendment).
- **The orphaned-subscription sweep no longer fails when a Durable Object has
  more than 100 live sockets.**
- **Server log lines no longer quote client strings in full.** A sub, fetch or
  command id, a collection name, a malformed frame, or a refusal reason that
  quotes the predicate is clipped to 128 characters, with a note of its full
  length. Before, a client could make the Durable Object write a log line as long
  as a frame (ADR-0012 amendment).
- **The reconnect backoff now grows when connections keep closing soon after
  they open.** Before, every successful open reset the attempt counter, so a
  server that accepted a socket and then closed it held each client at the
  first-attempt delay (0 to 250 ms by default), and the client resent every
  subscription several times a second for as long as the cause lasted. Now the
  counter resets only when a connection that stayed open at least 5 s goes
  away, and after a terminal stop or `close()`. A link whose sockets live
  longer than 5 s is not affected. A link that drops sockets younger than 5 s
  now backs off to the cap, like a broken server. A custom `reconnectDelay`
  policy keeps its signature, but its attempt number now also counts every
  socket that went away within 5 s of opening, not only failed dials, so a
  policy that gives up after N attempts can give up on such a link (ADR-0016
  §3, amendment 2026-11-17).
- **A subclass `tickMs` override now takes effect.** The coalescer read the
  tick before subclass fields were set, so it always used 50 ms (ADR-0015
  amendment).
- **No empty ticks after a flush, close or error.** Flushing the last socket
  with pending deltas, or closing or erroring a socket, now cancels the flush
  timer when nothing else is pending, so the DO can hibernate sooner.
- **Expired dedup receipts are swept on every answered `mut` or `call`**,
  including rejections, replays and commands that write nothing. The sweep
  runs at most once per `dedupRetentionMs`, and always on the first receipt
  after a wake. Before, it ran only with compaction after drained writes, so
  a DO that only rejected or ran write-free commands grew `_sync_seen_tx`
  without bound (ADR-0009 amendment).
- **Bounded on-demand snapshots place NULLs as TanStack does.** The server's
  `ORDER BY` now emits `NULLS FIRST` or `NULLS LAST` from each clause's
  `nulls` (default first), so a descending window over a nullable column no
  longer drops its NULL rows. Locale collation is still pinned as an expected
  failure (ADR-0023 amendment).
- **Bounded reads break ties by pk, ascending**, matching TanStack's row-key
  tie-break, so a `limit` over tied rows picks the same rows on the server and
  the client (ADR-0023 amendment).
- **`isNull` and `isUndefined` join the predicate floor**, so a
  `nulls: "last"` window on `@tanstack/db` 0.9 can page past its first page.
  Before, its cursor fetch was refused and read as empty (ADR-0013 amendment).
- **Dedup retention is a true lower bound.** Receipts are stamped in whole
  seconds, so the sweep could remove one up to 999 ms early.
- **A fetch page no longer overtakes a buffered delta.** The server flushes
  the socket's pending deltas before it reads a page, the same as it does
  for snapshots (ADR-0023 amendment).
- **Server type declarations no longer need `@cloudflare/workers-types`.**
  The shipped `.d.ts` files use the ambient Worker SQL types, so a Worker
  typed with `wrangler types` and `skipLibCheck: false` no longer fails with
  TS2307. The pack smoke test now checks both type setups (ADR-0022
  amendment).
- **A query on a column the table does not have is refused.** This holds for
  a `sub`, a `fetch` and `readSyncSnapshot` whose `where` or `orderBy` names
  such a column. A `sub` gets `reset` with nothing registered, a `fetch` gets
  an empty page, and `readSyncSnapshot` rejects (over RPC with a plain `Error`
  whose message starts with `UnsupportedPredicateError:`). The server logs one
  line. The app sees such a query as no results, and in 1.0 as an error.
  A name in another letter case than the declared one (`BODY` for `body`) and
  `rowid` are refused too. Before, SQLite read an unknown name as a string, so
  the snapshot held every row or none and disagreed with the deltas. A
  subscription restored on wake whose predicate names a column that a
  migration dropped closes its socket with 1011, so the client reconnects and
  that query is refused (ADR-0013 amendment 2026-11-17).
- **BREAKING (raw clients only): a `sub` whose `since` is not a plain
  decimal position is dropped as a malformed frame, with no reply.** A plain
  decimal position is digits only, with no sign, no leading zero and at most
  19 digits. Before, `"1e400"` was answered `uptodate` without sending
  anything, and `"abc"` got a snapshot. `Transport.subscribe` now refuses
  such a `since` at the call, with a message that names the accepted form. A
  client of 0.7.1 or earlier sends one only from SSR meta that was changed on
  the way, and that collection then stops receiving updates.
- **A cursor in SSR meta is sent in its plain form.** A cursor written another
  way, such as `"05"`, still resumes. A cursor above 19 digits is refused
  like a malformed one: hydrate throws, an eager collection reconciles from a
  snapshot, and an on-demand collection truncates and reloads its queries.
  `seedCursor` refuses such a cursor too.
- **A column reference must have the one shape the server reads.** A ref in
  `where`, `orderBy` or a cursor must be exactly
  `{ type: "ref", path: [name] }`. A frame built by hand with a ref carrying
  `sourceAlias` or another field, a path that is not an array of one string,
  or a path of more than one element is refused like an operator off the
  floor. Before, the server read such a ref as one column while the evaluator
  read it differently, so the snapshot and the deltas disagreed (ADR-0013
  amendment).
- **Six malformed frames are refused.** Before, they got no reply, returned
  wrong rows, or were ignored: an `orderBy` term of `null` or holding a
  bigint, an `orderBy` that is not an array, a function with no `args` or
  with `args` that is not an array, and a function named after an
  `Object.prototype` member such as `toString` (ADR-0013 amendment).
- **A value the wire cannot carry exactly is refused with a `TypeError`.** This
  covers a bigint wider than 64 bits, an invalid Date, a function, a symbol, an
  own `__proto__` key, and any object that is not a plain one: Map, Set,
  RegExp, a typed array other than `Uint8Array`, DataView, a class instance. A
  mutation or command that sends one rejects before anything is sent, and a
  command that returns one is rejected with `NON_SERIALIZABLE` after it ran.
  An on-demand live query whose `where` holds one goes to `error`.
  Before, a wide bigint arrived as another number and most of the others as
  `{}` or as bytes. Decoding a tagged value can no longer write to
  `Object.prototype`. The wire format is unchanged.

### Tests

- Known bugs are now pinned as expected failures (`it.fails`, tagged
  `bugbash <ID>`), so each fix flips its tests:
  - The single client cursor skips changes when the socket drops during a
    resubscribe round (F1): 30 reconnect-under-drop scenarios, 16 of them red.
  - Known limitations L1 (no incarnation epoch, ADR-0011) and L2 (mid-tick
    eviction, ADR-0009).
  - Refusals read as empty results (F5): 14 wire and app scenarios.
  - Dedup is scoped by txId alone (L3, ADR-0012 D4).
- Full-row live deltas for narrow and no-op updates (#28) are pinned as
  current behaviour.
- Real-path on-demand scenarios pin the ADR-0023 fixes that were only covered
  by fake transports: unload mid-snapshot, a below-floor reset across several
  subsets (bites at the 0.8 floor), `.offset()` windows, and late or
  overlaid pages.
- The abandoned-socket fetch test waits for the page to be held instead of
  sleeping 30 ms, which timed out under full-suite load.

### Documentation

- README gains a Known limitations section: DO SQLite can't bind `bigint`,
  and INTEGER values above 2^53 round on read (workerd#4195, #10). ADR-0001
  D17 is qualified to match.
- ADR-0012 D3 points to ADR-0014, which changed how `handleCall` sanitizes
  authorize errors.
- Two accepted limitations are now documented in the README and in dated ADR
  amendments. The server orders text by bytes, so a limited query ordered by
  a text column should set `stringSort: "lexical"` (ADR-0023). Dedup is keyed
  by `txId` alone, so inside one Durable Object a `txId` works like a
  password: a connection that presents another's `txId` gets its stored reply,
  and one that uses it first makes the owner's write answer `committed`
  without running (ADR-0012 D4).

## [0.7.1] — 2026-11-17

### Changed

- **The `@tanstack/db` peer range is `>=0.8.6 || >=1.0.0-rc.1`.** npm can
  now install this package beside the 1.0 release candidates, which is what
  `@tanstack/db@latest` and `@tanstack/react-db@latest` resolve to. Before,
  the install failed with `ERESOLVE`, because in semver a plain `>=0.8.6`
  matches no prerelease. The floor is unchanged (ADR-0028).

### Fixed

- **On `@tanstack/db` 1.0, a failed first connect fails `preload()` with its
  cause again.** 1.0 renamed the sync control `markError` to `fail`, and the
  adapter called only the old name, so the collection stayed `loading`
  forever. On 1.0 a failed collection recovers through `collection.reload()`.
  Before 1.0 an eager collection still recovers by itself once the transport
  reconnects (ADR-0028).
- **On `@tanstack/db` 1.0, `reload()` of an on-demand collection no longer
  keeps rows the server deleted.** A reload keeps the rows of the previous
  sync run, and nothing in the new run held them, so a row deleted while the
  socket was down stayed for good. The new run now starts with a truncate and
  reloads every live subset (ADR-0028).
- **A hydrated eager collection no longer ends up in `error` when its first
  dial fails.** It is ready at once with the hydrated rows, and the transport
  retries. The adapter reported the failed dial as a failed load, and nothing
  cleared that again, although the rows converged. The adapter now reports a
  failure only before a collection is first ready (ADR-0028).
- **Restarting an eager collection while a snapshot is arriving can no longer
  lose rows.** The collection reused one subscription id, so the rest of the
  old snapshot could be taken for the new one, and after a drop the rows
  already consumed were never sent again. Each sync run now subscribes under
  a fresh id (ADR-0028).
- **Correction to the 0.7.0 notes.** "A retried `preload()` recovers" a
  collection whose first connect failed is true for eager collections only,
  and only before 1.0. An on-demand collection that was not hydrated has no
  subscription yet, so the transport does not retry. Recover it with
  `cleanup()` then `preload()`, or with `reload()` on 1.0.

### Internal

- The `locked` CI leg and the root devDependency move to `@tanstack/db`
  1.0.0-rc.1.5, so PR CI runs the suite on 0.8.6 and on the release candidate
  (ADR-0028). Tests await a write through `tests/settled.ts`, which works on
  both.
- The weekly upstream job runs its tests, build and pack smoke test even when
  an earlier step fails. One failing step used to hide the others.
- The pack smoke test allowlists the DOM-only IndexedDB types in
  `@tanstack/db`'s own declarations (0.13 and newer), as it does for its
  local-storage types.

## [0.7.0] — 2026-09-25

### Added

- **SSR support (experimental, ADR-0011)** — built on TanStack DB's merged
  SSR API (`DbClient` `dehydrate()`/`hydrate()`, PR
  [#1564](https://github.com/TanStack/db/pull/1564), shipped in
  `@tanstack/db` 0.8.0).
  - **Server:** `readSyncSnapshot(req, request)` — one consistent
    `{rows, cursor}` read over the DO binding, no WebSocket. The required
    `request` runs through `parseAttachment`: one auth gate for the socket
    and the read path. The cursor is a durable high-water mark
    (`max(currentSeq, drainCursor)` — robust to retention pruning); `"0"`
    honestly means "no resume point". RPC rows normalize BLOB
    `ArrayBuffer → Uint8Array` for wire-codec parity (ADR-0017).
  - **Client:** `SsrSnapshotTransport` (read-only; per-request; swapped at
    the new structural `Transport<Api>` seam), syncMeta cursor round-trip
    (`{v, cursor, where-fingerprint}`; fail-loud-but-safe import/merge),
    `since` on the first sub, `seedCursor` (a late chunk regresses and
    replays via a forced reconnect), always-armed eager snapshot reconcile
    (authoritative set semantics — no flash-to-empty, no stranded deletes),
    on-demand transient catch-up with honest truncate for unresumable rows.
  - **Wire (additive):** `uptodate` gains optional `sub` (a catch-up's
    terminal is sub-scoped); the first `sub` may carry `since`.
- **New upstream contracts adopted:** `commit()` receipts
  (`SyncAppliedReceipt`, 0.8.5) — subset loads settle only once rows are
  visible; `markError` (0.8.2) — a failed first connect fails `preload()`
  loud with the cause instead of hanging (a retried `preload()` recovers);
  per-subset load failures reject that subset's promise (0.8.4);
  `withCollectionConfigFactory` (0.8.0) — `doCollectionOptions` configs work
  as `collectionOptions(id, …)` descriptors with fresh adapter state per
  `DbClient`.

### Changed

- **Peer dependency: `@tanstack/db >= 0.8.6`** (was `>= 0.6.0`). Breaking. The SSR
  hooks shipped in 0.8.0; 0.8.5 carries the `commit()`-receipt contract and
  descriptor reuse this adapter adopts; 0.8.6 is the first release whose
  module evaluation is Worker-safe (0.8.5 calls `crypto.getRandomValues()` at
  module scope, so a Worker rendering SSR fails to start). The range stays
  uncapped (ADR-0022). The 0.6-era API is otherwise unchanged: the full
  pre-lift suite passed on 0.8.5 without modification.
- The transport ignores STREAM frames from an abandoned socket
  (identity-guarded message dispatch): only the current socket speaks for the
  stream; dropped frames are re-covered by the resubscribe catch-up from the
  applied cursor. Mutation receipts (`committed`/`rejected`) still settle their
  waiters from a stale socket — they are not re-covered by any replay — but
  never advance the cursor. A `page` from a stale socket fails its fetch: the
  fresh socket's replay may already have deleted a row it carries (ADR-0023).
- **`WebSocketTransport.close()` is now revivable (ADR-0020).** A later
  `connect()` clears the intentional-close latch, restoring auto-reconnect and
  `onClosed` delivery on a reused transport. Previously `close()` was permanent
  across a `connect()`: a revived transport (connection pools reuse instances)
  silently lost both. Code that relied on `close()` being permanently terminal
  must not re-`connect()` the same instance.
- **The injectable `open` gains an optional `AbortSignal` (ADR-0020).**
  Additive and backward-compatible — existing openers compile and run
  unchanged — but a custom opener should honour it (close its socket, reject)
  so `close()` during an in-flight handshake frees a still-CONNECTING socket.
- **New export `ConnectionLostError` (ADR-0021, issue #39).** Settles an
  in-flight `mut`/`call` whose socket dropped unexpectedly before its receipt
  arrived, when no reconnect+replay can resolve the true outcome — catchable and
  `instanceof`-distinct from `MutationRejectedError`, `TransportClosedError`, and
  the generic confirmation timeout. The type is the contract: an app catches it
  to hold its optimistic overlay (the outcome is unknown) rather than roll back.
- Examples updated to `@tanstack/db` 0.9 / `@tanstack/react-db` 0.4, each bundling exactly one `@tanstack/db`; CI now typechecks, builds and boots every example (ADR-0024).
- **On-demand: a released query's rows leave the collection (ADR-0023).**
  Releasing a query releases its server subscription and removes the rows only
  it kept current, unless another loaded query still holds them. Before, they
  stayed with nothing keeping them current, so a row deleted meanwhile came back
  after a reload. A row with a pending optimistic write stays visible until the
  write settles. **Behaviour change:** code that read a released query's rows
  from the collection no longer finds them.

### Fixed

- **On-demand requests load exactly what they ask for (ADR-0023).** A subset was
  identified by its `where` alone, so two queries with one filter and different
  orders or limits shared the first one's bounded snapshot (the second showed
  the wrong rows), a growing window without an index never reached the Durable
  Object, and on `@tanstack/db` 0.9 the new tie, prefix and full-subset requests
  were answered with the first page, so windows stopped paging. Identical
  requests still share one load; a request that an existing subscription
  already keeps current is a one-off fetch.
- **On `@tanstack/db` 0.9, an ordered window no longer loses rows or stops paging
  (`examples/board`).** 0.9 requests the rows tied at a page boundary
  separately; each became a live server subscription (piling up against
  `maxSubsPerSocket`) whose move-out delete removed rows the window's own
  subscription still held, so a new row inserted at the top of the window was
  lost once its write was confirmed. Tie requests are now one-off fetches.
- **A row another loaded query still holds is no longer deleted by a
  neighbour's move-out.** Every subscription gets a delete for a changed row it
  does not match; the adapter applied it even when another subscription still
  matched the row. A row now leaves only when no subscription holds it.
- **A refused on-demand subscription no longer truncates the collection.** An
  unsupported predicate, the per-socket subscription cap or an unknown
  collection wiped every other loaded subset on 0.8, and on 0.9 looped: the
  truncate replay re-subscribed the refused predicate hundreds of times a
  second. A refusal now settles only its own load.
- **A reload no longer receives a released subscription's in-flight snapshot.**
  Subscription ids were reused per filter; each subscription now gets a fresh id.
- **Cleaning up an on-demand collection no longer closes a shared transport.** It
  unsubscribes what it owns, and other collections on the transport keep
  receiving changes (0.9.1's GC reclaim runs cleanup more often). **Behaviour
  change:** the transport is the caller's; close it with `transport.close()`
  when you are done with it.
- **A subscription that drops before its first snapshot now loads.** On
  reconnect the transport resubscribed it from the shared cursor, so the Durable
  Object answered a catch-up: its rows never arrived and its load never settled
  (eager or on-demand, once another subscription had advanced the cursor). It
  now restarts from a snapshot, undoing what a partial first snapshot
  delivered. An SSR hydration catch-up interrupted the same way resumes from its
  own dehydrated cursor.
- `unloadSubset` is idempotent and never throws, and a page whose request was
  aborted installs nothing (`@tanstack/db` 0.9 subset contracts).
- `#send` no longer throws an uncaught `Can't call send() after close()` when a
  client subscribes then closes before the snapshot finishes streaming (normal
  churn: dispose, navigate-away, StrictMode teardown, forced reconnect). The
  server now skips sends on a non-`OPEN` socket and treats a post-close send as
  a benign no-op — the socket's `webSocketClose` already tore down its subs.
  Covers the `Broadcaster` egress path too (it routes through the same `#send`).
  Outbound-only; no state impact, no behavior change for OPEN sockets (issue #40).
- **`connect()` never resolves disconnected (ADR-0020, issue #37).** The
  close-epoch discard previously `return`ed, resolving `connect()` with no
  socket adopted; the awaiting `subscribe`/`sendMut`/`fetch` then sent on a
  null socket and threw, floating an unhandled rejection and leaving the
  collection silently empty. `connect()` now re-dials a revived transport or
  rejects the new typed `TransportClosedError`; a racing `subscribe` either
  lands its frame on the next connection or rejects typed (routed to
  `markError`, so `preload()` fails loud and recovers on retry).
- **`close()` can abort a socket whose `open()` is still in flight (ADR-0020,
  issue #38).** Previously `close()` disposed through `this.ws`, which is
  `null` during the handshake, so a slow or never-completing handshake leaked a
  CONNECTING socket forever. `close()` now aborts the in-flight `open()` via the
  `AbortSignal`; the default browser opener honours it, and the close-epoch
  discard remains the backstop for signal-ignoring openers.
- `unsubscribe` during an in-flight `subscribe`'s connect no longer sends the
  sub after the socket opens — previously the server persisted a ghost
  subscription (ADR-0019) with no local consumer until the socket dropped.
  Pre-existing; surfaced by the SSR lift's adversary review.
- **An in-flight `mut`/`call` is no longer abandoned to its generic timeout when
  the socket drops unexpectedly (ADR-0021, issue #39).** Server-side, the durable
  commit + broadcast run *before* the `committed` send, so a drop in that window
  used to time out and roll back a write that had already succeeded. Now, on an
  unexpected drop with subscriptions active, the transport HOLDS each in-flight
  `mut`/`call` and REPLAYS it on reconnect; the server's dedup table answers the
  replayed `txId` with its true recorded outcome — a committed write resolves
  `committed` (never a timeout rollback) within the dedup window, a rejected one
  rejects with its real `MutationRejectedError`. Where no reconnect can resolve it
  (a terminal 4xxx close, or no active subscriptions), or the replay does not
  answer within `timeoutMs` of the drop, the mutation settles promptly with the
  new typed `ConnectionLostError` instead of the generic timeout. Timeout
  semantics for a socket that stays open are unchanged.
- **Docs audit against `@tanstack/db` 0.9 / `@tanstack/react-db` 0.4.** Every
  README and recipe snippet now typechecks. The zod recipe imported `defineSync`
  from `tanstack-durable-object-sync/server`, a subpath the package does not
  export; it now imports from the package root. Corrected claims: an `authorize`
  throw surfaces its reason without the `VALIDATION` code (only schema failures
  carry it); without a range index an on-demand window can't page lazily;
  on-demand pages can include every row tied at the boundary, and an unlimited
  query loads every matching row; the static `where` filter is eager-mode only;
  `HydrationBoundary` needs a `DbProvider`; and the mixin also adds the public
  `readSyncSnapshot`.
- Shipped source maps now resolve: the package includes `src/`, which every
  `.js.map`/`.d.ts.map` references, so go-to-definition lands on the source
  instead of a missing file.
- **A `mut` op with an empty key (`""`) is now rejected (ADR-0025).** The pk is
  client-supplied TEXT, so `""` is never a real row identity. ADR-0014 said the
  wire layer already refused it, but it did not. The server now answers with
  `rejected` (`code: "VALIDATION"`) before authorize or any row write, so the client
  gets a prompt `MutationRejectedError` and rolls back. **Behaviour change:** a
  write that used `""` as a pk used to be accepted and is now refused.
- **A replayed `mut` is no longer rejected by a lowered op limit (ADR-0025
  amendment).** `maxOpsPerMutation` was checked before the dedup lookup. If the
  limit was lowered (for example, by a deploy) while a hold-and-replay
  (ADR-0021) was pending, the replayed frame got `LIMIT_EXCEEDED` and the client
  rolled back a write that had committed. The check now runs after the lookup,
  so a resent `mut` gets its stored outcome while that receipt is retained.
- **A `mut`/`call` replayed while the original is still running no longer runs
  twice (ADR-0025 amendment).** `authorize`, and a command's `execute`, can
  await I/O, and a second frame for the same `txId` could slip in and run its
  own attempt. Under ADR-0021's hold-and-replay (the socket drops mid-authorize,
  the client replays on reconnect), the replayed mutation failed on its own pk
  and the client rolled back a write that had committed. A replayed command ran
  its side effect a second time. A duplicate now waits for the running attempt
  and replays its outcome. A replayed `committed` also flushes the socket's
  pending deltas first, so it can't overtake a buffered delta (ADR-0002 C1).

### Internal

- CI tests both ends of the `@tanstack/db` peer range (ADR-0022): a `locked`
  leg (the lockfile's version; the devDependency moves to `^0.9.2`) and a
  `floor` leg that installs the version derived from `peerDependencies`.
- A pack smoke test (`npm run smoke:pack`, run in CI) installs the packed
  tarball into a throwaway consumer at the floor and locked versions, checks
  the tarball ships everything its manifest and source maps reference,
  type-checks the shipped declarations with `skipLibCheck` off, and boots a
  consumer Worker in workerd that renders SSR from a Durable Object.
- A weekly (and manually dispatchable) workflow runs the suite and the pack
  smoke test against `@tanstack/db@latest`.

## [0.6.0] — 2026-07-27

### Added

- **Typed oversize-frame handling (ADR-0018; part of
  [#28](https://github.com/grrowl/tanstack-durable-object-sync/issues/28)).**
  An oversize client mutation used to be dropped silently server-side
  (ADR-0012's `maxFrameBytes` guard), surfacing only as a confirmation
  timeout — and in production Cloudflare's ~1 MiB edge cap on inbound
  WebSocket messages means the frame may never reach the DO at all. The
  transport now guards **before sending**: a `mut`/`call` whose encoded size
  exceeds the 1 MiB edge cap rejects immediately with
  `MutationRejectedError` (code `"FRAME_TOO_LARGE"`), so the optimistic
  overlay rolls back promptly. The server's silent drop stays as defense in
  depth. Outbound gains a warn-only fixed 1 MiB threshold: a larger encoded
  frame logs a `console.warn` with size and collection but is still sent
  whole — column projection (#28a) remains the real fix for oversized
  full-row re-sends. The limits are infrastructure facts (Cloudflare's edge
  cap), not application preferences, so they are constants, not options.

- **Transport reconnect policy (ADR-0016; fixes #25, #26).** One option,
  `reconnectDelay?: number | ((attempt, closeCode?, closeReason?) => number | null)`
  (`null` = stop), replaces `reconnectDelayMs` (**breaking**, pre-1.0: a
  number keeps the old meaning — the default policy's base delay). The
  default (`defaultReconnectDelay`) replaces the fixed interval with capped
  exponential backoff + full jitter (base 250 ms; cap 30 s; attempt counter
  resets on a successful open) and treats application close codes 4000-4999
  as terminal, so an accept-then-close auth rejection (e.g. 4403) no longer
  retries forever. A terminal stop surfaces through the new
  `onClosed(code, reason)` hook, making auth closes distinguishable from
  transient drops.
- **Cohosting docs moved to `recipes/cohosting.md` and re-grounded.** The
  README's cohosting section shrinks to the pitch, the code sample, and a
  pointer; the recipe carries the rules, an honest account of what is verified
  and how (CI fake-host tests vs. source audit at pinned versions vs. the
  untested wake restore), and a reframed `@cloudflare/actors` story. Verified
  against `@cloudflare/actors@0.0.1-beta.6`: the `Actor` class hibernates fine
  on its own but won't cohost out of the box (its `Sockets` helper takes over
  socket connections completely and `Actor` claims the DO-wide auto-response
  slot), while the Actors helpers (`Alarms`, `Storage`) compose cleanly with
  sync over a plain `DurableObject` base — which Actors' own examples document.
  Supersedes the 0.5.0 "host defect" phrasing.

### Fixed

- **Subscriptions survive hibernation wake (ADR-0019; field report against
  0.5.1).** Hibernatable sockets survive a DO eviction by design, but the
  subscription registry was instance memory: a wake restored the socket set
  and nothing else, so an idle client's live queries went silently dead on a
  still-open socket — its own mutations still confirmed while deltas fanned
  out to nobody, and the client's only re-subscribe trigger (the close path)
  never fired. Subscriptions are now written through to a durable
  `_sync_subs` table keyed by a per-socket id tag stamped at accept, and
  restored onto surviving sockets during `registerSync` on every wake —
  before anything can dispatch or drain. No wire or client change: an
  unmodified 0.5.1 client against a fixed server recovers fully. Orphaned
  rows (a socket that dies without `webSocketClose`) are swept during the
  existing compaction housekeeping; no idle timers (ADR-0006 invariant
  intact). Pinned by `tests/hibernation.test.ts` under **real evictions**
  (`evictDurableObject`, unlocked by the vitest 4 migration — the
  eviction-based wake test issue #29 asked for), in five shapes: eviction
  after successful broadcasts, eviction before the first-ever broadcast,
  eviction of a cohosted base (tagged-restore branch, host socket untouched),
  a restored sub whose collection left the schema (reconciled: `reset` +
  row dropped, healthy subs untouched), and a restored predicate that no
  longer compiles (socket closed with a non-terminal code so reconnect
  re-subscribes — a `reset` would strand the query, adversarial review).
  Sockets accepted by a **pre-fix** build that survive an in-place upgrade
  carry no id tag and keep the old behavior (dead until reconnect) — a
  one-release sharp edge, documented in ADR-0019.
- **Rejection `code` now survives tx-dedup replay (#21).** The dedup record
  persisted only the rejection message, so a client retrying the same `txId`
  got the reason with no machine-readable `code` — breaking code-based error
  handling on exactly the retry path it exists for. `_sync_seen_tx` gains an
  `error_code` column (added in place on wake for already-deployed DOs), and
  the replayed `rejected` frame is now shaped identically to the original:
  `{ code, message }` when a code was recorded, `{ message }` otherwise.
- **BLOB columns no longer corrupt to `{}` over the wire (ADR-0017,
  [#27](https://github.com/grrowl/tanstack-durable-object-sync/issues/27)).**
  workerd's `SqlStorage` returns BLOB values as bare `ArrayBuffer`, which the
  msgpack encoder fell through to `encodeMap` on (and the JSON debug codec
  stringified as `{}`) — clients silently received an empty object, for
  snapshots and deltas alike. Both codecs now normalize `ArrayBuffer` at
  emission, so BLOB columns arrive on the client as a `Uint8Array` with the
  exact bytes.

## [0.5.1] — 2026-07-03

### Fixed

- **`registerSync` now rejects tables with no usable internal `rowid` (ADR-0015).**
  The cold-snapshot/fetch reader defaults to `ORDER BY rowid` when the client
  sends no `orderBy`. A `WITHOUT ROWID` table has no rowid, so that read threw
  `no such column: rowid` and hung the subscriber; a table with a declared
  `rowid` column shadows the internal one, so the read would silently sort by
  that arbitrary column. `assertSyncCompatible` now rejects both loudly at
  `registerSync`, alongside the existing `INTEGER PRIMARY KEY` guard. Ordinary
  rowid tables (the documented `id TEXT PRIMARY KEY` pattern) are unaffected.
- **`SyncMixin`'s declared `webSocketClose`/`webSocketError` now match their
  implementation.** Both were typed as returning `Promise<void>` while the
  mixin's overrides return `void` synchronously (there is nothing to await —
  both just drop bookkeeping for the closed socket). Retyped to
  `void | Promise<void>`, mirroring `@cloudflare/workers-types`'s own
  `DurableObject` interface. `webSocketMessage` is genuinely `async` and is
  unaffected. Cosmetic: no runtime behavior changed, only the emitted `.d.ts`.

## [0.5.0] — 2026-07-02

### Added

- **`Syncable(Base)` mixin — cohost sync on any Durable Object base (ADR-0015).**
  The sync machinery is now a curried mixin factory,
  `Syncable<Env, TUser>()(Base)`, so one DO can be both its framework's host (the
  Agents SDK `Agent`, `@cloudflare/think`'s `Think`, a bare `DurableObject`) and a
  tddc sync source — no dedicated sync DO, no mirror write. Exposed from the root
  and a `./server/mixin` subpath. Sync sockets carry a reserved tag and a plain
  attachment and claim only the `/_sync` path; all other traffic delegates to the
  host base, so the two protocols never cross (proof: partyserver's `__pk`
  filtering). `Actor` (`@cloudflare/actors`) is documented as unsupported because
  its `Sockets` helper adopts foreign sockets on wake. See the README "Cohosting"
  section.

- **Optional Standard Schema validation (ADR-0014).** A collection's
  `insert.schema` (the row schema, which also infers the collection's Row) and
  `update.schema` (a partial patch schema), and a command's schema, are checked
  at runtime and rejected loudly on failure. Any `~standard` library works (zod,
  valibot, arktype) and the framework adds no validator dependency. It is a gate,
  not a parser: the original value flows to handlers, so schemas must not rely on
  transforms, defaults, or coercion. See
  `recipes/zod-standard-schema-collections.md`.

### Changed

- **`SyncDurableObject` is now `Syncable()(DurableObject)`** — zero API change.
  All existing `extends SyncDurableObject<Env, Claims>` code, including
  `this.sql`, `this.registerSync`, `this.runSyncedWrite`, and an overridable
  `parseAttachment`, keeps compiling and behaving identically to 0.4.0 (the two
  DO-global side effects — `ping/pong` auto-response and `PRAGMA
  case_sensitive_like = ON` — stay ON for this base; they default OFF over any
  other base, opt in with `this.sync.configure`). The internal `sql` getter was
  removed from the mixin because it shadowed the host's `sql` tagged-template
  method; reach `this.ctx.storage.sql` directly on a non-`DurableObject` base.

- **Rejection reasons are surfaced uniformly for mutations and commands (revises
  ADR-0012 D3).** An `authorize` throw or a schema validation failure now reaches
  the client with its reason (validation failures carry a `VALIDATION` code);
  only `execute` errors stay sanitized. Previously a command's `authorize` error
  was sanitized like its `execute`, unlike a mutation's.

## [0.4.0] — 2026-07-01

### Changed

- **Authoring is now an object schema, not a builder (ADR-0014).**
  `new SyncRegistry().defineCollection().defineMutation().defineCommand()` is
  replaced by `defineSync<User, Env>()`, which binds identity/env once and
  returns `{ collection, command, schema }`. Mutations are a **closed
  insert/update/delete trio** co-located on the collection (mirroring
  `@tanstack/db`'s `onInsert/onUpdate/onDelete` — a custom mutation type is now
  structurally unrepresentable), superseding ADR-0001 D11 and absorbing
  ADR-0010's row manifest: the row type lives on the collection
  (`sync.collection<Message>({ pk })`) instead of a third `SyncRegistry`
  generic. The DO registers the schema value with `this.registerSync(schema)`.
  Breaking, no compat shim.

### Added

- **Typed commands, end to end (ADR-0014).** `export type Api = typeof schema`
  is the whole client contract: `new WebSocketTransport<Api>()` exposes a typed
  `transport.call.<command>(args)` proxy plus a typed low-level
  `sendCall(name, args)` (txId generated internally via `crypto.randomUUID()`),
  and `doCollectionOptions<Api, "table">({ … })` infers the row type from the
  schema — one source of truth across server and client.
- **`examples/multi-do`** — a two-Durable-Object example: one transport per DO, a
  React `SyncProvider`/`useSync` keyed by DO so command namespaces never
  collide, and a client-side cross-DO feed.

## [0.3.3] — 2026-06-13

### Fixed

- **A filtered subscription's membership no longer depends on which path
  decided it (ADR-0013).** The SQL snapshot and the JS delta/catch-up evaluators
  disagreed on two operators, so two clients could see different rows for the
  same `where` depending on connection timing:
  - **`ne` crashed the delta path and hung the client.** The SQL floor accepted
    `ne` but `@tanstack/db`'s evaluator has no `ne` (not-equal is `not(eq(...))`);
    its compile error escaped `handleSub` uncaught, so no `reset` was sent. `ne`
    is now off the floor and rejected with `reset` like any unsupported operator,
    and a defensive guard turns any predicate-compile failure into a `reset`
    rather than a hang. Use `not(eq(...))` for not-equal (unchanged for real
    clients).
  - **`like` was case-insensitive in the snapshot but case-sensitive in deltas.**
    The DO now sets `PRAGMA case_sensitive_like = ON`, making SQLite `LIKE` match
    `@tanstack/db`'s case-sensitive `like` on every path. (#17)

### Changed

- **Operator floor for server-side filtering dropped `ne`** — it is now
  `eq, gt, gte, lt, lte, like, in, and, or, not`, exactly the set the SQL and JS
  evaluators agree on row-for-row. `like` is now case-sensitive. (#17)

## [0.3.2] — 2026-06-13

### Added

- **Wire-input hardening at the server boundary (ADR-0012).** Frame-shape
  guards drop malformed frames — the socket survives and answers the next
  valid frame — and inbound limits bound frame size and per-connection
  subscription count. (#15)

### Fixed

- **A failed initial connect no longer wedges the client transport.** A
  WebSocket that never `open()`s fires no `close` event, so the auto-reconnect
  couldn't run and the cached rejected `connectPromise` wedged the transport
  permanently — every later `connect()` returned the same rejection. On a
  failed open the transport now clears the promise and re-arms the reconnect
  while subscriptions are live. (#12)

### Changed

- **Reconnect catch-up no longer issues an N+1.** Delta hydration batches
  keyed reads in chunks (≤64) and the per-table changelog read uses the
  `(tbl, seq)` composite index, so a 500-key catch-up issues ~8 queries
  instead of 500. Behavior is unchanged. (#14)

### Security

- **Mutation `execute` errors are sanitized.** A failed `execute` now returns a
  generic "mutation failed" rather than leaking SQLite/internal detail to the
  client; authorize errors still pass through. (#15)

### Internal

- Server error-path and wire-level test coverage expanded (#11); dead
  `snapshotAll` removed and CDC trigger DDL identifiers quoted (#13).

## [0.3.1] — 2026-06-11

### Fixed

- **Catch-up reinsert no longer wedges the client.** A key deleted-and-
  reinserted while a client was away arrives in the catch-up as op=`insert`
  for a key the client still holds; TanStack's sync write throws
  `DuplicateKeySyncError` on that, aborting the whole catch-up transaction.
  The adapter now applies a held-key insert as the upsert it semantically is
  (the move-in update-upsert contract, ADR-0002 C4).
- **Cursor barrier (C1′).** A snapshot or catch-up served on a socket
  with still-buffered coalesced deltas could advance the client's cursor past
  an undelivered write (multi-collection reconnect; drop before the tick lost
  the write). The server now flushes the socket's pending deltas before any
  synchronous cursor-advancing emission — ADR-0002 C1 generalized from
  `committed` to all cursor boundaries.
- **Reconnect window no longer kills subscriptions.** The `reconnecting` flag
  was set inside the reconnect timer, so a mutation fired within the reconnect
  delay of a drop established the fresh socket before the timer ran — with no
  resubscribe, leaving every subscription silently dead on the new socket (and
  the late timer wedged the flag). The flag is now set when the reconnect is
  scheduled, so whichever connect wins — timer- or demand-driven — resubscribes
  from the cursor.

## [0.3.0] — 2026-06-09

### Added

- **Typed mutations** (ADR-0010). `SyncRegistry` takes a third generic — a
  collection-row manifest — so handlers are fully typed without casts:
  `new SyncRegistry<TUser, Env, { messages: Message }>()` types `pk` (must be a
  column) and each handler's `op.cols` per op (`insert`→`Message`,
  `update`→`Partial<Message>`, `delete`→none). Purely type-level; the untyped
  two-generic form still works (`op.cols` falls back to `unknown`).
- **Changelog time-based retention** (ADR-0009). A new `changelogRetentionMs`
  knob (default 2 days) prunes `_sync_changes` rows older than the window, so the
  log is bounded by age, not just key-cardinality. A client reconnecting from
  beyond the surviving floor now receives a `reset` + full snapshot instead of an
  incremental delta. Set `changelogRetentionMs: null` to disable retention
  (compaction-only, the prior behavior).

### Changed

- **Renamed `Registry` → `SyncRegistry`.** Breaking, no compat shim. The old
  name was too generic and clashy; the public surface is uniformly `Sync*`
  (`SyncDurableObject`, `runSyncedWrite`, `registerSync`). Update your import and
  `new SyncRegistry(...)`.
- `registerSync` now reconciles CDC triggers to the registry instead of only
  adding them: triggers for a collection you've removed from the registry are
  dropped on the next `registerSync`, so an orphaned table stops firing capture
  triggers into `_sync_changes`. Trigger reap only — existing change rows are
  left untouched. (ADR-0008)

## [0.2.0] — 2026-05-31

### Changed

- **Author-owned schema; `registerSync` wires the sync.** Breaking. Collection
  definitions are now `{ table, pk }` — `ddl` is removed. You create your tables
  yourself (raw DDL, Drizzle, any migrator), then call `this.registerSync(registry)`
  — typically in your constructor's `blockConcurrencyWhile`, after migrating. It
  validates each table (one `PRAGMA`: the pk is a sole `TEXT` client key — D9) and
  installs the CDC triggers. Lazy `initRegistry`-on-`fetch` is gone; schema exists
  before the first event. Forget the call → `this.registry` throws loud. This also
  retires `runSyncedWrite`'s "caller ensures init" caveat. See
  [ADR-0007](docs/adr/0007-author-owned-schema-register-sync.md).

- **The cursor `fetch` frame now mirrors `@tanstack/db`'s `LoadSubsetOptions`.**
  Breaking wire change (client and server ship together). The frame carries a
  base `where` plus a raw `cursor: { whereFrom, whereCurrent }` — TanStack's own
  `CursorExpressions` names and semantics (the cursor expressions exclude the
  base `where`) — replacing the previous private `where`/`ties` fields that
  combined the predicates client-side. The server now composes `base AND
  whereCurrent` (ties, unbounded) and `base AND whereFrom` (next page, bounded by
  `limit`). Behaviour is unchanged (identical compiled SQL); the win is
  traceability to upstream. A malformed cursor (a missing half) is now rejected
  loudly instead of degrading to an unbounded scan. See
  [ADR-0005](docs/adr/0005-fetch-frame-mirrors-loadsubsetoptions.md).

- **Collection pk validation accepts TEXT *affinity*, not the literal `"TEXT"`.**
  `registerSync` now admits any TEXT-affinity pk (`TEXT`, `VARCHAR`, `CHAR`,
  `NVARCHAR`, …) so ORM/migrator-generated DDL composes; `INTEGER` (rowid alias)
  and other non-TEXT affinities are still rejected loudly (they'd break optimistic
  id parity). Part of ADR-0007.

### Added

- **`runSyncedWrite(fn)`** — a `protected` `SyncDurableObject` primitive for
  **server-originated writes** (an agent inserting a row, a webhook, a cron/
  `alarm` job, an admin edit, a bulk seed): apply a raw synchronous SQL closure
  in a transaction, then broadcast the resulting CDC to connected clients.
  Outside the client mutation flow — no `txId`, no receipt, no dedup (idempotency
  rides the collection's mandated stable keys).
  See [ADR-0006](docs/adr/0006-server-originated-writes.md).
- **`examples/board`** — an at-scale stress example: 5,000 tasks on one DO,
  bounded window load, `useLiveInfiniteQuery` cursor scroll-back, and a mutable
  order key (`updated_at`) so voting/starring bumps a task to the top (move-in
  via the always-emit upsert). A server-side firehose makes the deferred
  bounded-window-under-churn limitation visible: `loaded` climbs past `window`.
- A real-tie integration test (unbounded boundary ties + limited next page + base
  predicate composed into both halves) covering the cursor `fetch` against the DO.
- A move-in integration test: a cold row bumped server-side arrives via the
  no-`where` live sub and upserts into the collection (ADR-0002 C4).

## [0.1.0] — 2026-05-30

### Added

- **`afterCommit` post-commit hook + `env` in handler context.** Mutations gain
  an optional `afterCommit(ctx)` that runs fire-and-forget via `waitUntil` after
  the commit and receipt — the sanctioned home for external side effects a
  synchronous `execute` can't do (delete an R2 object, enqueue a job). It's
  isolated (a throw is logged, never affects the committed mutation) and owns its
  own idempotency. Handler contexts (`authorize`/`execute`/`afterCommit` and
  command `execute`) now receive the DO's `env`, typed via a new `Env` generic on
  `Registry` that defaults to `unknown` (existing `Registry<TUser>` unchanged).
  See [ADR-0004](docs/adr/0004-after-commit-hook.md).
- **Bounded initial load for on-demand windows.** A live query's `orderBy` and
  `limit` are forwarded to the server so the initial snapshot is the bounded
  window (e.g. the most recent N rows) rather than the whole `where` subset. The
  live subscription's predicate stays the `where` clause, so entering rows are
  still delivered.
- **Cursor load-more (scroll-back).** Extending a windowed query past its first
  page issues one one-shot paginated `fetch` (new `fetch`/`page` wire frames)
  carrying both halves of the cursor double-read — boundary ties (`ties`,
  unbounded) and the next page (`where`, bounded by `limit`), each combined with
  the base `where`. The server reads both at a single `seq` (atomic), and no new
  live subscription is taken — the window's deltas already flow over the existing
  `where` sub. See [ADR-0003](docs/adr/0003-atomic-cursor-fetch.md).

### Fixed

- **Cursor load-more no longer resurrects a concurrently-deleted row.** The
  earlier two-frame double request read the ties at one `seq` but applied them
  after a deferred merge; a live delete landing in between let the stale tie
  re-insert the deleted row, with no future delta to correct it. The double-read
  is now one atomic `fetch`, so the page applies in stream order before any later
  delta. See [ADR-0003](docs/adr/0003-atomic-cursor-fetch.md).
- **Cursor load-more no longer throws on overlapping boundary rows.** Page rows
  are written insert-if-absent, so a boundary tie already in the window (or a row
  a concurrent live delta already refreshed) is skipped rather than re-inserted —
  which would otherwise throw `DuplicateKeySyncError` and abort the open sync
  transaction. The live `where` subscription stays the source of truth for rows
  currently in the collection.
- **Rejected subscriptions no longer hang `preload()`.** A `reset` with no
  `snap-end` (the server's response to an unsupported predicate or unknown
  collection) now resolves the subset's load promise instead of leaving the live
  query waiting indefinitely.
- **On-demand `orderBy` IR shape.** `orderBy` clauses from real live queries
  (`{ expression, compareOptions }`) were not recognised by the SQL compiler, so
  server-side ordering was silently dropped and the wrong rows were returned for
  a bounded window. The compiler now accepts the live-query clause shape.

## [0.0.1]

Initial release — sync a [TanStack DB](https://tanstack.com/db) collection to a
[Cloudflare Durable Object](https://developers.cloudflare.com/durable-objects/)
over a single WebSocket. Server-authoritative, single-writer, no CRDTs.

### Added

- **Single-ordered-stream sync.** Change-data-capture via SQLite triggers into
  one per-DO change log; one monotonic `seq` cursor drives live deltas,
  reconnect catch-up, and write confirmation. The client tracks a single
  `appliedSeq` — no second acknowledgement channel.
- **Optimistic mutations** with single-stream confirmation (`awaitSeq`):
  `mut` (atomic row transactions) and `call` (named commands), exactly-once via
  `txId` dedup. Mutation `execute` runs inside `transactionSync`; `authorize`
  runs before it.
- **Client-supplied keys** enforced at `defineCollection` (ULID/UUIDv7); the
  optimistic id equals the confirmed id.
- **Filtered subscriptions.** A `where` predicate (a `@tanstack/db`
  `BasicExpression`) is evaluated server-side with `@tanstack/db`'s own
  compiler, so operators match the client exactly; move-in/move-out handled
  without a before-image. Client-side write-outside-filter preflight
  (`WriteOutsideSubError`).
- **Subset shaping** — `where`/`orderBy`/`limit`/`offset` lowered into SQLite
  (operator floor: eq, ne, gt, gte, lt, lte, like, in, and, or, not);
  un-lowerable predicates are rejected, never silently full-scanned.
- **On-demand subsets** (`syncMode: 'on-demand'`) — load only the subsets your
  live-query `where` clauses request; each distinct `where` is one refcounted
  server subscription, released on the last unload. Writes outside every loaded
  subset are confirmed without stranding an optimistic row.
- **Egress coalescer** — per-`(sub, key)` last-write-wins on a tunable tick,
  collapsing high-rate writes (e.g. streaming tokens) to one delta per tick;
  hibernation-native (no timer when idle).
- **Reconnect catch-up** — auto-reconnect resubscribes from the applied cursor;
  the server serves a windowed delta or, past the retention floor, a reset +
  snapshot.
- **Compaction-defined retention** — opportunistic (every N writes, off the
  response path via `waitUntil`; no idle-DO wakeups): the change log collapses
  to latest-op-per-key, with independent time-based dedup GC.
- **Multiplexing** — many collections on one DO share a single WebSocket.
- **Client IVM** — live queries (joins, filters, aggregates) run client-side
  via `@tanstack/db`; the DO stores and emits, never runs IVM.
- **Binary wire** — MessagePack frame codec (JSON debug fallback) + a tagged
  value codec preserving bigint/Date/NaN/±Infinity/-0/undefined/Uint8Array.
- **Hibernating WebSockets** — `acceptWebSocket` + auto-response ping/pong;
  per-socket identity via `serializeAttachment`.
- **Examples** — `examples/chat` (eager, multi-tab live sync) and
  `examples/on-demand` (on-demand subsets), both verified in a real browser.

### Deferred (post-1.0)

- Windowed pagination (`orderBy`/`limit`/cursor double-request with
  server-side window maintenance under churn).
- `isWhereSubset` containment dedup of overlapping subsets.

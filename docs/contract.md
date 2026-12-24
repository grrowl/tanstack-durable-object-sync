# The contract

This is what `tanstack-durable-object-sync` 1.0 has made true. It is written as the finished state. Each
line is a promise to a developer who uses the documented API, and each line has a test that fails when
the promise is broken. Where the code and this page disagree, one of them is a bug.

The ADRs in `docs/adr/` are the history of how we got here. This page is the source of truth.

## Words

- **Object**: one Durable Object and its SQLite database.
- **Log**: the object's ordered list of changes. A log has an id, made once when its storage is made.
- **Subscription**: one live read of one collection, with an optional filter.
- **Token**: a subscription's place in a log, `{ logId, seq }`. A subscription with no token has no proven
  rows yet, even if it shows rows from a server render.
- **Hello**: the first exchange on every socket. The client names its protocol version; the server answers
  with its version, its log id, and whether it answers pings. Nothing else is sent before it.

## Reads

1. Every read has ended: with its rows, with an error, or by release from its owner. No read has waited
   without a time limit, on the socket or in a server render. For a catch-up, and for the next rows of
   a list that already shows some, the limit has counted only time with a connection open. A first
   result has had its limit on the clock.
2. An unbounded subscription whose snapshot or catch-up completed has held its matching rows, as of its
   token, and no others. A limited query has shown its window. Rows were applied in one step, or not at all.
3. Every change to a synced table has been logged, whatever statement made it (insert, update, delete, a
   changed key), and its latest state has reached every live subscription it matches, as a full row.
   A row that a replace took away has been logged where recursive triggers are on: by default on a plain
   Durable Object, and as an option over another host. Steps in between may have been skipped. A change
   the collection could not apply has ended its live feed with an error.
4. A subscription that resumed has converged to the object from its own token. What another subscription,
   a page, or a write receipt received has never counted for it.
5. A subscription whose token could not prove its rows (another log id, a position past the head, a
   position the log no longer reaches back to) has been given a fresh snapshot that replaced its rows, and
   the queries mounted on it have loaded again.
6. A read the server could not serve has been answered with an error that names the request. An empty
   successful page has had no rows in that page.
7. A stream that may have lost a frame has been closed, and so has a socket that stopped answering, where
   the server answers pings. The client has reconnected and resumed, or has ended with an error.

## Writes

8. A mutation has applied wholly or not at all, and its receipt was stored with it. The changes it made
   to the writer's own subscriptions were sent before its receipt.
9. A row's id has been chosen by the client, so the optimistic row and the confirmed row are the same row.
10. A write has run at most once for its `txId` in one log, for as long as its receipt is kept
    (`dedupRetentionMs`, one hour by default). A write that was in flight when the socket
    dropped was sent again on the next socket to the same log and settled once. A write whose outcome
    could not be known (the log changed, the object restarted in the middle of a command, no receipt
    came in time, or the transport ended) has ended with an error that says so, and has not run again.
11. Whatever a command wrote before it returned or threw has reached clients. A command is not
    all-or-nothing; a mutation is. Effects outside the object are the command author's to make safe.
12. A write made outside a handler through `runSyncedWrite` has reached clients like any other.

## Connection

13. No read or write has preceded agreement on the protocol version. A version mismatch has ended the
    transport with an error. A missing hello has timed out.
14. An unexpected drop has been retried with backoff while any read or write was pending. An online event
    has ended a pending backoff. A write made with no connection has been sent on the first socket that
    opened within its time limit. A denial from the server, or `close()`, has ended the transport for good.
    When a transport ended, every pending read and write settled with an error.
15. Idle sync has kept no timer running in the object, and a ping has not woken it.

## Server render

16. A rendered page has shown rows the object held during the render, each read authorized like a socket
    would be. The browser has then taken its own fresh snapshot (eager) or loaded its mounted queries
    (on-demand). No sync position has crossed. The app has sent the page's state with a serializer that
    gives back the same rows.

## Who can see what

17. Reads have been authorized at the WebSocket upgrade and at each render read, for the whole object.
    Everyone connected to an object can read all of its synced tables.
18. This one is the app's duty. The app has created a new client and transport per user and object, a new
    client per render request, and has kept private pages out of shared caches.

## Values and queries

19. A value on the wire has been null, a boolean, a number, a string, a bigint of up to 64 bits, a valid
    Date, bytes, or an array or plain object of those. It has arrived as it was sent, except that
    `undefined` arrives as null, -0 as 0, and bytes always as a `Uint8Array`. Anything else was refused
    when it was sent.
20. The server has filtered and sorted only what it reads exactly as the client does. For anything else
    the adapter has asked for a wider set and the client has filtered, or the read was refused with an
    error. The object has never joined.

## Not promised

- Integers beyond 2^53, positive or negative, in SQLite columns (workerd).
- Changes that ALTER TABLE makes to existing rows. Touch the rows with a synced update after it.
- Transactions across objects, per-row read rules, server-assigned ids.
- Columns that mix kinds. A column the server sorts by or compares with `gt`, `gte`, `lt` or `lte`
  holds one kind of value besides NULL, and is compared with that kind. A `STRICT` table ensures it.
- Text order other than by UTF-8 bytes. It differs from JavaScript only for text that mixes characters
  above U+FFFF (most emoji) with characters from U+E000 to U+FFFF. A limited or ranged query on such
  text can show another window. Sort locally over the whole subset when that matters.
- A NUL character inside text matched by `like`.
- Column-level patches. Full rows are sent.
- Changes to a limited list while it waits offline for its next row. It is right again when the
  connection is back.
- Protection of a `txId` from a party who already holds it. Ids are random and never sent to others.

## How we decide

A finding matters if a developer who follows the README can get wrong data with no error, a wait with no
end, or one user's data in front of another. Those are fixed, with a test. Everything else gets the
cheapest honest answer: refuse it or list it under "Not promised", in one line. When two designs both
keep the promises, the one with fewer concepts wins.

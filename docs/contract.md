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
   without a time limit, on the socket or in a server render.
2. A subscription whose snapshot or catch-up completed has held the rows of the object that match it, as
   of its token: the matching rows present, the others gone. A query with a limit has held its window.
   Its rows were applied in one step, or not at all.
3. Every change to a synced table has been logged, whatever statement made it (insert, update, delete,
   replace, a changed key), and its latest state has reached every live subscription it matches, as a
   full row. Steps in between may have been skipped. A change the collection could not apply has ended
   its live feed with an error.
4. A subscription that resumed has converged to the object from its own token. What another subscription,
   a page, or a write receipt received has never counted for it.
5. A subscription whose token could not prove its rows (another log id, a position past the head, a
   position the log no longer reaches back to) has been given a fresh snapshot that replaced its rows, and the queries
   mounted on it have loaded again.
6. A read the server could not serve has been answered with an error that names the request. An empty
   answer has always meant "no rows match".
7. A stream that may have lost a frame has been closed, and so has a socket that stopped answering, where
   the server answers pings. The client has reconnected and resumed, or has ended with an error.

## Writes

8. A mutation has applied wholly or not at all, and its receipt was stored with it. The changes it made
   to the writer's own subscriptions were sent before its receipt.
9. A row's id has been chosen by the client, so the optimistic row and the confirmed row are the same row.
10. A write has run at most once for its `txId` in one log. A write that was in flight when the socket
    dropped was sent again on the next socket to the same log and settled once. A write whose outcome
    could not be known (the log changed, the object restarted in the middle of a command, no receipt
    came in time, or the transport ended) has ended with an error that says so, and has not run again.
11. Whatever a command wrote before it returned or threw has reached clients. A command is not
    all-or-nothing; a mutation is. Effects outside the object are the command author's to make safe.
12. A write made outside a handler through `runSyncedWrite` has reached clients like any other.

## Connection

13. Every socket has begun with a hello. A peer that speaks another version has been refused at once,
    with an error, before any read or write.
14. An unexpected drop has been retried with backoff, and at once when the browser came back online, while
    any read or write was pending. A write made with no connection has been sent on the first socket that
    opened within its time limit. A denial from the server, or `close()`, has ended the transport for good. When a transport ended, every pending
    read and write settled with an error.
15. A quiet object has run no timers, so it has hibernated.

## Server render

16. A rendered page has shown rows the object held during the render, each read authorized like a socket
    would be. The browser has then taken its own fresh snapshot (eager) or loaded its mounted queries
    (on-demand). Nothing has crossed from the render to the browser but rows, and for an eager collection
    the fact that they were all of them.

## Who can see what

17. Reads have been authorized at the WebSocket upgrade and at each render read, for the whole object. Everyone connected to
    an object can read all of its synced tables.
18. One client, one transport, per user and object. Nothing has been shared between two users' pages.

## Values and queries

19. A value on the wire has been null, a boolean, a number, a string, a bigint of up to 64 bits, a valid
    Date, bytes, or an array or plain object of those. Anything else was refused when it was sent.
20. The server has filtered and sorted only what it reads exactly as the client does. For anything else
    the adapter has asked for a wider set and the client has filtered, or the read was refused with an
    error. The object has never joined.

## Not promised

- Integers above 2^53 in SQLite columns (workerd).
- Changes that ALTER TABLE makes to existing rows. Touch the rows with a synced update after it.
- Transactions across objects, per-row read rules, server-assigned ids.
- `gt`, `gte`, `lt` or `lte` between a text column and a number, or a number column and text that is
  not a number.
- Text order by locale on the server. Column-level patches (full rows are sent).
- Protection of a `txId` from a party who already holds it. Ids are random and never sent to others.

## How we decide

A finding matters if a developer who follows the README can get wrong data with no error, a wait with no
end, or one user's data in front of another. Those are fixed, with a test. Everything else gets the
cheapest honest answer: refuse it or list it under "Not promised", in one line. When two designs both
keep the promises, the one with fewer concepts wins.

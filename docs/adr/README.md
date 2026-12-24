# Architecture decision records

These records are history. They say what we decided, when, and why, in the words of that
time. [The contract](../contract.md) says what is true now, and it wins where the two
disagree. You do not need to read the records to use or change this library. Read one
when you want to know the reason for something. We write a new one only when a past
decision is reversed and the reason is worth keeping
([0030](./0030-db-1x-only.md) is an example). The old ones are not edited.

Status: **current** means the decision still holds, though names and details in the
text may be old. **Partly superseded** means that some of it holds, as noted.
**Superseded** means that none of it is in the code.

| # | Title | Status |
|---|---|---|
| [0000](./0000-record-architecture-decisions.md) | Record architecture decisions | Partly superseded: the contract is the source of truth, not the records |
| [0001](./0001-sync-architecture.md) | Sync architecture: single-ordered-stream over a Durable Object | Partly superseded: one ordered log and one stream stand; the shared cursor, the JSON codec, the builder and the first on-demand model are gone |
| [0002](./0002-adversarial-review-corrections.md) | Corrections from adversarial review: ordering, shaping, retention | Partly superseded: a write's changes still go before its receipt; the shared cursor and the empty commit are gone |
| [0003](./0003-atomic-cursor-fetch.md) | Cursor load-more is one atomic fetch, not two | Partly superseded: one atomic read stands; a page's rows now replace the held ones |
| [0004](./0004-after-commit-hook.md) | Side effects go in a fire-and-forget `afterCommit`, not the transaction | Current |
| [0005](./0005-fetch-frame-mirrors-loadsubsetoptions.md) | The cursor `fetch` frame mirrors TanStack's `LoadSubsetOptions` | Current |
| [0006](./0006-server-originated-writes.md) | Server-originated writes: `runSyncedWrite` | Current |
| [0007](./0007-author-owned-schema-register-sync.md) | Author-owned schema; `registerSync` wires the sync | Current |
| [0008](./0008-orphaned-cdc-triggers.md) | Orphaned CDC triggers when a collection is removed | Current |
| [0009](./0009-changelog-time-retention.md) | Changelog time-based retention; reset stale reconnects | Current |
| [0010](./0010-typed-mutations-collection-manifest.md) | Typed mutations via a collection-row manifest on `SyncRegistry` | Superseded by 0014 |
| [0011](./0011-ssr-dehydrate-hydrate.md) | SSR: dehydrate on the worker, hydrate to the cursor | Partly superseded: the snapshot read and its transport stand; no position goes to the browser, which takes its own snapshot |
| [0012](./0012-wire-input-hardening.md) | Wire-input hardening: frame-shape guards, inbound limits, sanitized execute errors | Partly superseded: the limits stand; a refused read now gets an error, and a token replaces `since` |
| [0013](./0013-predicate-floor-one-evaluator.md) | Filtered-subscription membership: one evaluator is the source of truth; the floor is the verified-agreeing set | Current, except that a refusal is now an error |
| [0014](./0014-object-sync-schema.md) | `defineSync`: one schema value, mutations on the collection, commands on the connection | Current |
| [0015](./0015-syncable-mixin.md) | `Syncable` mixin: the sync core as a mixin over any DO base | Current, except that a socket without our tag is never served |
| [0016](./0016-reconnect-policy.md) | Transport reconnect policy: injectable delay function, terminal 4xxx, jittered backoff | Partly superseded: the backoff stands; a 4000 to 4999 close is final whatever the policy says |
| [0017](./0017-blob-wire-normalization.md) | BLOB wire normalization: bare ArrayBuffer becomes Uint8Array at emission | Current |
| [0018](./0018-oversize-frames.md) | Oversize frames: client pre-send guard is the rejection surface; outbound is warn-only | Current; its 1 MiB figure is [in question](../websocket-frame-limit-findings.md) |
| [0019](./0019-subscription-persistence-across-hibernation.md) | Subscriptions persist in SQLite and restore on hibernation wake | Current |
| [0020](./0020-connect-contract-abortable-open.md) | connect() never resolves disconnected; open() is abortable via AbortSignal | Partly superseded: both stand; a closed transport can no longer be opened again |
| [0021](./0021-in-flight-settlement-unexpected-close.md) | In-flight mut/call settlement across an unexpected close: hold-and-replay + typed `ConnectionLostError` | Partly superseded: the replay stands, but only to the same log, and also with no collection loaded |
| [0022](./0022-db-version-support-policy.md) | `@tanstack/db` version support: an uncapped floor, tested at both ends | Superseded by 0030 |
| [0023](./0023-on-demand-watches-acquisitions-holds.md) | On-demand: watches, exact acquisitions, and row holds | Partly superseded: the model stands; a request with a limit is read again each time, and rendered rows are dropped |
| [0024](./0024-examples-single-tanstack-db.md) | Examples bundle exactly one `@tanstack/db`, and CI proves it | Current |
| [0025](./0025-empty-op-key-rejection.md) | An empty `mut` op key is rejected with a reply, after the dedup lookup | Current |
| [0026](./0026-cursor-resubscribe-round.md) | Hold the single cursor until a resubscribe round is complete | Superseded, never built: each subscription has its own token |
| [0028](./0028-db-1-0-release-candidates.md) | `@tanstack/db` 1.0: the peer range admits the release candidates, and the adapter follows the 1.0 sync contract | Partly superseded by 0030: the version range and every branch for older versions are gone |
| [0030](./0030-db-1x-only.md) | `@tanstack/db` 1.x only | Current |

There is no 0027 or 0029.

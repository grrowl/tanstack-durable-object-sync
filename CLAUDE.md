# CLAUDE.md: `tanstack-durable-object-sync`

A TanStack DB collection in the browser, kept in sync with one Cloudflare Durable
Object. `README.md` says how to use it. `docs/contract.md` says what it promises, and is
the source of truth. `docs/adr/` is history: read one when you want an old reason, not
before you start. This file is how we build.

## How we decide

A finding matters if a developer who follows the README can get wrong data with no
error, a wait with no end, or one user's data in front of another. Fix those, with a
test. Everything else gets the cheapest honest answer: refuse it, or list it under "Not
promised" in the contract, in one line. When two designs both keep the promises, the one
with fewer concepts wins.

## Rules

- **Read the contract first.** Then the code you change, its callers and its tests.
- **A changed promise changes the contract and its test in the same PR.** Write a new ADR
  only when a past decision is reversed and the reason is worth keeping. Do not edit old
  ones.
- **Simplest thing that works.** Prefer deleting a code path or a concept over adding a
  mechanism.
- **Surgical.** Touch only what the task needs, and match the style around it.
- **Think first.** State your assumptions. When two patterns disagree, pick one and say so.
  When you are confused, stop and ask.
- **Fail loud.** Refuse, do not degrade. Work is not done if anything was skipped, capped or
  swallowed without saying so.

## Two rules the contract does not spell out

- **No idle timers.** A timer in a quiet object stops it from hibernating. Work that must
  happen later rides on the next write.
- **Capture is not broadcast.** The triggers log every write to a synced table, but a write
  outside a mutation or a command reaches clients only through `runSyncedWrite`.

## Where things are

- `server/mixin.ts`: `Syncable`, the server itself: hello, reads, writes, broadcast, wake.
- `server/sync-do.ts`: `SyncDurableObject`, the mixin over a plain `DurableObject`.
- `server/registry.ts`: `defineSync`, and the schema compiled for dispatch.
- `server/changes.ts`: the log: its tables and triggers, table checks, compaction.
- `server/broadcast.ts`: queued changes per socket. One timer, only while something waits.
- `server/dedup.ts`: receipts by `txId`.
- `server/subscriptions.ts`: live subscriptions, in memory and stored for a wake.
- `server/sql-compiler.ts`: a query to SQL, or a refusal. The on-demand client asks it too, so
  it imports nothing from workerd.
- `server/standard-schema.ts`: the Standard Schema types, copied in.
- `client/transport.ts`: `WebSocketTransport`: the socket, tokens, retries, time limits.
- `client/do-collection.ts`: `doCollectionOptions`: eager and on-demand collections.
- `client/ssr-transport.ts`: `SsrSnapshotTransport`: reads for a server render.
- `wire/`: the frames, the MessagePack codec, the codec for stored values, column names.

## Building

- **TDD, in workerd** (`npm test`). Isolate tests with a unique object name, not by storage
  rollback. A test pins a promise, not mechanics, and fails when the promise is broken.
  React tests (`*.test.tsx`) run in Node.
- **Test the deferred effect, not just the function.** Work behind `ctx.waitUntil` or a
  timer is easy to leave untested. Drive the real path and poll for the effect
  (`waitFor`, `expect.poll`).
- **Check before you finish:** `npx tsc --noEmit` and `npm test`. Code in the README and in
  `recipes/` must typecheck too.
- **Changelog.** Add a line to `CHANGELOG.md` under the version it will ship in. Remove a line
  that your change makes untrue.
- **Commits.** Conventional commits, `!` for a breaking change, with the Co-Authored-By
  trailer. Commit and push only when asked. `main` is the release branch.
- **Run a risky change past codex as an adversary** before you commit. It has caught real
  bugs here. Use the strongest available model. Run it as a bb subthread in your own
  environment, not `codex exec`:
  `bb thread spawn --project "$BB_PROJECT_ID" --parent-self --environment
  "$BB_ENVIRONMENT_ID" --provider codex --model gpt-6-sol --reasoning-level
  high --title "adversarial review: …" --prompt-file <file>`. The prompt
  names the diff (`git diff --no-ext-diff <base>...HEAD`), says read-only (no
  edits, no commits), and asks for findings via `bb thread tell
  "$BB_THREAD_ID"`.

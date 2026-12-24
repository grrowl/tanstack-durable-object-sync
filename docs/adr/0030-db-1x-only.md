# 0030 — `@tanstack/db` 1.x only

**Status:** Accepted. Supersedes [ADR-0022](./0022-db-version-support-policy.md)
and, in [ADR-0028](./0028-db-1-0-release-candidates.md), D1 (the peer range), D5
(the `locked` leg), D6 (the test helper) and every branch for versions before
1.0. Retires the empty commit of
[ADR-0002](./0002-adversarial-review-corrections.md) C2.
**Date:** 2026-12-24

## Context

Supporting 0.8.6 to 1.0 at once cost a two leg CI matrix, tests that expected
different results per version, and adapter code that did nothing on 1.x. Our 1.0
targets `@tanstack/db` 1.x. Our 0.8.x line keeps the older versions.

## Decision

1. **The peer range is `>=1.0.0-rc.1`.** It admits the 1.0 release candidates,
   1.0.0 and later releases, and no 0.x version. It has no upper cap, for the
   reason in ADR-0022 §2: react-db pins one exact db, so a cap would block every
   app from upgrading until we release. By semver it also admits 2.0.0.
2. **CI tests the locked version, and the weekly job tests `latest`.** The
   locked version is the newest release both pass on. The pack smoke test runs
   on the locked version, and on `latest` weekly. What it checks is unchanged
   from ADR-0022 §3.
3. **The adapter has no version branches.** `fail` is the only way it reports a
   failed first load. That ends the sync run, so the app calls
   `collection.reload()`, and no later frame marks the collection ready.
4. **The empty sync commit after an on-demand mutation is gone.** From 0.12,
   core drops the optimistic row when the mutation settles, and applies the sync
   commits it held back at that moment. A write that no loaded subset receives
   leaves nothing behind (`tests/on-demand.test.ts`).

## Consequences

- An app on 0.8 to 0.15 cannot install our 1.0. It stays on our 0.8.x.
- The oldest version in the range is not on a CI leg. The full suite was run
  once on 1.0.0-rc.1 for this change and passed, as it did on the locked
  1.0.0-rc.1.10.
- Raising the range is a breaking change, as in ADR-0022 §4.

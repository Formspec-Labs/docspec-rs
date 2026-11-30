---
id: dr-d4n2
status: closed
deps: []
links: [dr-utf4]
created: 2026-11-30T01:41:10Z
type: chore
priority: 2
assignee: mikewolfd
---
# Upgrade to DataFusion 56 + Arrow/Parquet 60

Move docspec-rs from DataFusion 55.2 / Arrow 59 to DataFusion 56.0.0 / Arrow and Parquet 60.2, with the iceberg-rust and datafusion-iceberg revisions that build on it (90e454aa, 73fc3bbc). datafusion-functions-json has no 0.56 release yet: pinned to upstream PR #152 (a8b8371e, CI green) until one ships.

## Acceptance Criteria

scripts/check passes on the pinned 1.95 toolchain; one DataFusion, Arrow and Parquet version in Cargo.lock; behavior-preserving API moves only, each named in the commit; follow-up recorded to replace the JSON-functions git pin with its first 0.56 release.


## Notes

**2026-11-30T02:11:12Z**

Commit a3c2077 on deps/datafusion-56: upgrade, four behavior fixes, tests measured against a DataFusion 55 baseline. Full suite pending.

**2026-11-30T03:48:06Z**

dcdf94f on deps/datafusion-56 (local, not pushed): upgrade plus blind-review fixes. Gate on rustup 1.95: fmt, clippy, 600/602 lib (2 disk_capacity refusals, same on DF55 baseline, pass at 1 GiB scratch), 528/528 integration, other suites, debug and remote release builds. Follow-up: replace datafusion-functions-json git pin (PR #152) with 0.56 release.

**2026-11-30T15:31:00Z**

Merged to main as 2ea8f2de (Formspec-Labs/docspec-rs#2, squash) on 2026-11-30 after civictechdc/congressional-tech#276 (bffb3904) updated CT's tests. Post-merge CI on main: Linux release build and all 6 CT production-offline shards pass (run 46438814485). Remaining work split out: JSON-functions release pin (see linked ticket); CT engine pin move tracked in CT.

---
id: dr-utf4
status: open
deps: []
links: [dr-d4n2]
created: 2026-11-30T15:31:00Z
type: chore
priority: 3
assignee: mikewolfd
---
# Replace the datafusion-functions-json git pin with its 0.56 release

The DataFusion 56 upgrade (dr-d4n2, 2ea8f2de) pins datafusion-functions-json to upstream PR datafusion-contrib/datafusion-functions-json#152 (commit a8b8371e) because no 0.56 release existed. As of 2026-11-30 crates.io's latest is 0.55.6 and the PR is open. The commit is reachable only through the PR ref, so a force-push or closed PR could break a clean build.

## Acceptance Criteria

Cargo.toml pins the first released datafusion-functions-json that builds on DataFusion 56 (exact version, no git source); Cargo.lock has one copy; scripts/check passes on the pinned toolchain; the comment above the dependency is removed.


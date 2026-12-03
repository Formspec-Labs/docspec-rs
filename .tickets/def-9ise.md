---
id: def-9ise
status: open
deps: []
links: []
created: 2026-10-29T11:30:20Z
type: bug
priority: 2
assignee: core
tags: [engine-first, C3, C7, metadata]
---
# Preserve Parquet field metadata through native SQL handoffs

The isolated CT three-phase model reproduces all public rows, but reading native Parquet handoffs with JobInput::Parquet loses inherited PARQUET:field_id metadata. sources.parquet changes from 5311 to 5127 bytes; its 4512-byte data region is identical, while footer metadata for link_text (24) and doc_type (28) disappears. Two private evidence files also lose field IDs. This blocks byte-identical phased execution, which remains parked; the one-job release path is unchanged. Lead 20261029T110636 and revised 111712 request a native capability ticket, not a release-path workaround.

## Design

Reuse the native Parquet reader and maintained schema reconciliation. Current src/job.rs register_parquet uses ParquetReadOptions::default; DataFusion53 defaults skip_metadata=true, and JobInput::Parquet exposes only name/path. Inspect scratch materialization reads too. Preserve valid field identity without inventing IDs across conflicting branches. No application casts, metadata injection, custom writer, relaxed byte assertions or fallback release. Evidence: S/codex-impl/cx_model_phases/cx_metadata_boundary_blocker.json and final-report.md; S is the engine-first coordination scratchpad. Cross-budget hash invariance is currently unproved, not an existing promise: def-tvun currently requires byte equality on pinned limits.

## Acceptance Criteria

Fixture-first native regression reads real Parquet field metadata through a handoff and retains valid nested/scalar field IDs, exact rows/types/nullability, including conflicting-ID and missing-ID cases under existing reconciliation. The retained CT 50-body fixture must keep its original release ID and all nine public plus sixteen private byte-hash assertions across the phased boundary. Qualify the same immutable inputs/SQL/writer settings with memory-resident and spilled materializations; determine and document whether limits alone may change public file hashes/release identity, and enforce the chosen boundary before publication. Run focused native/project gates and one independent code review before merging; no network writes, credentials or real-data mutation.


## Notes

**2026-10-29T12:18:01Z**

The isolated CT prototype is now GREEN and independently APPROVED at product8e0a64eb, using the original native reading fields instead of injecting metadata into flat handoffs. The retained50-body release ID and all9 public/16 private file hashes match;71 focused/default cases pass. It pays for two additional immutable lake-fact scans, and leaves the actual native Parquet metadata-loss capability unresolved. It is unmerged and lacks phase-mode controller/E4/full native-table qualification, so no corpus-fit or release-path promise follows. Preserve the original RED receipts. The native capability and cross-budget identity question remain open as a separate lower-priority follow-up.

**2026-10-29T17:42:02Z**

October 29 reconciliation — 30: Rust retained-memory and last-reader lifetime.

Keep open; field metadata and cross-budget identity remain separately unresolved.

The preserved sibling remains the owner of native Parquet field metadata and the cross-budget byte-identity question. The October 29 CT prototype success in the preceding note does not close this native capability. Keep the original RED evidence, required field-ID/conflict cases and unchanged release/hash assertions. The retained-memory candidate in dec-eog7 addresses a separate boundary.

Evidence: [rust/manifest.json](/Users/mikewolfd/Work/spicy-stack-review-work/reconciliation-20261029/rust/manifest.json).

Full item-to-owner mapping and preserved pre-update records: [ticket update report](/Users/mikewolfd/Work/spicy-stack-review-work/reconciliation-20261029/ticket-updates/REPORT.md).

**2026-11-12T01:18:00Z**

Managed-job step reopen field-ID preservation (`Job::reopen_retained` setting `execution.parquet.skip_metadata = false` and declaring managed SQL steps from `plan::declared_schema`) landed on `dx/one-line` at `8db7ebb` (`ct-exlx`, Stage 1a: 28/28 CT fixture exports byte-identical between plain and managed jobs). Keep `def-9ise` open for `JobInput::Parquet` external input handoffs (`Job::register_parquet`) and the cross-budget byte-identity question.

**2026-11-14T14:22:00Z**

Native `Job::register_parquet` (`skip_metadata(false)`), `read_spill` (`skip_metadata = false`), post-simplification `OptimizerRule for schema_metadata::Planner` metadata reconciliation, and integration tests (`tests/field_id_handoffs.rs` including `cross_budget_memory_and_spilled_handoff_output_bytes_are_identical`, conflicting-ID refusal, missing-ID retention, and `tests/job_preparation.rs`) landed and passed full `scripts/check`. Keep `def-9ise` open solely for offline CT 50-body phased qualification (outside `congressional-tech` hands-off boundary here).

**2026-12-01T20:30:00Z**

Merged `Formspec-Labs/docspec-rs#3` (`12151101042be355dcedae7ea80d727429c80ff0`, independent blind review `APPROVE`, `7/7` CI green including all `6/6` CT `production-offline` shards in run `46727227841`):
- Extended `src/budget/schema_metadata.rs` to reconcile nested `Struct`, list (`List`, `LargeList`, `ListView`, `LargeListView`, `FixedSizeList`), and `Map` `PARQUET:field_id` metadata recursively across `UNION` branches while preserving relation qualifiers and explicit value-converting user casts, with zero-copy nested array re-wrapping in `MetadataExec`.
- Documented deterministic cross-budget Parquet byte/hash invariance in `docs/sql-jobs.md` and proved `whole` / `ranged` / `lookup` SHA-256 identity across memory-resident vs tiny-batch spilled budgets in `tests/field_id_handoffs.rs`.
- All `docspec-rs` native capabilities are complete and merged; keeping ticket `open` solely for the external CT 50-body phased qualification.

**2026-12-03T13:42:00Z**

Audit check: checked local `congressional-tech` checkout (`main`) — `model/fixtures/model-phases` and `packages/viewer_publication/tests/test_phase1_model_phases.py` only existed on archived CT branch `refs/archive/20261030/impl/engine-phase-status-20261029` (`65ec113c`) and were never merged onto CT `main`. Native `tests/field_id_handoffs.rs` continues to pass in `./scripts/check`; keeping open solely for external CT 50-body phased qualification.


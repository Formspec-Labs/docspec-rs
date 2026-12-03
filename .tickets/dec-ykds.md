---
id: dec-ykds
status: closed
deps: []
links: []
created: 2026-10-28T12:13:56Z
type: bug
priority: 2
assignee: mikewolfd
---
# Expose retained SQL step estimates to native join selection

Lead121138 requests retained steps publish inexact row and byte statistics through ExecutionPlan::partition_statistics. Reuse row/byte counts collected during materialization, without another scan, so native JoinSelection can compare retained inputs. No application SQL or seed ordering changes.

## Acceptance Criteria

Contract first binds memory, scratch, projection, limit and empty estimates; native plan observes inexact rows and bytes; focused checks and one independent review pass.


## Notes

**2026-10-28T12:46:31Z**

Owner123456 explicitly pauses off-path statistics for critical JSON reader. Full sql_jobs focused lane found existing wide_view_batches_fit test regression at a010: physical wrapper prevents native byte-batch preservation; native projection delegation alone did not resolve it. Preserve assertion unchanged. Defer feature/contracts in new commit restoring ad5 materialization path for the reader prefix; source and contracts retained in92d0/a010 plus scratch projection WIP. Do not claim statistics qualification or closure.

**2026-11-14T12:35:00Z**

Reconciliation: Status reconciled from in_progress to open. Work was paused by owner (commit 48d235e50119a87b7e75d514087079c8da2f8ebc) to avoid regressions in byte-fitted batches for the critical JSON reader. Source and contracts remain retained in 92d0c37 / a010b12 for when off-path statistics investigation is resumed.

**2026-12-01T19:00:00Z**

Linux CT `production-offline` qualification on `Formspec-Labs/docspec-rs#3` (run `46710244176`) reproduced a second concrete blocker for publishing `Precision::Inexact` statistics from `RetainedScan` alone (`bc352ac`):
- In CT pipelines, wide retained steps (`capture_source_names`, `new_input`, `old_values`) join against narrow derived/uncounted key sets (`keys_and_flags`, `small_receipt_key_set`, `occurrence_keys`) whose DataFusion output statistics remain `Absent` (`AggregateExec`, `WindowAggExec`, uncounted `StreamingTableExec`).
- Exposing `Inexact` stats on `RetainedScan` alone caused DataFusion 56's `JoinSelection` to flip 8 CT qualification joins onto the wide retained build side (`test_capture_comparison_memory.py` OOMing `secondary_duplicates` at `8192` rows in a `102 MB` pool, `test_captures_windows.py`, `test_phase1_model_join_audit.py`, and `test_capture_comparison_hashkeys.py` flipping `RightSemi`/`RightAnti` to `LeftSemi`/`LeftAnti`).
- Reverted `bc352ac` out of PR #3 so `def-h6g9` and `def-9ise` ship cleanly. Kept `dec-ykds` open: safe statistics publishing requires guarding `JoinSelection` against flipping a wide retained step onto the build side whenever the join partner's statistics are `Absent` (or exposing matching statistics on both sides).

**2026-12-03T13:42:00Z**

Resolved with guarded retained-step statistics publishing and fail-closed `JoinSelection` protection:
- `RetainedScan::partition_statistics` (`src/job/materialized.rs`) publishes overflow-safe, projection- and `fetch`-aware `Precision::Inexact` row and byte statistics reused from materialization without rescanning or regressing `wide_view_batches_fit`.
- Replaced DataFusion's default `JoinSelection` with `budget::join_selection::Planner` (`src/budget/join_selection.rs`), which delegates unchanged on non-retained subtrees and guards joins involving a retained step with a fail-closed positive allowlist (`is_cardinality_faithful`) so `Absent` partners, `FilterExec` 0.2x selectivity heuristics, grouped `AggregateExec` (`GROUP BY`/`DISTINCT`), and nested joins cannot flip a retained partner onto the build side or promote it to `CollectLeft`.
- Verification: `cargo fmt`, `cargo clippy --locked --all-targets --all-features -- -D warnings`, full `./scripts/check` (`569` lib + `487` integration + `12` restore + `5` sql_process_memory + `2` worker_initialization + `11` basin_maintenance_probe tests, `0` failed), local CT qualification across all 5 previously-failing test suites (`40/40` passed), independent semi-formal blind review `APPROVE`, and PR CI on `Formspec-Labs/docspec-rs`.



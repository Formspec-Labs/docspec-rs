---
id: dec-aiq8
status: closed
deps: []
links: []
created: 2026-10-28T02:34:42Z
type: bug
priority: 1
assignee: mikewolfd
---
# Guard scratch writes before physical I/O

## Acceptance Criteria

Migration, ordinary and footer writes refuse before crossing remaining capacity; cleanup releases accounting; reviewed.


## Notes

**2026-10-28T02:45:51Z**

Review confirmed concurrent outer accounting update gap; removed in this follow-up. Original204b967 body had materialized.rs229 after; actual232 before this repair, now228.

**2026-10-28T03:14:06Z**

Independent review-storage/review.md REQUEST CHANGES: DocSpec guarded writes are correct in isolation, but native DataFusion spills bypass mutex and use post-write subtract-then-add accounting; mixed concurrent writes can observe an understated counter and exceed total cap. Global pre-write scratch guarantee remains OPEN. Blocked: owner must assign/authorize common native spill pre-write/accounting primitive or qualified independent allocation design before closure. Exact interleaving and dependency source paths sent engine. Do not treat existing native-spill-overrun fixture as this proof.

**2026-10-28T03:22:03Z**

Concrete retained upstream route: apache/datafusion PR21882 SpillFile/TempFileFactory removes old update_disk_usage and reserves before writes; issue24230 also identifies I/O rollback qualification. Locked iceberg-datafusion0.10.1 couples DataFusion53.1/Parquet58, so integration owner must select compatible dependency upgrade/backport. No version changes, local fork or budget partition introduced. Final passing gate does not close this global guarantee.

**2026-10-28T04:39:42Z**

Run4 route decision: no common pre-write extension exists in locked DataFusion53.1.0. DiskManager::create_tmp_file returns concrete RefCountedTempFile; native IPC opens its path directly in physical-plan/src/spill/in_progress_spill_file.rs:75-93 and updates usage only after schema/header, batch and footer writes. update_disk_usage at execution/src/disk_manager.rs:401-430 subtracts old then adds new usage and checks afterward. A pool-derived remaining-disk guarantee cannot fit unchanged settings: native pool is7GiB for configured14GiB process memory versus3GiB full-narrow scratch (audit6GiB); one live admitted allocation can exceed all remaining scratch, and retained spill output is not bounded by current pool occupancy. Required dependency is a compatible backport of PR21882 SpillFile/SpillWriter/TempFileFactory plus pre-write shared reservation and I/O-failure rollback, or Iceberg-compatible upgrade containing those APIs. iceberg-datafusion0.10.1 pins DF53.1/Parquet58, so DF55 is not a drop-in direct dependency bump. Keep ticket OPEN; no permission decision is needed or requested. Existing custom scratch mutex cannot guard native path writers.

**2026-11-14T12:50:00Z**

Reconciliation: Status closed. All acceptance criteria are satisfied on main (46fe5bd / 98a2d54). The blocking dependency on upstream DataFusion pre-write spill reservation and cleanup was resolved by upgrading to DataFusion 55.2 and arrow/parquet 59 (commit fcb5bf2ed1249830965a8dfe1776e3a42f4d4073), where DataFusion's SpillFile writer charges the shared scratch limit and refuses a write before physical I/O occurs, refunding the refused charge. The focused scratch tests pass cleanly:
- `budget::tests::scratch_writers_share_remaining_capacity ... ok`
- `budget::tests::scratch_writes_refuse_before_effect_and_reuse_capacity_after_drop ... ok`
- `budget::tests::native_spill_overrun_is_refused_without_a_phantom_charge ... ok`
- `job::materialized::tests::scratch_batches_do_not_reacquire_retained_memory ... ok`
- `engine::worker::tests::cold_reopen_reclaims_private_scratch_aliases_after_process_death ... ok`
- `engine::managed_job::tests::s3_source::compacted_donor_superseded_files_do_not_exhaust_receiver_scratch_budget ... ok`
- `engine::remote_startup_tests::fair_spill_pool_512mb_stress_test_completes_and_cleans_scratch ... ok`
- `sql_jobs::released_names_keep_existing_frames_and_free_scratch_at_last_use ... ok`
- `sql_jobs::scratch_quota_is_shared_and_files_live_as_long_as_frames ... ok`
- `sql_job_cli::invalid_names_refuse_before_opening_inputs_or_scratch ... ok`
- `job_preparation::all_named_exports_and_reports_are_inferred_with_no_payload_or_scratch ... ok`


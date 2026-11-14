//! Ordinary integration suites share one linked test executable.
// Rust guideline compliant 2026-02-21

#[path = "support/enriched.rs"]
mod enriched;
#[path = "support/scalar.rs"]
mod scalar;
#[cfg(feature = "test-util")]
mod support;

mod abandonment;
mod admission_formats;
mod authority;
mod availability_retirement;
mod backfill;
mod backfill_dependencies;
mod change_origins;
mod change_transport;
mod cli_evidence;
mod compaction;
mod compaction_retirement;
mod compaction_retirement_transport;
mod comparison;
mod completed_backfill_plan;
mod continuous_backfill;
mod continuous_backfill_process;
mod continuous_backfill_retention;
mod cutover_admissions;
mod defaults;
mod dependency_correction_lifecycle;
mod dependency_correction_transport;
mod dependency_corrections;
mod evidence_updates;
mod exports;
mod grant_retirement_transport;
mod http_deadlines;
mod http_optional_changes;
mod http_read;
mod incremental_view_algebra;
mod input_generations;
mod job_preparation;
mod layout_probe;
mod lifecycle;
mod managed_updates;
mod merge_and_provenance;
mod operation_retirement;
mod operation_retirement_transport;
mod partitioning_and_cc;
mod phase_dependencies;
mod phase_retirement;
mod phase_retirement_transport;
mod physical_removal_process;
mod physical_removal_transport;
mod qualification_roots;
mod rebuild;
mod rebuild_completion;
mod refresh;
mod related_refresh;
mod remote_cli;
mod restore_catalog;
mod retention_build_ancestry;
mod retention_inspection;
mod scalar_bindings;
mod scalar_dependency_reads;
mod schema;
mod sql_exports;
mod sql_job_cli;
mod sql_jobs;
mod succession;
mod update_pruning;
mod update_relationship;
mod updates;

mod exact_sql_transport;
mod nested_writer;
mod owner_and_nquads;
mod owner_bounded_reads;
mod sql_components;
mod sql_functions;
mod sql_table_jobs;
mod sql_tables;

mod field_id_handoffs;
mod large_witness_references;
mod overlay_external;
mod remote_publication_cas;

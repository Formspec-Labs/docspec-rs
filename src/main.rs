//! Command-line startup for a local execution host with explicit storage configuration.
// Rust guideline compliant 2026-02-21

use clap::{Args, Parser, Subcommand, ValueEnum};
use docspec::{
    Engine,
    budget::{Budget, Limits},
    engine::{
        ManagedBuildCommand, ManagedJobCommand, NativeVersionRead, read_evidence, read_group,
        read_receipts, verify_input_coverage, verify_release_at,
    },
    evidence::EvidenceSpec,
    export::ExportSpec,
    model::{
        BackfillSpec, CompactionSpec, ComparisonIdentity, ComparisonOptions,
        ContinuousBackfillSpec, Id, InputCoverage, ObjectRef, RefreshSpec, ReleasePin, RunSpec,
        SchemaSpec, UpdateSpec, VerificationLevel, VersionRef,
    },
    restore::RestorePointRef,
    storage,
};
use futures::TryStreamExt;
use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};
use std::{
    fs::{File, OpenOptions},
    io::{BufReader, BufWriter, Write},
    net::SocketAddr,
    path::PathBuf,
};

mod cli_args;
use cli_args::normalize_cli_args;

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Debug, Parser)]
#[command(name = "docspec", about = "Recoverable Iceberg dataset processing")]
struct Cli {
    #[arg(long, default_value = "workspaces/local", global = true)]
    workspace: PathBuf,
    /// Optional JSON resource limits; omitted values use the reference profile.
    #[arg(long, global = true)]
    limits: Option<PathBuf>,
    /// Explicit remote JSON configuration; requires the remote feature.
    #[arg(long, global = true)]
    remote: Option<PathBuf>,
    /// Read-only S3 source configuration for a local managed job.
    #[arg(long, global = true, conflicts_with = "remote")]
    snapshot_source: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
enum CliComparisonIdentity {
    Values,
    Occurrences,
}

impl From<CliComparisonIdentity> for ComparisonIdentity {
    fn from(value: CliComparisonIdentity) -> Self {
        match value {
            CliComparisonIdentity::Values => Self::Values,
            CliComparisonIdentity::Occurrences => Self::Occurrences,
        }
    }
}

#[derive(Debug, Args)]
struct SpecArg {
    #[arg(long)]
    spec: PathBuf,
}

#[derive(Debug, Args)]
struct PlanArg {
    #[arg(long)]
    plan: PathBuf,
}

#[derive(Debug, Args)]
struct DatasetArg {
    #[arg(long)]
    dataset: String,
}

#[derive(Debug, Args)]
struct DatasetRemovalArgs {
    #[arg(long)]
    dataset: String,
    #[arg(long)]
    removal: String,
}

#[derive(Debug, Args)]
struct OperationRetirementArgs {
    #[arg(long)]
    dataset: String,
    #[arg(long)]
    retirement: String,
    #[arg(long)]
    operation: String,
    #[arg(long)]
    reason: String,
}

impl OperationRetirementArgs {
    fn ids(&self) -> docspec::Result<(Id, Id, Id)> {
        Ok((
            Id::new(&self.dataset)?,
            Id::new(&self.retirement)?,
            Id::new(&self.operation)?,
        ))
    }
}

#[derive(Debug, Args)]
struct ReleaseOutputArgs {
    #[arg(long)]
    release: PathBuf,
    #[arg(long)]
    output: PathBuf,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Run a declarative multi-input SQL job without a lifecycle workspace.
    Job(SpecArg),
    /// Prepare a calculation using schemas only, with optional Substrait output.
    JobPlan(SpecArg),
    /// Infer every schema in one complete job from named declarations only.
    PrepareJob(SpecArg),
    /// Prepare, qualify, select or reconcile a protected local Build or Update.
    ManagedBuild(SpecArg),
    /// Execute, qualify, select or reconcile one retained complete native job.
    ManagedJob(SpecArg),
    /// Read, stream, or verify an exact native retained job artifact witness.
    ReadJobWitness {
        #[arg(long)]
        spec: PathBuf,
        #[arg(long)]
        output: Option<PathBuf>,
        #[arg(long)]
        verify_only: bool,
    },
    /// Freeze or inspect a local fixture publication intent.
    JobPublicationIntent(SpecArg),
    /// Publish, restore, reconcile, verify readback, or prune orphans on a remote S3 CAS destination.
    RemotePublication(SpecArg),
    /// Adopt exact producer-definition metadata under the local dataset authority.
    AdoptJobProducerDefinition(SpecArg),
    /// Stream an exact protected source version as Arrow IPC.
    ReadVersion(SpecArg),
    /// Upload one known local file with a create-only single PUT.
    #[cfg(feature = "remote")]
    CreateFile(SpecArg),
    /// Wait after a durable handoff so the qualification harness can kill this process.
    #[cfg(feature = "test-util")]
    #[command(hide = true)]
    PauseAfter {
        #[arg(long)]
        spec: PathBuf,
        #[arg(long)]
        phase: String,
        #[arg(long, value_enum, default_value = "build")]
        kind: PausedOperation,
    },
    /// Initialize the execution host with the configured storage.
    Init,
    /// Hash a retained input before selecting it in a run specification.
    Hash {
        #[arg(long)]
        input: PathBuf,
    },
    /// Explain phase reuse without reading payloads.
    Plan(SpecArg),
    /// Run or resume an operation using its stable identity.
    Run(SpecArg),
    /// Deprecated alias for `run`: resume is the same operation with the same request.
    #[command(hide = true)]
    Resume(SpecArg),
    /// Inspect current retained phase and authority records.
    Inspect(DatasetArg),
    /// Fence older operations without changing the selected release.
    FenceOperations {
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        expected_epoch: u64,
    },
    /// Inspect optional change evidence for an exact version reference.
    InspectChanges {
        #[arg(long)]
        version: PathBuf,
    },
    /// Explain protection for exact objects; this does not authorize removal.
    InspectRetention {
        #[arg(long)]
        objects: PathBuf,
    },
    /// Preview exact owned file removal and its retained protection blockers.
    PlanRemoval {
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        removal: String,
        #[arg(long)]
        objects: PathBuf,
        #[arg(long)]
        reason: String,
    },
    /// Preview one completed remote export's exact original host stage.
    PlanExportStageRemoval {
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        removal: String,
        #[arg(long)]
        operation: String,
        #[arg(long)]
        reason: String,
    },
    /// Preview a named created host file after export recovery retirement.
    PlanExportFileRemoval {
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        removal: String,
        #[arg(long)]
        operation: String,
        #[arg(long)]
        file: String,
        #[arg(long)]
        reason: String,
    },
    /// Preview exact terminal export recovery retirement.
    PlanExportRetirement(OperationRetirementArgs),
    /// End the exact export recovery in a saved plan, preserving immutable pins.
    RetireExport(PlanArg),
    /// Execute only freshly eligible targets from a saved removal plan.
    RemoveObjects(PlanArg),
    /// Reserve remote keys and detach their native heads without object deletion.
    #[cfg(feature = "remote")]
    PrepareRemoteRemoval(PlanArg),
    /// Resume saved exact remote deletion with named temporary credential bindings.
    #[cfg(feature = "remote")]
    ResumeRemoteRemoval {
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        removal: String,
        #[arg(long)]
        authority: PathBuf,
    },
    /// Inspect an exact saved removal and its effect acknowledgments.
    InspectRemoval(DatasetRemovalArgs),
    /// Resume the exact pending effects of a saved removal.
    ResumeRemoval(DatasetRemovalArgs),
    /// Capture exact phase generations for logical retirement; change no recovery promise.
    PlanPhaseRetirement {
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        retirement: String,
        #[arg(long)]
        keys: PathBuf,
        #[arg(long)]
        reason: String,
    },
    /// Retire the phase generations in a saved plan; preserve files and releases.
    RetirePhases(PlanArg),
    /// Capture optional change evidence for independent logical retirement.
    PlanChangeRetirement {
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        retirement: String,
        #[arg(long)]
        versions: PathBuf,
        #[arg(long)]
        reason: String,
    },
    /// Retire optional change evidence from a saved plan; preserve complete results.
    RetireChanges(PlanArg),
    /// Capture exact restore points whose recovery promises should end.
    PlanRestorePointRetirement {
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        retirement: String,
        #[arg(long)]
        points: PathBuf,
        #[arg(long)]
        reason: String,
    },
    /// Retire saved restore points; preserve their files until separate removal.
    RetireRestorePoints(PlanArg),
    /// Capture one producer seal for standalone availability retirement.
    PlanGenerationRetirement {
        #[arg(long)]
        family: String,
        #[arg(long)]
        retirement: String,
        #[arg(long)]
        generation: String,
        #[arg(long)]
        reason: String,
    },
    /// Retire a seal's standalone promise; preserve admitted consumer evidence.
    RetireGeneration(PlanArg),
    /// Capture exact owner grants that no live consumer binding needs.
    PlanGrantRetirement {
        #[arg(long)]
        owner: String,
        #[arg(long)]
        retirement: String,
        #[arg(long)]
        keys: PathBuf,
        #[arg(long)]
        reason: String,
    },
    /// Retire unused owner grants from a saved plan; preserve physical files.
    RetireGrants(PlanArg),
    /// Capture a non-current result and all saved readbacks for logical retirement.
    PlanAvailabilityRetirement(OperationRetirementArgs),
    /// End standalone availability from a saved plan; preserve dependent data and files.
    RetireAvailability(PlanArg),
    /// Capture one exact publication payload generation for logical retirement.
    PlanPublicationIntentRetirement(OperationRetirementArgs),
    /// End the payload's protection and preserve its original publication audit.
    RetirePublicationIntent(PlanArg),
    /// Capture a terminal operation's recovery records for logical retirement.
    PlanOperationRetirement(OperationRetirementArgs),
    /// End terminal operation recovery; preserve completed phases and available results.
    RetireOperation(PlanArg),
    /// Capture a compaction's recovery records, including interrupted work.
    PlanCompactionRetirement(OperationRetirementArgs),
    /// End compaction recovery; preserve selected representations and physical files.
    RetireCompaction(PlanArg),
    /// Stop an unfinished operation; preserve its completed phases and retained files.
    Abandon {
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        operation: String,
        #[arg(long)]
        reason: String,
    },
    /// Resolve the current immutable release pin.
    Latest(DatasetArg),
    /// Resolve an immutable historical release by its operation identity.
    Release {
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        version: String,
    },
    /// Create or resume an authorized immutable flat Parquet export.
    Export(SpecArg),
    /// Resolve one export channel to its immutable file pin.
    LatestExport {
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        channel: String,
    },
    /// Resolve a completed historical export by its stable operation identity.
    ExportPin {
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        operation: String,
    },
    /// Stream an exact retained flat export as Arrow IPC with configured credentials.
    ReadExport {
        #[arg(long)]
        pin: PathBuf,
        #[arg(long)]
        output: PathBuf,
    },
    /// Rewrite selected files while preserving their exact logical values.
    Compact(SpecArg),
    /// Rewrite superseded lifecycle revisions behind the active protected release.
    CompactLifecycle(DatasetArg),
    /// Retain a configured catalog image and its required immutable objects.
    CreateRestorePoint {
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        point: String,
    },
    /// Restore catalog registrations into an explicitly quiescent fresh remote generation.
    #[cfg(feature = "remote")]
    RestoreRemote {
        #[arg(long)]
        point: PathBuf,
        /// Same object scope and fresh generation; credentials are environment references.
        #[arg(long)]
        target: PathBuf,
        #[arg(long)]
        allow_unregistered_import: bool,
        /// Stream every immutable object via GET to verify full BLAKE3 digests during restore.
        #[arg(long)]
        deep_audit: bool,
    },
    /// Restore an exact local point while excluding every live workspace actor.
    RestoreLocal {
        #[arg(long)]
        point: PathBuf,
        /// Permit a completed backup when current catalog registration is unavailable.
        #[arg(long)]
        allow_unregistered_import: bool,
    },
    /// Prove that target follows prior on accepted history, without reading payloads.
    CheckSuccession {
        #[arg(long)]
        prior: PathBuf,
        #[arg(long)]
        target: PathBuf,
    },
    /// Seal a producer generation's exact accepted versions once.
    SealGeneration(SpecArg),
    /// Capture admissible input versions and the producer seals they require.
    CaptureInputs(SpecArg),
    /// Record omitted source-field dependencies for one exact scalar definition.
    CorrectDependencies(SpecArg),
    /// Verify retained input relationships without opening the catalog or payloads.
    VerifyInputs {
        #[arg(long)]
        coverage: PathBuf,
    },
    /// Explain retained native join work over exact input versions.
    PlanRefresh(SpecArg),
    /// Run or resume a native equality join with contributor evidence.
    Refresh(SpecArg),
    /// Plan complete key replacements and deletions against an exact base.
    PlanUpdate(SpecArg),
    /// Apply or resume an update using its stable operation identity.
    Update(SpecArg),
    /// Plan receipt changes for exact source occurrences.
    PlanEvidence(SpecArg),
    /// Apply or resume receipt changes without recomputing values.
    Evidence(SpecArg),
    /// Plan a schema edit against an exact selected source.
    PlanSchema(SpecArg),
    /// Rename, reorder or hide existing root fields and select the new definition.
    Schema(SpecArg),
    /// Explain completed and pending computed field-group files.
    PlanBackfill(SpecArg),
    /// Compute or resume an independent scalar field group.
    Backfill(SpecArg),
    /// Explain bounded catch-up and cutover work for a continuous field group.
    PlanContinuousBackfill(SpecArg),
    /// Compute or resume a field group while source admissions advance.
    ContinuousBackfill(SpecArg),
    /// Stream a pinned combined view as Arrow IPC.
    ReadCombined(ReleaseOutputArgs),
    /// Stream exact contributor pairs as Arrow IPC without the producer catalog.
    ReadEvidence(ReleaseOutputArgs),
    /// Stream exact receipt values as Arrow IPC without the producer catalog.
    ReadReceipts(ReleaseOutputArgs),
    /// Stream source values and stable occurrence keys from the local host.
    ReadOccurrences(ReleaseOutputArgs),
    /// Stream source rows matching a bounded set of scalar keys as Arrow IPC.
    ReadKeys {
        #[arg(long)]
        release: PathBuf,
        #[arg(long)]
        spec: PathBuf,
        #[arg(long)]
        output: PathBuf,
    },
    /// Compare complete pinned results, preserving duplicate row counts.
    Compare {
        #[arg(long)]
        before: PathBuf,
        #[arg(long)]
        after: PathBuf,
        #[arg(long, default_value = "source")]
        group: String,
        /// Comparison identity mode (`values` or `occurrences`).
        #[arg(long, value_enum, alias = "mode")]
        identity: Option<CliComparisonIdentity>,
        /// Compare stable source occurrences instead of row values.
        #[arg(long)]
        occurrences: bool,
        /// Reconstruct the comparison from the complete endpoints.
        #[arg(long)]
        force_full: bool,
    },
    /// Stream row changes and their exact comparison description as Arrow IPC.
    Changes {
        #[arg(long)]
        before: PathBuf,
        #[arg(long)]
        after: PathBuf,
        #[arg(long)]
        output: PathBuf,
        #[arg(long, default_value = "source")]
        group: String,
        /// Comparison identity mode (`values` or `occurrences`).
        #[arg(long, value_enum, alias = "mode")]
        identity: Option<CliComparisonIdentity>,
        /// Compare row values instead of stable source occurrences.
        #[arg(long)]
        values: bool,
        /// Reconstruct the comparison from the complete endpoints.
        #[arg(long)]
        force_full: bool,
    },
    /// Invalidate pending reuse and preserve the reason.
    Invalidate {
        #[arg(long)]
        dataset: String,
        #[arg(long)]
        reason: String,
        #[arg(long)]
        definition: Option<String>,
    },
    /// Verify a release pin without opening the producer catalog.
    Verify {
        #[arg(long)]
        release: PathBuf,
        /// Hash every payload and reconstruct derived results.
        #[arg(long)]
        deep: bool,
    },
    /// Stream a pinned group as Arrow IPC; remote mode uses the configured host.
    Read {
        #[arg(long)]
        release: PathBuf,
        #[arg(long)]
        output: PathBuf,
        #[arg(long, default_value = "source")]
        group: String,
    },
    /// Serve the loopback API over the configured execution host.
    Serve {
        #[arg(long, default_value = "127.0.0.1:7391")]
        bind: SocketAddr,
        /// Create a private readiness record after binding; never overwrite a path.
        #[arg(long)]
        ready_file: Option<PathBuf>,
        /// Stop HTTP intake and drain owned work when the caller closes stdin.
        #[arg(long)]
        shutdown_on_stdin_eof: bool,
    },
    /// Stream a projected string column from Parquet into an atomic N-Quads file.
    ExportNquads {
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        output: PathBuf,
        #[arg(long, default_value = "nquad")]
        column: String,
    },
    /// Serve the persistent JSON-lines catalog owner worker over stdin and stdout.
    OwnerWorker,
    /// Inspect an external Parquet dataset without downloading row groups.
    InspectExternal {
        #[arg(long)]
        path: String,
        #[arg(long)]
        etag: Option<String>,
        #[arg(long)]
        permit_root: Vec<PathBuf>,
    },
    /// Execute a disjoint overlay query across local active and remote observed shards.
    OverlayQuery {
        #[arg(long)]
        local: PathBuf,
        #[arg(long = "remote-shard", alias = "remote-observed")]
        remote_shards: Vec<String>,
        #[arg(long, default_value = "id")]
        key: String,
        #[arg(long)]
        tombstone: Option<String>,
        #[arg(long)]
        alias: Vec<String>,
        #[arg(long)]
        sql: String,
    },
}

#[cfg(feature = "test-util")]
#[derive(Clone, Copy, Debug, clap::ValueEnum)]
enum PausedOperation {
    Build,
    Update,
    Evidence,
    Backfill,
    ContinuousBackfill,
    Refresh,
    Schema,
    Removal,
    Export,
    Compaction,
}

/// The soft open-file limit the CLI asks for, when the hard limit allows it.
///
/// A model build holds a few hundred files at once: 56 inputs with 77
/// JSON-lines files, 46 outputs, and the scratch and spill files of its
/// retained steps. That is over the 256 that launchd grants a scheduled job
/// and far under this number, which is the one the pipeline's nightly driver
/// already asks for, so the driver's own raise can go without changing the
/// limit in force. It is a number and not "as high as the hard limit"
/// because launchd's hard limit is unlimited, and code that sizes a table or
/// a close-loop by the soft limit does badly with an unlimited one.
const OPEN_FILES: u64 = 65_536;

/// What the CLI asks for once, if the kernel refuses [`OPEN_FILES`].
///
/// It is `OPEN_MAX` in macOS's `<sys/syslimits.h>`, the value Apple's
/// setrlimit(2) tells callers to stay at or under, and the pipeline's nightly
/// driver falls back to the same number. No kernel has been seen to refuse:
/// macOS 26.6 accepted every value when measured on 2026-11-10.
const OPEN_FILES_FALLBACK: u64 = 10_240;

/// Raises the soft open-file limit to [`OPEN_FILES`] or the hard limit, whichever is lower.
///
/// The hard limit is never changed and nothing is lowered: a soft limit
/// already at or above the target stays. A kernel that refuses leaves the
/// limit as it was, which is not an error: the job may still fit.
///
/// Returns the limits in force afterwards, read back from the kernel.
fn raise_open_file_limit() -> Rlimit {
    let limit = getrlimit(Resource::Nofile);
    if let Some(soft) = limit.current {
        raise_toward(soft, limit.maximum, |wanted| {
            let wanted = Rlimit {
                current: Some(wanted),
                maximum: limit.maximum,
            };
            setrlimit(Resource::Nofile, wanted).is_ok()
        });
    }
    getrlimit(Resource::Nofile)
}

/// Asks `set` for the target and, if refused, once for [`OPEN_FILES_FALLBACK`].
///
/// The target is [`OPEN_FILES`], or `hard` when that is lower; `None` is an
/// unlimited hard limit. `set` says whether the kernel accepted a value. The
/// fallback is asked for only when it is a raise and under the target.
fn raise_toward(soft: u64, hard: Option<u64>, mut set: impl FnMut(u64) -> bool) {
    let target = hard.map_or(OPEN_FILES, |hard| hard.min(OPEN_FILES));
    if soft >= target || set(target) {
        return;
    }
    if soft < OPEN_FILES_FALLBACK && OPEN_FILES_FALLBACK < target {
        set(OPEN_FILES_FALLBACK);
    }
}

fn main() -> anyhow::Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(12)
        .thread_stack_size(8 * 1024 * 1024)
        .enable_all()
        .build()?
        .block_on(async_main())
}

async fn async_main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "docspec=info".into()),
        )
        .init();
    let open_files = raise_open_file_limit();
    tracing::debug!(soft = ?open_files.current, hard = ?open_files.maximum, "open-file limit");
    let cli = Cli::parse_from(normalize_cli_args(std::env::args_os()));
    check_startup(&cli)?;
    if matches!(
        &cli.command,
        Command::Job(_)
            | Command::JobPlan(_)
            | Command::PrepareJob(_)
            | Command::ManagedBuild(_)
            | Command::ManagedJob(_)
            | Command::JobPublicationIntent(_)
            | Command::RemotePublication(_)
            | Command::AdoptJobProducerDefinition(_)
            | Command::ReadVersion(_)
    ) && cli.limits.is_none()
    {
        return Err(docspec::Error::refusal(
            "invalid_budget",
            "execution profile requires --limits for its execution host",
        )
        .into());
    }
    let parsed_limits: Option<Limits> = cli.limits.map(read_json).transpose()?;
    #[cfg(feature = "remote")]
    let explicit_limits = parsed_limits.is_some();
    let limits: Limits = parsed_limits.clone().unwrap_or_default();
    match cli.command {
        #[cfg(feature = "remote")]
        Command::CreateFile(SpecArg { spec }) => {
            let path = cli.remote.ok_or_else(|| {
                docspec::Error::refusal("remote_config", "create-file requires --remote")
            })?;
            if !explicit_limits {
                return Err(docspec::Error::refusal(
                    "invalid_budget",
                    "create-file requires --limits",
                )
                .into());
            }
            let config = read_remote_config(path)?;
            let objects = storage::remote::remote_objects(
                &config.owned_prefix,
                config.properties,
                config.secret_env,
            )?;
            let spec: storage::remote::objects::FileUpload = read_json(spec)?;
            let result = objects
                .create_file(&spec, &docspec::budget::Budget::new(limits)?)
                .await?;
            print_json(
                &serde_json::json!({"result":result,"destination":spec.destination,"sha256":spec.sha256,"md5":spec.md5,"size":spec.size}),
            )?;
        }
        Command::JobPlan(SpecArg { spec }) => {
            let spec: docspec::job::JobPlanSpec = read_json(spec)?;
            match spec.prepare(limits).await {
                Ok(result) => print_json(&result)?,
                Err(error) => {
                    print_json(&serde_json::json!({
                        "status": "failed",
                        "error": {"code": error.code(), "message": error.message()},
                    }))?;
                    return Err(error.into());
                }
            }
        }
        Command::PrepareJob(SpecArg { spec }) => {
            let spec: docspec::job::PrepareJobSpec = read_json(spec)?;
            match spec.prepare(limits).await {
                Ok(result) => print_json(&result)?,
                Err(error) => {
                    print_json(&serde_json::json!({
                        "status": "failed",
                        "profile": "urn:docspec:job:schema-only:1",
                        "execution": "not_run",
                        "error": {"code": error.code(), "message": error.message()},
                    }))?;
                    return Err(error.into());
                }
            }
        }
        Command::Job(SpecArg { spec }) => {
            let (spec, spec_sha256) = read_json_with_sha256::<docspec::job::JobSpec>(spec)?;
            #[cfg(feature = "remote")]
            let result = if let Some(path) = &cli.remote {
                let config = read_remote_config(path.clone())?;
                let remote = storage::remote::remote_storage(
                    &config.owned_prefix,
                    config.properties,
                    config.secret_env,
                )
                .await?;
                spec.run_with_remote_and_spec_sha256(limits, remote, spec_sha256)
                    .await
            } else {
                spec.run_with_spec_sha256(limits, spec_sha256).await
            };
            #[cfg(not(feature = "remote"))]
            let result = spec.run_with_spec_sha256(limits, spec_sha256).await;
            match result {
                Ok(result) => print_json(&result)?,
                Err(failure) => {
                    print_json(&failure.report())?;
                    return Err(failure.into());
                }
            }
        }
        Command::Hash { input } => {
            let (digest, bytes) = storage::digest(&input)?;
            print_json(&serde_json::json!({"digest": digest, "bytes": bytes}))?;
        }
        Command::Verify { release, deep } => {
            let release: ReleasePin = read_json(release)?;
            let level = if deep {
                VerificationLevel::Deep
            } else {
                VerificationLevel::Routine
            };
            let report = verify_release_at(&release, limits, level).await?;
            print_json(
                &serde_json::json!({"verified": true, "release": release.id, "checks": report}),
            )?;
        }
        Command::VerifyInputs { coverage } => {
            verify_input_coverage(&read_json::<InputCoverage>(coverage)?, limits).await?;
            print_json(&serde_json::json!({"relationships_verified": true}))?;
        }
        Command::RestoreLocal {
            point,
            allow_unregistered_import,
        } => {
            let restored = Engine::restore_local(
                &cli.workspace,
                &read_json::<RestorePointRef>(point)?,
                limits,
                allow_unregistered_import,
            )
            .await?;
            print_json(&restored)?;
        }
        command @ (Command::Read { .. } | Command::ReadEvidence(_) | Command::ReadReceipts(_))
            if cli.remote.is_none() =>
        {
            let (release, output, group, receipts) = match command {
                Command::Read {
                    release,
                    output,
                    group,
                } => (release, output, Some(group), false),
                Command::ReadEvidence(ReleaseOutputArgs { release, output }) => {
                    (release, output, None, false)
                }
                Command::ReadReceipts(ReleaseOutputArgs { release, output }) => {
                    (release, output, None, true)
                }
                _ => unreachable!(),
            };
            let release: ReleasePin = read_json(release)?;
            let budget = Budget::new(limits)?;
            let stream = if let Some(group) = group {
                read_group(&release, &group, &budget).await?
            } else if receipts {
                read_receipts(&release, &budget).await?
            } else {
                read_evidence(&release, &budget).await?
            };
            write_stream(output, stream).await?;
        }
        Command::ExportNquads {
            input,
            output,
            column,
        } => match docspec::nquads::export_nquads(&input, &output, &column, &limits).await {
            Ok(result) => {
                serde_json::to_writer(std::io::stdout(), &result)?;
                println!();
            }
            Err(error) => {
                serde_json::to_writer(
                    std::io::stdout(),
                    &serde_json::json!({
                        "status": "failed",
                        "error": {"code": error.code(), "message": error.message()},
                    }),
                )?;
                println!();
                return Err(error.into());
            }
        },
        Command::OwnerWorker => {
            let handle = tokio::runtime::Handle::current();
            tokio::task::spawn_blocking(move || {
                docspec::owner_worker::serve_stdio(parsed_limits, handle)
            })
            .await??;
        }
        Command::InspectExternal {
            path,
            etag,
            permit_root,
        } => {
            let res = docspec::storage::external_overlay::inspect_external(
                &path,
                etag.as_deref(),
                &permit_root,
            )
            .await?;
            println!("{}", serde_json::to_string_pretty(&res)?);
        }
        Command::OverlayQuery {
            local,
            remote_shards,
            key,
            tombstone,
            alias,
            sql,
        } => {
            let mut column_aliases = std::collections::BTreeMap::new();
            for a in alias {
                if let Some((target, remote_c)) = a.split_once('=') {
                    column_aliases.insert(target.to_string(), remote_c.to_string());
                }
            }
            struct AutoCleanDir(std::path::PathBuf);
            impl Drop for AutoCleanDir {
                fn drop(&mut self) {
                    let _ = std::fs::remove_dir_all(&self.0);
                }
            }
            let temp_path =
                std::env::temp_dir().join(format!("docspec-overlay-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&temp_path)?;
            let temp_dir = AutoCleanDir(temp_path);
            let mut staged_remote_specs = Vec::new();

            for (idx, p) in remote_shards.into_iter().enumerate() {
                let local_path = if p.starts_with("http://") || p.starts_with("https://") {
                    let bytes =
                        docspec::storage::external_overlay::fetch_remote_parquet_bytes(&p, None)
                            .await?;
                    let staged_path = temp_dir.0.join(format!("staged_remote_{idx}.parquet"));
                    std::fs::write(&staged_path, &bytes)?;
                    staged_path.to_string_lossy().to_string()
                } else {
                    p
                };
                let mut partition_bounds = std::collections::BTreeMap::new();
                if let Ok(insp) =
                    docspec::storage::external_overlay::inspect_external(&local_path, None, &[])
                        .await
                {
                    partition_bounds = insp.partition_bounds;
                }
                staged_remote_specs.push(docspec::storage::external_overlay::RemoteShardSpec {
                    path: local_path,
                    role: "external-observed".to_string(),
                    footer_sha256: None,
                    etag: None,
                    stat_sig: None,
                    partition_bounds,
                });
            }

            let provider = docspec::storage::external_overlay::OverlayDisjointUnionProvider::new(
                local.clone(),
                key,
                tombstone,
                staged_remote_specs,
                column_aliases,
            );

            let (disjoint, overlap) = provider.classify_shards()?;

            let ctx = datafusion::prelude::SessionContext::new();
            ctx.register_parquet(
                "local_active",
                local.to_str().ok_or_else(|| {
                    docspec::Error::refusal("invalid_path", "local path is not valid utf-8")
                })?,
                datafusion::prelude::ParquetReadOptions::default(),
            )
            .await?;

            for (i, shard) in disjoint.iter().enumerate() {
                ctx.register_parquet(
                    &format!("remote_disjoint_{i}"),
                    &shard.path,
                    datafusion::prelude::ParquetReadOptions::default(),
                )
                .await?;
            }

            for (i, shard) in overlap.iter().enumerate() {
                ctx.register_parquet(
                    &format!("remote_overlap_{i}"),
                    &shard.path,
                    datafusion::prelude::ParquetReadOptions::default(),
                )
                .await?;
            }

            let local_table = ctx.table("local_active").await?;
            let schema = local_table.schema();
            let col_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();

            let overlay_sql = provider.build_disjoint_overlay_sql("overlay", &col_names)?;
            let overlay_df = ctx.sql(&overlay_sql).await?;
            ctx.register_table("overlay", overlay_df.into_view())?;

            let df = ctx.sql(&sql).await?;
            let batches = df.collect().await?;
            let stdout = std::io::stdout();
            let mut handle = stdout.lock();
            let mut writer = arrow::json::ArrayWriter::new(&mut handle);
            for batch in &batches {
                writer.write(batch)?;
            }
            writer.finish()?;
            println!();
        }
        command => {
            let engine = if let Some(path) = &cli.snapshot_source {
                open_snapshot_source_engine(&cli.workspace, path, limits).await?
            } else {
                open_engine(&cli.workspace, limits, cli.remote.as_deref()).await?
            };
            execute_engine_command(&cli.workspace, cli.remote.is_some(), engine, command).await?;
        }
    }
    Ok(())
}

async fn execute_engine_command(
    workspace: &std::path::Path,
    has_remote: bool,
    engine: Engine,
    command: Command,
) -> anyhow::Result<()> {
    match command {
        #[cfg(feature = "test-util")]
        Command::PauseAfter { spec, phase, kind } => {
            let result = match kind {
                PausedOperation::Build => engine
                    .run_until(&read_json(spec)?, &phase)
                    .await
                    .map(|_| ()),
                PausedOperation::Update => engine
                    .update_until(&read_json(spec)?, &phase)
                    .await
                    .map(|_| ()),
                PausedOperation::Evidence => engine
                    .evidence_until(&read_json(spec)?, &phase)
                    .await
                    .map(|_| ()),
                PausedOperation::Schema => engine
                    .schema_until(&read_json(spec)?, &phase)
                    .await
                    .map(|_| ()),
                PausedOperation::Backfill => engine
                    .backfill_until(&read_json(spec)?, &phase)
                    .await
                    .map(|_| ()),
                PausedOperation::ContinuousBackfill => engine
                    .continuous_backfill_until(&read_json(spec)?, &phase)
                    .await
                    .map(|_| ()),
                PausedOperation::Refresh => engine
                    .refresh_until(&read_json(spec)?, &phase)
                    .await
                    .map(|_| ()),
                PausedOperation::Removal => engine
                    .removal_until(&read_json(spec)?, &phase)
                    .await
                    .map(|_| ()),
                PausedOperation::Export => engine
                    .export_until(&read_json(spec)?, &phase)
                    .await
                    .map(|_| ()),
                PausedOperation::Compaction => engine
                    .compact_until(&read_json(spec)?, &phase)
                    .await
                    .map(|_| ()),
            };
            match result {
                Err(error) if error.code() == "injected_failure" => {
                    eprintln!("DOCSPEC_TEST_PAUSED");
                    std::future::pending::<()>().await;
                }
                Err(error) => return Err(error.into()),
                Ok(_) => anyhow::bail!("requested phase did not interrupt"),
            }
        }
        Command::Init => {
            let catalog = if has_remote {
                "iceberg-rest"
            } else {
                "iceberg-sql"
            };
            print_json(
                &serde_json::json!({"workspace": workspace, "catalog": catalog, "lifecycle": "iceberg"}),
            )?;
        }
        Command::Plan(SpecArg { spec }) => {
            print_json(&engine.plan(&read_json::<RunSpec>(spec)?).await?)?
        }
        Command::ManagedJob(SpecArg { spec }) => {
            let bytes = read_job_metadata(spec, engine.limits().max_metadata_bytes)?;
            #[derive(serde::Deserialize)]
            struct Identity {
                dataset: Id,
                operation: Id,
            }
            let identity: Identity = serde_json::from_slice(&bytes)?;
            match engine.managed_job_bytes(bytes).await {
                Ok(result) => print_json(&result)?,
                Err(error) => {
                    let completed = engine
                        .managed_job(ManagedJobCommand::Inspect {
                            dataset: identity.dataset,
                            operation: identity.operation,
                        })
                        .await
                        .ok();
                    print_json(
                        &serde_json::json!({"status":"failed","completed":completed,"error":{"code":error.code(),"message":error.message()}}),
                    )?;
                    return Err(error.into());
                }
            }
            engine.shutdown().await?;
        }
        Command::ReadJobWitness {
            spec,
            output,
            verify_only,
        } => {
            use base64::Engine as _;

            let witness: docspec::evidence::JobArtifactWitness = read_json(spec)?;
            if verify_only {
                engine.verify_job_witness(&witness).await?;
                print_json(&serde_json::json!({
                    "verified": true,
                    "reference": witness.reference,
                    "sha256": witness.sha256,
                }))?;
            } else if let Some(path) = output {
                engine.stream_job_witness_to_path(&witness, &path).await?;
                print_json(&serde_json::json!({
                    "verified": true,
                    "reference": witness.reference,
                    "sha256": witness.sha256,
                    "output": path,
                }))?;
            } else {
                const MAX_STDOUT_RAW_BYTES: usize = 4 * 1024 * 1024;
                if witness.reference.bytes > MAX_STDOUT_RAW_BYTES as u64 {
                    return Err(docspec::Error::refusal(
                        "metadata_capacity",
                        "witness exceeds bounded stdout read cap; pass --output or --verify-only",
                    )
                    .into());
                }
                let bytes = engine.read_job_witness(&witness).await?;
                if bytes.len() > MAX_STDOUT_RAW_BYTES {
                    return Err(docspec::Error::refusal(
                        "metadata_capacity",
                        "witness exceeds bounded stdout read cap; pass --output or --verify-only",
                    )
                    .into());
                }
                let bytes_base64 = base64::engine::general_purpose::STANDARD.encode(&bytes);
                print_json(&serde_json::json!({
                    "verified": true,
                    "reference": witness.reference,
                    "sha256": witness.sha256,
                    "bytes_base64": bytes_base64,
                }))?;
            }
            engine.shutdown().await?;
        }
        Command::JobPublicationIntent(SpecArg { spec }) => {
            let bytes = read_job_metadata(spec, engine.limits().max_metadata_bytes)?;
            match engine.job_publication_intent_bytes(bytes).await {
                Ok(result) => print_json(&result)?,
                Err(error) => {
                    print_json(
                        &serde_json::json!({"status":"failed","error":{"code":error.code(),"message":error.message()}}),
                    )?;
                    return Err(error.into());
                }
            }
            engine.shutdown().await?;
        }
        Command::RemotePublication(SpecArg { spec }) => {
            let bytes = read_job_metadata(spec, engine.limits().max_metadata_bytes)?;
            match engine.remote_publication_bytes(bytes).await {
                Ok(result) => print_json(&result)?,
                Err(error) => {
                    print_json(
                        &serde_json::json!({"status":"failed","error":{"code":error.code(),"message":error.message()}}),
                    )?;
                    return Err(error.into());
                }
            }
            engine.shutdown().await?;
        }
        Command::AdoptJobProducerDefinition(SpecArg { spec }) => {
            let bytes = read_job_metadata(spec, engine.limits().max_metadata_bytes)?;
            print_json(&engine.adopt_job_producer_definition_bytes(bytes).await?)?;
            engine.shutdown().await?;
        }
        Command::ManagedBuild(SpecArg { spec }) => {
            let request = read_json::<ManagedBuildCommand>(spec)?;
            let (dataset, operation) = request.identity();
            let reconcile = ManagedBuildCommand::Inspect {
                dataset: dataset.clone(),
                operation: operation.clone(),
            };
            match engine.managed_build(request).await {
                Ok(result) => print_json(&result)?,
                Err(error) => {
                    let completed = engine.managed_build(reconcile).await.ok();
                    print_json(&serde_json::json!({
                        "status": "failed",
                        "completed": completed,
                        "error": {"code": error.code(), "message": error.message()},
                    }))?;
                    return Err(error.into());
                }
            }
            engine.shutdown().await?;
        }
        Command::ReadVersion(SpecArg { spec }) => {
            let request: NativeVersionRead = read_json(spec)?;
            let receipt = engine
                .write_source_version(&request.version, std::io::stdout())
                .await?;
            let file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(request.receipt_path)?;
            serde_json::to_writer(file, &receipt)?;
            engine.shutdown().await?;
        }
        Command::Run(SpecArg { spec }) | Command::Resume(SpecArg { spec }) => {
            print_json(&engine.run(&read_json::<RunSpec>(spec)?).await?)?
        }
        Command::Inspect(DatasetArg { dataset }) => {
            print_json(&engine.inspect(&Id::new(dataset)?).await?)?
        }
        Command::InspectChanges { version } => print_json(
            &engine
                .change_certificate(&read_json::<VersionRef>(version)?)
                .await?,
        )?,
        Command::InspectRetention { objects } => print_json(
            &engine
                .inspect_retention(&read_json::<Vec<ObjectRef>>(objects)?)
                .await?,
        )?,
        Command::PlanRemoval {
            dataset,
            removal,
            objects,
            reason,
        } => {
            let plan = engine
                .plan_removal(
                    &Id::new(dataset)?,
                    &Id::new(removal)?,
                    &read_json::<Vec<ObjectRef>>(objects)?,
                    &reason,
                )
                .await?;
            print_json(&plan)?;
        }
        Command::PlanExportStageRemoval {
            dataset,
            removal,
            operation,
            reason,
        } => {
            let plan = engine
                .plan_export_stage_removal(
                    &Id::new(dataset)?,
                    &Id::new(removal)?,
                    &Id::new(operation)?,
                    &reason,
                )
                .await?;
            print_json(&plan)?;
        }
        Command::PlanExportFileRemoval {
            dataset,
            removal,
            operation,
            file,
            reason,
        } => {
            let plan = engine
                .plan_export_file_removal(
                    &Id::new(dataset)?,
                    &Id::new(removal)?,
                    &Id::new(operation)?,
                    &Id::new(file)?,
                    &reason,
                )
                .await?;
            print_json(&plan)?;
        }
        Command::PlanExportRetirement(args) => {
            let (ds, ret, op) = args.ids()?;
            print_json(
                &engine
                    .plan_export_retirement(&ds, &ret, &op, &args.reason)
                    .await?,
            )?;
        }
        Command::RetireExport(PlanArg { plan }) => {
            print_json(&engine.retire_export(&read_json(plan)?).await?)?
        }
        Command::RemoveObjects(PlanArg { plan }) => {
            print_json(&engine.remove_objects(&read_json(plan)?).await?)?
        }
        #[cfg(feature = "remote")]
        Command::PrepareRemoteRemoval(PlanArg { plan }) => {
            print_json(&engine.prepare_remote_removal(&read_json(plan)?).await?)?
        }
        #[cfg(feature = "remote")]
        Command::ResumeRemoteRemoval {
            dataset,
            removal,
            authority,
        } => {
            let cfg =
                read_json::<docspec::storage::remote::objects::RemoteRemovalConfig>(authority)?
                    .resolve()?;
            print_json(
                &engine
                    .resume_removal_remote(&Id::new(dataset)?, &Id::new(removal)?, cfg)
                    .await?,
            )?;
        }
        Command::InspectRemoval(DatasetRemovalArgs { dataset, removal }) => print_json(
            &engine
                .inspect_removal(&Id::new(dataset)?, &Id::new(removal)?)
                .await?,
        )?,
        Command::ResumeRemoval(DatasetRemovalArgs { dataset, removal }) => print_json(
            &engine
                .resume_removal(&Id::new(dataset)?, &Id::new(removal)?)
                .await?,
        )?,
        Command::PlanPhaseRetirement {
            dataset,
            retirement,
            keys,
            reason,
        } => {
            let plan = engine
                .plan_phase_retirement(
                    &Id::new(dataset)?,
                    &Id::new(retirement)?,
                    &read_json::<Vec<String>>(keys)?,
                    &reason,
                )
                .await?;
            print_json(&plan)?;
        }
        Command::RetirePhases(PlanArg { plan }) => {
            print_json(&engine.retire_phases(&read_json(plan)?).await?)?
        }
        Command::PlanChangeRetirement {
            dataset,
            retirement,
            versions,
            reason,
        } => {
            let plan = engine
                .plan_change_retirement(
                    &Id::new(dataset)?,
                    &Id::new(retirement)?,
                    &read_json::<Vec<Id>>(versions)?,
                    &reason,
                )
                .await?;
            print_json(&plan)?;
        }
        Command::RetireChanges(PlanArg { plan }) => {
            print_json(&engine.retire_changes(&read_json(plan)?).await?)?
        }
        Command::PlanRestorePointRetirement {
            dataset,
            retirement,
            points,
            reason,
        } => {
            let plan = engine
                .plan_restore_point_retirement(
                    &Id::new(dataset)?,
                    &Id::new(retirement)?,
                    &read_json::<Vec<Id>>(points)?,
                    &reason,
                )
                .await?;
            print_json(&plan)?;
        }
        Command::RetireRestorePoints(PlanArg { plan }) => {
            print_json(&engine.retire_restore_points(&read_json(plan)?).await?)?
        }
        Command::PlanGenerationRetirement {
            family,
            retirement,
            generation,
            reason,
        } => {
            let plan = engine
                .plan_generation_retirement(
                    &Id::new(family)?,
                    &Id::new(retirement)?,
                    &Id::new(generation)?,
                    &reason,
                )
                .await?;
            print_json(&plan)?;
        }
        Command::RetireGeneration(PlanArg { plan }) => {
            print_json(&engine.retire_generation(&read_json(plan)?).await?)?
        }
        Command::PlanGrantRetirement {
            owner,
            retirement,
            keys,
            reason,
        } => {
            let plan = engine
                .plan_grant_retirement(
                    &Id::new(owner)?,
                    &Id::new(retirement)?,
                    &read_json::<Vec<String>>(keys)?,
                    &reason,
                )
                .await?;
            print_json(&plan)?;
        }
        Command::RetireGrants(PlanArg { plan }) => {
            print_json(&engine.retire_grants(&read_json(plan)?).await?)?
        }
        Command::PlanAvailabilityRetirement(args) => {
            let (ds, ret, op) = args.ids()?;
            print_json(
                &engine
                    .plan_availability_retirement(&ds, &ret, &op, &args.reason)
                    .await?,
            )?;
        }
        Command::RetireAvailability(PlanArg { plan }) => {
            print_json(&engine.retire_availability(&read_json(plan)?).await?)?
        }
        Command::PlanPublicationIntentRetirement(args) => {
            let (ds, ret, op) = args.ids()?;
            print_json(
                &engine
                    .plan_publication_intent_retirement(&ds, &ret, &op, &args.reason)
                    .await?,
            )?;
        }
        Command::RetirePublicationIntent(PlanArg { plan }) => {
            print_json(&engine.retire_publication_intent(&read_json(plan)?).await?)?
        }
        Command::PlanOperationRetirement(args) => {
            let (ds, ret, op) = args.ids()?;
            print_json(
                &engine
                    .plan_operation_retirement(&ds, &ret, &op, &args.reason)
                    .await?,
            )?;
        }
        Command::RetireOperation(PlanArg { plan }) => {
            print_json(&engine.retire_operation(&read_json(plan)?).await?)?
        }
        Command::PlanCompactionRetirement(args) => {
            let (ds, ret, op) = args.ids()?;
            print_json(
                &engine
                    .plan_compaction_retirement(&ds, &ret, &op, &args.reason)
                    .await?,
            )?;
        }
        Command::RetireCompaction(PlanArg { plan }) => {
            print_json(&engine.retire_compaction(&read_json(plan)?).await?)?
        }
        Command::FenceOperations {
            dataset,
            expected_epoch,
        } => print_json(
            &engine
                .fence_operations(&Id::new(dataset)?, expected_epoch)
                .await?,
        )?,
        Command::Abandon {
            dataset,
            operation,
            reason,
        } => print_json(
            &engine
                .abandon(&Id::new(dataset)?, &Id::new(operation)?, &reason)
                .await?,
        )?,
        Command::PlanUpdate(SpecArg { spec }) => {
            print_json(&engine.plan_update(&read_json::<UpdateSpec>(spec)?).await?)?
        }
        Command::PlanRefresh(SpecArg { spec }) => print_json(
            &engine
                .plan_refresh(&read_json::<RefreshSpec>(spec)?)
                .await?,
        )?,
        Command::Refresh(SpecArg { spec }) => {
            print_json(&engine.refresh(&read_json::<RefreshSpec>(spec)?).await?)?
        }
        Command::Update(SpecArg { spec }) => {
            print_json(&engine.update(&read_json::<UpdateSpec>(spec)?).await?)?
        }
        Command::PlanEvidence(SpecArg { spec }) => print_json(
            &engine
                .plan_evidence(&read_json::<EvidenceSpec>(spec)?)
                .await?,
        )?,
        Command::Evidence(SpecArg { spec }) => print_json(
            &engine
                .update_evidence(&read_json::<EvidenceSpec>(spec)?)
                .await?,
        )?,
        Command::PlanSchema(SpecArg { spec }) => {
            print_json(&engine.plan_schema(&read_json::<SchemaSpec>(spec)?).await?)?
        }
        Command::Schema(SpecArg { spec }) => print_json(
            &engine
                .evolve_schema(&read_json::<SchemaSpec>(spec)?)
                .await?,
        )?,
        Command::PlanBackfill(SpecArg { spec }) => print_json(
            &engine
                .plan_backfill(&read_json::<BackfillSpec>(spec)?)
                .await?,
        )?,
        Command::Backfill(SpecArg { spec }) => {
            print_json(&engine.backfill(&read_json::<BackfillSpec>(spec)?).await?)?
        }
        Command::PlanContinuousBackfill(SpecArg { spec }) => print_json(
            &engine
                .plan_continuous_backfill(&read_json::<ContinuousBackfillSpec>(spec)?)
                .await?,
        )?,
        Command::ContinuousBackfill(SpecArg { spec }) => print_json(
            &engine
                .continuous_backfill(&read_json::<ContinuousBackfillSpec>(spec)?)
                .await?,
        )?,
        command @ (Command::ReadCombined(_) | Command::ReadOccurrences(_)) => {
            let (release, output, occurrences) = match command {
                Command::ReadCombined(ReleaseOutputArgs { release, output }) => {
                    (release, output, false)
                }
                Command::ReadOccurrences(ReleaseOutputArgs { release, output }) => {
                    (release, output, true)
                }
                _ => unreachable!(),
            };
            let release = read_json::<ReleasePin>(release)?;
            let stream = if occurrences {
                engine.read_source_occurrences(&release).await?
            } else {
                engine.read_combined(&release).await?
            };
            write_stream(output, stream).await?;
            engine.shutdown().await?;
        }
        Command::Latest(DatasetArg { dataset }) => {
            print_json(&engine.latest(&Id::new(dataset)?).await?)?
        }
        Command::Release { dataset, version } => print_json(
            &engine
                .release(&Id::new(dataset)?, &Id::new(version)?)
                .await?,
        )?,
        Command::Export(SpecArg { spec }) => {
            print_json(&engine.export(&read_json::<ExportSpec>(spec)?).await?)?
        }
        Command::LatestExport { dataset, channel } => print_json(
            &engine
                .latest_export(&Id::new(dataset)?, &Id::new(channel)?)
                .await?,
        )?,
        Command::ExportPin { dataset, operation } => print_json(
            &engine
                .export_pin(&Id::new(dataset)?, &Id::new(operation)?)
                .await?,
        )?,
        Command::Compact(SpecArg { spec }) => {
            print_json(&engine.compact(&read_json::<CompactionSpec>(spec)?).await?)?
        }
        Command::CompactLifecycle(DatasetArg { dataset }) => {
            print_json(&engine.compact_lifecycle(&Id::new(dataset)?).await?)?
        }
        Command::CreateRestorePoint { dataset, point } => print_json(
            &engine
                .create_restore_point(&Id::new(dataset)?, &Id::new(point)?)
                .await?,
        )?,
        #[cfg(feature = "remote")]
        Command::RestoreRemote {
            point,
            target,
            allow_unregistered_import,
            deep_audit,
        } => {
            let config = read_remote_config(target)?;
            let remote = storage::remote::remote_storage(
                &config.owned_prefix,
                config.properties,
                config.secret_env,
            )
            .await?;
            print_json(
                &engine
                    .restore_remote_with_audit(
                        &read_json(point)?,
                        remote,
                        allow_unregistered_import,
                        deep_audit,
                    )
                    .await?,
            )?;
        }
        Command::CheckSuccession { prior, target } => {
            let (prior, target): (ReleasePin, ReleasePin) = (read_json(prior)?, read_json(target)?);
            print_json(
                &engine
                    .prove_succession(&prior.version_ref(), &target.version_ref())
                    .await?,
            )?;
        }
        Command::SealGeneration(SpecArg { spec }) => {
            print_json(&engine.seal_generation(&read_json(spec)?).await?)?
        }
        Command::CaptureInputs(SpecArg { spec }) => {
            let inputs: std::collections::BTreeMap<Id, VersionRef> = read_json(spec)?;
            print_json(&engine.capture_inputs(&inputs).await?)?;
        }
        Command::CorrectDependencies(SpecArg { spec }) => {
            print_json(&engine.correct_dependencies(&read_json(spec)?).await?)?
        }
        Command::Compare {
            before,
            after,
            group,
            identity,
            occurrences,
            force_full,
        } => {
            let identity = identity.map_or(
                if occurrences {
                    ComparisonIdentity::Occurrences
                } else {
                    ComparisonIdentity::Values
                },
                ComparisonIdentity::from,
            );
            let options = ComparisonOptions {
                identity,
                force_full,
            };
            print_json(
                &engine
                    .compare_with_options(&read_json(before)?, &read_json(after)?, &group, &options)
                    .await?,
            )?
        }
        Command::Changes {
            before,
            after,
            output,
            group,
            identity,
            values,
            force_full,
        } => {
            let identity = identity.map_or(
                if values {
                    ComparisonIdentity::Values
                } else {
                    ComparisonIdentity::Occurrences
                },
                ComparisonIdentity::from,
            );
            let options = ComparisonOptions {
                identity,
                force_full,
            };
            let stream = engine
                .changes(&read_json(before)?, &read_json(after)?, &group, &options)
                .await?;
            write_stream(output, stream).await?;
            engine.shutdown().await?;
        }
        Command::Invalidate {
            dataset,
            reason,
            definition,
        } => print_json(
            &serde_json::json!({"eligibility": engine.invalidate(&Id::new(dataset)?, &reason, definition).await?}),
        )?,
        Command::Read {
            release,
            output,
            group,
        } => {
            let stream = engine.read_group(&read_json(release)?, &group).await?;
            write_stream(output, stream).await?;
            engine.shutdown().await?;
        }
        Command::ReadKeys {
            release,
            spec,
            output,
        } => {
            let stream = engine
                .read_keys(&read_json(release)?, &read_json(spec)?)
                .await?;
            write_stream(output, stream).await?;
            engine.shutdown().await?;
        }
        Command::ReadExport { pin, output } => {
            let stream = engine.read_export(&read_json(pin)?).await?;
            write_stream(output, stream).await?;
            engine.shutdown().await?;
        }
        Command::Serve {
            bind,
            ready_file,
            shutdown_on_stdin_eof,
        } => {
            serve_http(engine, bind, ready_file, shutdown_on_stdin_eof).await?;
        }
        _ => unreachable!("independent-reader commands handled before opening workspace"),
    }
    Ok(())
}

async fn serve_http(
    engine: Engine,
    bind: SocketAddr,
    ready_file: Option<PathBuf>,
    shutdown_on_stdin_eof: bool,
) -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind(bind).await?;
    let stdin_closed = if shutdown_on_stdin_eof {
        let (finished, closed) = tokio::sync::oneshot::channel();
        let _ = std::thread::Builder::new()
            .name("docspec-owner-stdin".into())
            .spawn(move || {
                let result = std::io::copy(&mut std::io::stdin().lock(), &mut std::io::sink());
                let _ = finished.send(result);
            })?;
        Some(closed)
    } else {
        None
    };
    if let Some(path) = ready_file {
        write_ready_file(&path, listener.local_addr()?)?;
    }
    let result = axum::serve(listener, docspec::http::router(engine.clone()))
        .with_graceful_shutdown(async move {
            let owner_closed = async move {
                if let Some(closed) = stdin_closed {
                    if let Ok(Err(error)) = closed.await {
                        tracing::warn!(name: "host.owner_stdin.failed", error = %error, "owner stdin read failed");
                    }
                } else {
                    std::future::pending::<()>().await;
                }
            };
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {},
                _ = owner_closed => {},
            }
        })
        .await;
    engine.shutdown().await?;
    result?;
    Ok(())
}

fn check_startup(cli: &Cli) -> docspec::Result<()> {
    if cli.snapshot_source.is_some() {
        #[cfg(not(feature = "remote"))]
        return Err(docspec::Error::refusal(
            "remote_feature",
            "snapshot sources require the remote feature",
        ));
        #[cfg(feature = "remote")]
        if !matches!(&cli.command, Command::ManagedJob(_)) {
            return Err(docspec::Error::refusal(
                "snapshot_source_config",
                "snapshot source configuration requires a local managed job",
            ));
        }
    }
    #[cfg(feature = "remote")]
    if matches!(&cli.command, Command::RestoreRemote { .. }) && cli.remote.is_none() {
        return Err(docspec::Error::refusal(
            "remote_config",
            "remote restore requires explicit source maintenance configuration",
        ));
    }
    if cli.remote.is_some() {
        #[cfg(not(feature = "remote"))]
        return Err(docspec::Error::refusal(
            "remote_feature",
            "remote startup requires the remote feature",
        ));
        #[cfg(feature = "remote")]
        if matches!(
            &cli.command,
            Command::Hash { .. }
                | Command::Verify { .. }
                | Command::VerifyInputs { .. }
                | Command::RestoreLocal { .. }
                | Command::ReadEvidence(_)
                | Command::ReadReceipts(_)
                | Command::JobPublicationIntent(_)
                | Command::PlanPublicationIntentRetirement(_)
                | Command::RetirePublicationIntent(_)
                | Command::ExportNquads { .. }
                | Command::OwnerWorker
                | Command::InspectExternal { .. }
                | Command::OverlayQuery { .. }
        ) || matches!(
            &cli.command,
            Command::Read { group, .. }
                | Command::Compare { group, .. }
                | Command::Changes { group, .. }
                if docspec::BackendCapability::for_group(group).local_only()
        ) {
            return Err(docspec::Error::refusal(
                "remote_command_unavailable",
                "this command uses unqualified independent local I/O; selected remote reads support the source group",
            ));
        }
    }
    if let Command::Serve { bind, .. } = &cli.command
        && !bind.ip().is_loopback()
    {
        return Err(docspec::Error::refusal(
            "hosted_access_unqualified",
            "hosted access is unqualified; bind to loopback",
        ));
    }
    Ok(())
}

#[cfg(feature = "remote")]
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoteConfig {
    owned_prefix: String,
    #[serde(default)]
    properties: std::collections::HashMap<String, String>,
    #[serde(default)]
    secret_env: std::collections::HashMap<String, String>,
}

#[cfg(feature = "remote")]
fn read_remote_config(path: PathBuf) -> docspec::Result<RemoteConfig> {
    read_json(path).map_err(|_| {
        docspec::Error::refusal(
            "remote_config",
            "remote startup configuration is unavailable, oversized or invalid",
        )
    })
}

async fn open_engine(
    workspace: &std::path::Path,
    limits: Limits,
    remote: Option<&std::path::Path>,
) -> anyhow::Result<Engine> {
    if let Some(path) = remote {
        #[cfg(feature = "remote")]
        {
            let config = read_remote_config(path.to_owned())?;
            let remote = storage::remote::remote_storage(
                &config.owned_prefix,
                config.properties,
                config.secret_env,
            )
            .await?;
            return Ok(Engine::with_remote(workspace, remote, limits).await?);
        }
        #[cfg(not(feature = "remote"))]
        {
            let _ = path;
            anyhow::bail!("remote_feature: remote startup requires the remote feature");
        }
    }
    Ok(Engine::open(workspace, limits).await?)
}

async fn open_snapshot_source_engine(
    workspace: &std::path::Path,
    path: &std::path::Path,
    limits: Limits,
) -> anyhow::Result<Engine> {
    #[cfg(feature = "remote")]
    {
        let config: storage::remote::SnapshotSourceConfig =
            read_json(path.to_owned()).map_err(|_| {
                docspec::Error::refusal(
                    "snapshot_source_config",
                    "snapshot source configuration is unavailable, oversized or invalid",
                )
            })?;
        Ok(Engine::open_with_snapshot_source(workspace, config, limits).await?)
    }
    #[cfg(not(feature = "remote"))]
    {
        let _ = (workspace, path, limits);
        anyhow::bail!("remote_feature: snapshot sources require the remote feature");
    }
}

async fn write_stream(
    output: PathBuf,
    mut stream: datafusion::physical_plan::SendableRecordBatchStream,
) -> anyhow::Result<()> {
    let file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(output)?;
    let mut writer =
        arrow::ipc::writer::StreamWriter::try_new(BufWriter::new(file), &stream.schema())?;
    while let Some(batch) = stream.try_next().await? {
        writer.write(&batch)?;
    }
    writer.finish()?;
    Ok(())
}

fn read_json<T: serde::de::DeserializeOwned>(path: PathBuf) -> anyhow::Result<T> {
    let file = File::open(path)?;
    anyhow::ensure!(
        file.metadata()?.len() <= 32 << 20,
        "metadata input exceeds 32 MiB"
    );
    Ok(serde_json::from_reader(BufReader::new(file))?)
}

fn read_json_with_sha256<T: serde::de::DeserializeOwned>(
    path: PathBuf,
) -> anyhow::Result<(T, String)> {
    use sha2::{Digest as _, Sha256};
    use std::io::Read as _;
    let file = File::open(path)?;
    let size = file.metadata()?.len();
    anyhow::ensure!(size <= 32 << 20, "metadata input exceeds 32 MiB");
    let mut bytes = Vec::with_capacity(size as usize);
    file.take(size.saturating_add(1)).read_to_end(&mut bytes)?;
    anyhow::ensure!(bytes.len() as u64 == size, "metadata input size changed");
    let digest = format!("{:x}", Sha256::digest(&bytes));
    let parsed = serde_json::from_slice(&bytes)?;
    Ok((parsed, digest))
}

fn read_job_metadata(path: PathBuf, limit: usize) -> anyhow::Result<Vec<u8>> {
    use std::io::Read as _;
    let file = File::open(path)?;
    let size = file.metadata()?.len();
    anyhow::ensure!(
        size <= limit as u64,
        "managed job metadata exceeds host allowance"
    );
    let mut bytes = Vec::with_capacity(size as usize);
    file.take(size.saturating_add(1)).read_to_end(&mut bytes)?;
    anyhow::ensure!(
        bytes.len() as u64 == size,
        "managed job metadata size changed"
    );
    Ok(bytes)
}

fn print_json(value: &impl serde::Serialize) -> anyhow::Result<()> {
    serde_json::to_writer_pretty(std::io::stdout(), value)?;
    println!();
    Ok(())
}

fn write_ready_file(path: &std::path::Path, address: SocketAddr) -> anyhow::Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        let parent = path
            .parent()
            .ok_or_else(|| anyhow::anyhow!("ready file needs a private parent directory"))?;
        anyhow::ensure!(
            std::fs::metadata(parent)?.permissions().mode() & 0o077 == 0,
            "ready file needs a private parent directory"
        );
        options.mode(0o600);
    }
    let mut output = BufWriter::new(options.open(path)?);
    serde_json::to_writer(
        &mut output,
        &serde_json::json!({
            "protocol": "docspec-loopback", "version": docspec::http::PROTOCOL_VERSION,
            "capabilities": ["request-deadline", "owned-stdin-eof"],
            "pid": std::process::id(), "address": address,
        }),
    )?;
    output.flush()?;
    Ok(())
}

#[cfg(test)]
mod open_file_limit_tests {
    use super::{OPEN_FILES, OPEN_FILES_FALLBACK, raise_toward};

    /// Runs `raise_toward` against a kernel that accepts at most `ceiling`.
    ///
    /// Returns the soft limit left in force and every value asked for.
    fn kernel(soft: u64, hard: Option<u64>, ceiling: u64) -> (u64, Vec<u64>) {
        let mut in_force = soft;
        let mut asked = Vec::new();
        raise_toward(soft, hard, |wanted| {
            asked.push(wanted);
            let accepted = wanted <= ceiling;
            if accepted {
                in_force = wanted;
            }
            accepted
        });
        (in_force, asked)
    }

    #[test]
    fn an_unlimited_hard_limit_gives_the_stated_number_not_unlimited() {
        assert_eq!(kernel(256, None, u64::MAX), (OPEN_FILES, vec![OPEN_FILES]));
        assert_eq!(kernel(256, Some(1 << 20), u64::MAX).0, OPEN_FILES);
    }

    #[test]
    fn a_hard_limit_below_the_stated_number_is_the_target() {
        assert_eq!(kernel(256, Some(4096), u64::MAX), (4096, vec![4096]));
    }

    #[test]
    fn a_limit_at_or_above_the_target_is_left_alone() {
        for (soft, hard) in [
            (1 << 20, None),
            (OPEN_FILES, None),
            (256, Some(256)),
            (8192, Some(8192)),
        ] {
            assert_eq!(kernel(soft, hard, u64::MAX), (soft, vec![]));
        }
    }

    #[test]
    fn a_refused_target_gets_one_fallback_that_is_always_a_raise() {
        // A kernel whose ceiling is under the stated number.
        assert_eq!(
            kernel(256, None, 61_440),
            (OPEN_FILES_FALLBACK, vec![OPEN_FILES, OPEN_FILES_FALLBACK])
        );
        // The fallback would lower this limit, so it is not asked for.
        assert_eq!(kernel(20_000, None, 61_440), (20_000, vec![OPEN_FILES]));
        // The fallback is above this hard limit, so it is not asked for.
        assert_eq!(kernel(256, Some(8192), 0), (256, vec![8192]));
        // A kernel that refuses every raise leaves the limit where it was.
        assert_eq!(kernel(256, None, 0).0, 256);
    }
}

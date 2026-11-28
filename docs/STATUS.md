# Implementation and qualification status

## November 7, 2026 local qualification

The maintained all-feature repository gate passed at checkpoint
`9b2a2636414581faea36772c0e2d441fb650b245`, with implementation
`255c18489d224d095d4bd1d1edbdef5f5538bb3e`. It recorded 1,011 Rust passes and
31 Dagster passes, with zero failures and 17 ignored cases. The target and
immutable DocSpec executable matched SHA-256
`e2ed264617b878248b11436f061e73e748dfab9347c9ef9dd3e0b8a55565baa9`.
Both independent reviews confirmed the source and executable identities,
identical cached Python environments, and no surviving owned processes.
The gate closeout, `full-gate-s3-source-final-01-closeout.json`, has SHA-256
`b309e05fe6667b53404c4b6aeb90672e8365e4ba4b8ba3e419c3d2987e3bc657`.
The terminal review has SHA-256
`d334ed098ba70884712372d7cc69cefb841a25eeb53e54d2aeeb923979bf5afb`.

Installed DDK SDK3 `0.1.0.dev6+integrated.3` qualified separately against
that executable. DDK source `cc9c44297fb78a6b061951462cd42541e98182bf`
produced the wheel with SHA-256
`bd3218fb8c95e54fbbb54711ba2913fc1a5ac27ca3473757065da7d1858f4486`.
The installed run passed 703 tests with zero failures, errors or skips.
It covered 266 required case/profile checks across 249 distinct cases and
13 profiles. Separate offline-core API, CLI and lock checks passed.
The host-owned process probes used POSIX stand-ins. The qualification
report has SHA-256
`cc87f4f5f6b050faba37a0c7e960f045e0f29df0faaafd541de27bcead40e755`.
The installed handoff has SHA-256
`55f5309e14080c17352d9bc24bafd2a4766e0b267239b1ee334b2e61a0f6ca32`.
Both independent reviews passed. The terminal review has SHA-256
`f72cfa479f0487c84afd7f01201b1257396b04180de5d8fb2e94d7bf522db554`.
DDK documentation commit `c86071e8d0cf829a9254b0cdeb1782ef033bd017` records
the installed scope and evidence.

The synthetic S3 fixture separately exercised five public DocSpec CLI
calls, including a configured cold retry and offline acceptance and replay.
Its handoff has SHA-256
`12face71369b9ee481213746df3383919217d8a541726f8a76bab1a96a729116`.
Installed SDK2 then used the same accepted candidate for two replays after
the fixture provider stopped, one with the source configuration and one
without it. Selection remained pending. The SDK2 replay handoff has SHA-256
`a9883829d31905c858da0d1462583c408c6ef3a08d03a7c5e26ed3d887e94d5c`.
This local checkpoint predates the provider proof below. Portable distribution
and external publication remain separate.

## November 7, 2026 Congress provider proof

Installed DDK SDK3 used the same `255c184` implementation and `e2ed2646`
executable to prepare and accept `original-producer-proof-20261107` in two
native calls. The proof used the eight original Iceberg snapshots in order
and 26 original producer records under the adopted interpretation. All nine
required `Int64` counters were zero. The seven informational history counters
reported 44,838 appearances attributed to other retained producer versions
and zero for the six other counters. Selection remained pending.

Native custody records identify 756 objects totaling 511,829,795 bytes.
This includes 712 data files (510,818,834 bytes), eight metadata files
(10,931 bytes), 28 manifests (981,168 bytes), and eight manifest lists
(18,862 bytes). The independent custody check matched the native inventory
and file sizes using local file metadata.

The original adoption failed before the lifecycle append when its 64 MiB
metadata allowance exhausted shared reservations. The same request and
workspace succeeded with a 32 MiB metadata allowance, the original 512 MiB
memory setting, and the original 16 MiB batch limit. A later credential
preflight stopped before a proof call. Both refusals remain in the closeout.

The proof runner took 970.054 seconds. The watchdog ran for 971.6 seconds and
recorded 3,320 samples, with maximum sampled resident memory of 0.255 GiB and
physical footprint of 0.174 GiB. The owned process group was empty at closeout.
These observations cover this proof run. Model capacity, full consumer parity,
a fresh official-source check, selection, and publication remain unverified.

The closeout SHA-256 is
`f3dd491a4bce1d0e570ed00f937e3c8213f970e1f54bbedc32f2d7537d6a8586`.
The terminal record SHA-256 is
`798af876a884139d90017ef2fd1c4302d00c1c118f6054751dbd077f8ffe9223`.
The 2,412,184-byte accepted response has SHA-256
`f276e3f3c1ef63ae9bb2b274d8f97c87bc180fd5d5252f4b269b22d363b95262`.
[Provider proof closeout](/Users/mikewolfd/Work/congressional-tech/.cache/archive-release/ddk-replacement-20261106/original-data-execution-01/proof-launch-01/closeout.json)

## Explicit S3 snapshot source for local retained jobs

`docspec --snapshot-source CONFIG managed-job --spec REQUEST` connects the
local workspace to one configured S3 source for selected Iceberg snapshots.
The configuration supplies the bucket and key prefix, endpoint, signing
region, addressing mode, and environment-variable names for credentials.
Session credentials are supported. The local workspace continues to own the
operation, its admitted source placement, and the retained member copies.

Native admission checks the original metadata location and each discovered
member against that source scope. Range reads check the returned extent and
object size before copying fragments into the admitted destination. The reader
refuses redirects and discards HTTP error bodies before collection. Retained
copies preserve original URIs and byte identities. Once the necessary
members are sealed, the operation can reopen them or grant reuse from local
custody with the source unavailable.

Implementation `255c18489d224d095d4bd1d1edbdef5f5538bb3e` matches all 11
paths in frozen source 05, SHA-256
`eddcacf5b363a3e0d158e1523509015b79c764a217c96073c68c7dcb18b88c70`.
Source 03 stopped at a test-fixture Clippy lint before running tests. Source
04 passed strict Clippy, five reader tests, and three managed S3 tests.
Its recovery fixture initiated host shutdown before the member seals and
observed zero seals. Source 05 changes that fixture to wait for the owned
attempt to reach the planted missing-manifest refusal after caller
cancellation, then shuts down the host. This exercises continuation after
caller cancellation and a later cold retry. Shutdown quiescence is a
separate boundary.

Source 05 passed strict Clippy, the repaired S3 recovery test, five local
snapshot tests, three same-owner custody tests, and one existing remote
metadata test. The earlier eight passes retain their source 04 attribution.
The 230.65-second run recorded 45 resource samples, with peak process-family
resident memory of 4,247,158,784 bytes and peak net owned disk allocation
growth of 172,937,216 bytes. The focused closeout SHA-256 is
`864bfa21b5c4bedd15ce36872c47c4b0ccca2e81e02b70a68fe63d43bdcbb0b8`.
At this focused checkpoint, public CLI configuration, installed S3 consumer
verification, the full repository gate, and production corpus admission
remained pending.

## Protected source snapshot observation

A local SQL job with a protected `VersionRef` input reports the physical
snapshot it opened in `native_versions[].physical_snapshot`. The observation
includes the metadata location, table UUID, snapshot ID, physical schema ID,
and the stored metadata's SHA-256 and byte length. The surrounding observation
keeps the logical version and schema identity separate from the physical pin.
The metadata reader calculates SHA-256 from the same bounded bytes it checks
against the native BLAKE3 pin. A later managed operation still owns custody
admission and producer qualification.

Implementation `60d3da044915a29a74da4526b78be2f2e8089e4c` matches the seven
paths in frozen source 02, SHA-256
`4c907e5a52bbbd96b8d6a3a6b292933271a5d879546c4812dd9e9d006d3a6f67`.
The review strengthened the result-admission test before execution. Strict
all-target, all-feature Clippy and four focused tests passed on source 02.
They checked stored plain and compressed metadata, changed-byte refusal,
separate result allowances through partial failure, and a pending managed
Build observed after reopening its workspace with payload temporarily absent.
An equivalent compaction reported its own physical pin for the same logical
version. The existing protected quality read also passed across lifecycle
compaction.

The run took 133.30 seconds. Its 26 samples recorded peak process-family
resident memory of 4,257,120,256 bytes and peak net owned disk allocation
growth of 164,777,984 bytes. The focused handoff SHA-256 is
`553a04d17dda10253029dddf2e457331dc7877c0ade635611dc9c96d1fe6713f`.
Immutable executable capture, the public adapter consumer, the application
import comparison, and the full repository gate remain pending for this source.

## Local publication intent freeze and retirement

The native command `job-publication-intent --spec` freezes or inspects a
declared `local_fixture` delivery. Freeze checks the actual current whole-job
selection, its acceptance, and the sealed output inventory together. The
intent's own digest binds the freeze declaration. The original job request
digest retains the computation's separate identity. The saved intent can
replay after another selection or removal of the caller's control files.

The intent directly protects the completion manifest and published outputs.
Its exact payload generation has an independent retirement scope. A compact
audit remains inspectable after retirement and compaction of the inline
payload. The lifecycle budget reserves room for the exact retirement records
when the intent commits. Fixture receipts record external authorization and
dispatch as `not_run`.

Implementation commit `3c3f8351f77057b2c450435332a38005b3b9caf6` matches all
14 paths in frozen `publication-intent-native-03`
(`684ef94c7aad79e14191a68f43acf86a59a738cfa8acc6d1df947ae4fdaa4250`).
This verification note follows the executed source snapshot.

- Source 02 passed strict Clippy and the near-cap cold reopen case. The
  other publication case stopped during baseline compaction. The byte guard
  reported 228,688 bytes against its 131,072-byte limit. The pinned Arrow
  conversion started from an empty string buffer and retained spare capacity
  as it grew. Source 03 sizes those buffers from their exact serialized
  lengths using the same approach as ordinary lifecycle appends. The fixture,
  batch limits and batch splitting rule stayed the same.
- Source 03 passed strict all-target, all-feature Clippy and all four focused
  native tests. The two publication cases exercised refusal before a stale
  first freeze, exact inventory, lost response, replay after successor and
  control-file loss, published and private protection, and retired audit after
  compaction. The near-cap case used the same 256 KiB metadata and 128 KiB
  batch limits before and after cold reopen. The existing removal reservation
  and producer donor-retirement tests also passed.
- The focused run took 128.46 seconds. Its 25 samples recorded a peak
  process-family resident memory of 4,249,894,912 bytes and peak net owned
  disk allocation growth of 186,298,368 bytes. The success handoff SHA-256 is
  `5e502e711278e91d10d900dac965f21fe2f5d912a18ff9f3df52d4ce93cacdc0`.

The immutable source 03 executable has SHA-256
`2ea9c6edbb40b2ef49a101f60658ac88299b918810c34041057f44500f185697`.
Two public DDK source-consumer cases passed against it in 33 native calls.
They checked lost-reply and control-loss replay, exact-generation retirement,
and cold inspection after compaction. The consumer handoff SHA-256 is
`096af788e51b7561558180ef74e98a3b3fd9fec1c591577335a49bb46f80aad3`.
Installed and full repository verification remain pending. A real publisher
destination and external authorization require separate owner integration
and qualification.

## Native producer proof and model prerequisite

Version 3 captures exact original producer records and the adopted definition
with proof admission, then checks their original selectors,
registered facts and native append ancestry before copying payloads. Retained
native population reports use the existing counter evaluator. A proof can be
accepted but cannot select the model.

The model admission binds the exact accepted proof and complete named native
input scope. It verifies its adopted file member pins before opening files,
reuses the proof's exact input custody and records the inherited evidence under
the receiving operation and result. A later retry uses that original grant.
Version 1 and 2 completed witnesses remain unchanged.

Implementation commit `1fa6cb90077cf48d244511a4e6bef940eaf180f9` matches all
19 paths in frozen `v3-native-05`
(`cba57a7e46982c1646b68d96ff9ff3512b4ed56c3396b28f85d0e94a5f374e9e`).
This verification note follows the executed source snapshot.

- Source 04 passed strict Clippy and five focused tests before the run stopped
  at the adoption fixture. The passing tests covered original record membership,
  append versus overwrite ancestry, cold proof recovery after adoption changes,
  a model grant surviving donor retirement, and unique inherited file accounting.
  The adoption fixture expected no current selection and reached the stale
  authority guard before the intended prerequisite refusal. Retain that failed
  run. Source 05 changed only those fixture assertions, with the five passing
  test bodies and production code unchanged. Strict Clippy and the repaired
  adoption test, three unreached custody reuse tests, and required-counter
  refusal passed on source 05. The earlier lint refusals for source 01 and 03
  and the unexecuted source 02 remain separate.
- The pinned Rust 1.94 build captured the source 05 executable as
  `docspec-producer-v3-native-05`, SHA-256
  `cca6b5339e076cb302158831cc74b596ee46a278ba0abef58e34ee089a05b325`,
  353,005,616 bytes. The build and capture took 46.23 seconds with a sampled
  peak process-family resident memory of 3,073,490,944 bytes. The executable's
  size is separate from sampled disk growth.
- Six public DDK source-consumer tests passed against that exact binary at
  128 MiB memory, 64 MiB scratch, and 30 seconds per native call. They exercised
  direct original producer proof, accepted model admission, cold recovery
  without caller or original producer files, native selection, and exact
  refusals for unknown producer facts, an unaccepted or unrelated proof,
  a changed file inventory, and a weaker adopted policy. The run took 129.67
  seconds with a sampled peak process-family resident memory of 232,751,104
  bytes. The consumer handoff SHA-256 is
  `c68ef62bd5b2fe6abfb6aa0dc5dba4a72e7cbdf1edb5f9453ef9ddbe6340b089`.

These checks establish the exercised local producer proof and model paths.
Retirement tests establish removal eligibility. Public adapter coverage of
daily/import ancestry and donor retirement remains separate from the native
tests. Actual application producer adoption, remote corpus work, historical
writer execution, installed package qualification, the full repository gate,
and publication remain outside this checkpoint.

## Guarded producer definition adoption

The local authority action adopts exact producer definition metadata. It
guards the existing definition, epoch, selection and
adoption, then changes the definition and adoption atomically while preserving
the selected result. A historical action retry reads its original immutable
decision and never reinstalls an earlier adoption. Current definition bytes live
in one replaceable native metadata row; audit paths confer no payload lifetime.
At this adoption-only checkpoint, new prepare, acceptance, selection and
requalification in an adopted scope refused. Version 3 above adds the scoped
proof and model path. Historical completed results remain historical.
The definition requires an explicit complete model file-input inventory, with
ordered member keys, SHA-256 and size; adopting it opens no input files. The
exact JobSpec remains the owner of file kind, schema and path interpretation.

Implementation commit `bcab60c671024ecacc473ac2f95fa077632e144e` matches the
24-file source 07 capture. Strict Clippy and eight focused native tests
passed on that source. The original adoption fixture passed at the unchanged
128 KiB batch limit through a lost response, caller-file removal, replacement
adoption, compaction and cold replay. Historical selection stayed intact.
Separate controls confirmed the oversized-record and ordinary query refusals,
three custody-reuse cases, required-counter refusal and cold compaction.

The initial source 04 cold recovery test refused a compacted read of 46
lifecycle records. The source 06 diagnostic measured that the rows
referenced 147,860 bytes of key, revision and value data against a 128 KiB
batch limit, and the native string buffers allocated more. The narrow repair
requests one-record native batches on a cold lifecycle read when the metadata
allowance exceeds half the batch limit. Existing byte guards and warm cache
behavior stay in place. This row-count policy is not an allocator bound.
The focused run took 164.10 seconds, with a sampled peak of 4,280,188,928
bytes of process-family memory and 181,747,712 bytes of net task-owned disk
allocation growth. The prior refusal and diagnostic remain separate evidence.

No application producer definition was adopted. This checkpoint covered
adoption only. It did not run static producer verification, population
prerequisites, publication intent, a new distribution build, or the full gate.

## Native snapshot custody in progress

The same implementation introduces explicit version 2 snapshot-custody
requests and receipts. It retains selected native read closures under existing
operation protection and per-member seals, preserving original URI identities
through read-only maintained Iceberg I/O. File-only version 1 requests remain
unchanged. This custody-only checkpoint refused native `iceberg`/`version`
inputs and producer prerequisites. Same-owner cross-operation input grants
have the source09 focused and public-consumer evidence below. The later
producer-definition authority and prerequisites are recorded above;
publication intent remains unfinished.
This first custody profile also refuses native delete files before payload copies;
preserving URI identity alone does not qualify their application by the reader.

The first strict all-target/all-feature Clippy check passed on custody source 03;
that establishes type/lint validity only. Earlier visibility/lint failures remain
retained. Delete consumption and the required complete repository gate remain
pending. Manifest decoding
uses conservative admitted estimates; encoded size is not a hard bound on decoded
Avro or whole-process memory. The retained profile disables the shallow native
metadata cache and holds map/metadata/footer admission through native I/O owners.

Frozen custody source 07 subsequently passed strict Clippy, five native snapshot
controls and one FileIO ownership control. Six independently authored public DDK
consumer cases passed against its immutable executable at the original 128 MiB
memory/64 MiB scratch limits. These establish the captured local snapshot/recovery
path; source 06's fixture-setup failures remain retained. No complete gate,
installed profile, native delete consumption or producer prerequisite is claimed.

The source09 reuse interface issues typed current-input record references and
binds them in new completion/view witnesses. Its guarded receiving admission must
own inherited bytes and original-copy provenance before later input seals;
subsequent retry uses that receiving grant after donor retirement. Immutable
native input-admission metadata carries provenance through independent result
availability. Custody reuse supplies no producer or population qualification.

Frozen custody source 09 passed strict Clippy and ten native controls: three
reuse, one physical-charge, five snapshot and one FileIO test. Fifteen public DDK
source-consumer cases then passed at the original 128 MiB memory / 64 MiB scratch
limits, including same-name and renamed-input chains after removal of original
producer and caller artifacts. Its immutable binary, source and exact outcome
are pinned separately in the retained checkpoint. Full native gate, installed
profile, remote input, delete, producer and publication qualification remain
separate; retirement tests establish eligibility, not physical deletion.

## Retained local whole-job checkpoint

Implementation commit `46a27657442d10ae773f48a1536136d895e95daa` matches all
59 files in the frozen source 25 manifest. The complete `scripts/check` gate
passed on that source in 849.80 seconds with Rust 1.94.0, all features and the
pinned Python adapter environment. This verification note was added afterward;
it was not part of the executed source snapshot.

- Native suites passed 487 library, 461 integration, 15 restore, four process
  memory, two worker-initialization and 11 example tests. Fifteen library and two
  integration cases remained explicitly ignored. All 31 Dagster adapter tests
  passed.
- The installed DDK consumer passed four cases at its original 128 MiB memory
  and 64 MiB scratch limits. The fresh synthetic Congress fixture completed on
  its first attempt at the original 512 MiB limits, then passed native
  acceptance, exact catalog mapping, guarded selection and its independent
  entity-reader check.
- The sampled aggregate owned-process RSS peaked at 2.22 GiB; free disk remained
  above 84 GiB. Task-owned allocation growth peaked at 0.25 GiB. Four recorded
  disappearing-test-directory races were handled by the resource observer.

The immutable tested executable is `runtime/docspec-retained-job-source25` under
`/Users/mikewolfd/Work/artifacts/ddk-replacements-20261106/native-retained-job`,
SHA-256 `dd129fde622b56399b5ebd38626420bce2d74731e9eb685d1b15aa294afc0a9e`
(348,767,408 bytes). The same evidence directory retains
`source-identity-25.json`, `gate-closeout-25.json`, the complete gate log and
metrics, the installed-consumer handoff and prior failed gates/diagnostic
controls. Independent architecture and ETL reviews closed the exact source,
focused regressions, consumer and terminal resource boundaries.

This checkpoint covers schema-only whole-job preparation and retained local-file jobs.
Production migration still requires native snapshot custody, authoritative
original producer adoption and prerequisites, and immutable publication intent.
Existing unsupported-input refusals remain in place. The implementation history
below preserves the earlier incomplete and failed checkpoints.

The development `managed-job` route seals individual input members, expensive
materializations, exports and native report IPC, then assembles a distinct
whole-job candidate. Completed native `JobResult` and original admitted request
bytes support inspect/retry without reopening caller artifacts. Exact report
acceptance and guarded selection remain separate from completed computation.
Schema-only SQL and retained view descriptions use maintained optimized-plan
schemas, since scalar-subquery rewrites can change native Arrow nullability.
Ordinary materialization/export and standalone schema planning use that same
rule. Thin scalar wrappers admit repeat/pad and integer array-size kernels at
actual invocation, including constants introduced by native CASE/view rewrites,
constructors or parameter binding. Native kernels remain authoritative. A
conservative cumulative constant allowance reserves actual estimates lazily from
the shared host budget before kernel invocation and remains owned through
Job/planning/stream lifetimes. Empty contexts reserve no unused literal allowance;
this does not establish a
whole-process memory bound or arbitrary-query support. Native row batches reuse
existing fitting admission. Current column-dependent expressions and native
typed empty constructors retain their interpretation.
The bounded array-repeat profile accepts flat scalar elements; nested repetition
and nested resize elements/fill remain unsupported. Null resize lengths refuse
because the pinned kernel can read a nonzero value beneath their null bitmap.
Raw `Job::sql` DataFrames expose maintained DataFusion methods; direct consumers
do not inherit the Job APIs' cumulative planning/stream ownership guarantee.
Retained report inventory continues to describe its actual sealed IPC schema.
An unaccepted candidate can receive a distinct policy under fresh authority;
this does not rewrite its original request, policy, manifest or runtime origin.
Small native and actual DDK consumer examples passed on immutable retained-job
source 06; they do not qualify the current repair source or a release.

The source 19 installed consumer exposed shared-admission exhaustion under its
unchanged 128 MiB host limit: one unused 4 MiB scalar allowance reserved 16 MiB
from the shared pool and prevented a
lifecycle writer's 4 MiB metadata reservation. This was a shared-budget refusal,
not observed process-memory exhaustion. Its failed consumer and interrupted
full gate remain retained. The successor replaces the fixed allowance reservation
with cumulative actual charges and adds empty-context, shared-capacity and stream
lifetime probes; exact installed consumer and full-gate evidence remain pending.

The successor source 20 passed the same installed four-case consumer without
changing its limits. Its full gate passed the native library suite, then an
external disk observer raced with a disappearing test directory. The interrupted
run remains evidence rather than a passing gate. The larger synthetic Congress
fixture retained all 17 exports and five reports but refused the final lifecycle
seal under shared-admission pressure. Fresh admission still held an obsolete
32 MiB lifecycle snapshot across execution. The next repair ends that authority
read after admission and ends the SQL computation owner after its final consumer;
sealed reports, schemas, witnesses, native disk accounting and protection keep
their independent owners. Focused and final-gate evidence for that repair remain
pending. Native snapshot custody, producer prerequisites and publication intent
remain unsupported.

Source 22's installed and fresh rich Congress examples passed, including the
unchanged-limit first-attempt completion. Its full repository gate failed 20
integration cases after the native library passed. Diagnostic-only source 23
identified lifecycle string-builder spare capacity before identity allocation,
an eager export metadata maximum overlapping required reader ownership, and
private spill row groups coupled to small compute batches. The next repair
pre-sizes known lifecycle strings, grows the existing conservative export
metadata-unit estimate before writes, and keeps native byte bounds while using
the native default private row-group row ceiling. Authored literal and streaming
table-function test inputs preserve the original metadata-result and spill
boundaries. Original limits and expected values remain in place. Diagnostic
prints are removed from the implementation; failed gate and observations remain
retained. Focused and full-gate execution of this repair remain pending.
Exact local-file metadata transport also uses the smaller of the proven file
size and the existing 2 MiB transport estimate. The native reader's in-file
ranges justify that small-file bound; decoded footer, enclosing page-index and
cache admission remain separate. The tiny spill fixture keeps its 4 MiB host
limit and checks the original population, byte total and explicit integer IDs.

The next focused checkpoint covers expression-subquery dependency traversal,
per-member interrupted admission, exact originating-runtime phase attribution,
shared retained/spill disk admission, and bounded Parquet footer/cache ownership.
Retained disk jobs serialize against the host's existing disk work and preserve
the shared memory pool. A live prior native disk manager blocks a new disk job;
metadata inspection remains available. Published retained files keep accounting
handles without scratch names. Cold reopen under the OS workspace lock reclaims
only private DataFusion scratch directories, including publication crash aliases.
Native spill quota checks occur after a spill write; focused evidence must report
that chunk overshoot separately from retained-writer pre-write admission and RSS.

Exact local Parquet registration checks one footer before decoding its native
index descriptors, then checks footer plus the enclosing column/offset index
transport span, including gaps, before DataFusion can decode indexes. The initial
retained profile disables optional Bloom pruning through native reader settings;
it does not parse or misclassify valid offset-only Bloom metadata. Provider/plan/stream permits retain
reader admission; cache-entry permits cover cache residency, since native bare
metadata Arcs may outlive eviction. The conservative decode estimates and this
exact-file profile do not establish directory-reader or whole-process bounds.
The existing result-availability promise conservatively retains input and
materialized-step payloads as well as outputs/reports. Retiring phase recovery
alone does not free bytes still rooted by result availability or selection.
Unsealed report attempts use distinct native immutable paths, so a changed
execution batch size cannot collide with an earlier unsealed report artifact.

Original native snapshot custody, producer-definition adoption/prerequisites and
publication intent remain unavailable. Generic local-file examples do not close
those application migration requirements. The prior source-06 artifacts, failed
retention-size gate and controlled path-length diagnostics remain retained under
`native-retained-job`, `native-job-prepare` and `native-update` in the external
November 6 replacement evidence directory. The required repaired-source gate is
pending; no production or publication claim follows from this implementation.

## Whole-job schema preparation — work in progress

The `prepare-job` implementation is pending focused verification and independent
review. It accepts an exact captured `JobSpec` artifact plus one same-name declared
Arrow IPC schema or exact native Arrow-serde/Iceberg schema artifact per native input. It plans all steps, exports and report queries
using shared native guards, without opening inputs or writing job destinations.
Results distinguish inferred schemas from input admission and execution, both
`not_run`. Standard IPC schema bytes retain native nested types and metadata for
PyArrow readers. Nonempty table operations refuse. Like `job-plan`, it refuses
`implicit_cast` when coercion would add a cast between text, number, date/time
or boolean values; casts written in the SQL pass and `docspec job` is unchanged.

The small managed-quality policy change separately admits mapping revision `2`
alongside `1`, preserving exact evidence/policy/rules equality. Focused policy tests,
streaming-evaluator integration acceptance, independent reviews and the required
final repository gate remain pending. No retained version-1 evidence is relabeled.
The immutable `d96e001` runtime and its completed gate retain their earlier scope.

## Managed local source Update extension — November 6, 2026

The local source-only Update extension passes the required repository gate and
both independent changed-boundary reviews on frozen source 09. `managed-build`
accepts `prepare_update` with an existing `UpdateSpec` and qualification policy.
It reuses native admission, preparation, protected readback, evidence acceptance
and guarded selection, and refuses a computed, related or coupled base before
admission. Ordinary SQL jobs retain their bounded execution behavior.

Exact accepted-evidence retries resolve native completion before opening caller
files. New acceptances retain the original resolved-rule UTF-8 bytes. Status,
replay and selection use narrow retained-record decodes with admitted memory;
compaction also admits the original request and applicable policy companions.
Native checkpoint compaction preserves still-promised managed request/result
identity until existing recovery or availability retirement ends that promise.
Quality control records remain audit metadata and do not add payload lifetime.

The complete `scripts/check` run passed with Rust 1.94.0: formatting and linting,
457 unit tests, 447 ordinary integration tests, the 15/4/2 explicit process suites,
11 example tests, and all 31 Dagster adapter tests. Seventeen qualification-only
tests remain intentionally ignored. The Python gate used CPython 3.12.13, Dagster
1.13.16 and PyArrow 26.0.1. This final uninterrupted gate completed in 1,056.37
seconds. Five-second samples observed a peak 3,330,932,736 bytes of aggregate owned
process RSS and at least 96,394,432,512 bytes free disk; these are observations,
not whole-process memory guarantees for other workloads.

The registered [native examples](../tests/managed_updates.rs) cover correction,
explicit deletion, untouched rows, rule-only phase reuse, cold restart, null
replacement versus declared coalescing, successful empty scope, computed-base
refusal, and pending quality metadata through compaction. The actual DDK wrapper
also qualifies exact-native evidence acceptance, missing/duplicate/failed/unknown/
not-run and wrong-candidate refusals, caller loss, removed caller input locators,
lost acceptance/selection responses, and historical retries after a successor.
Its retirement case observes obsolete bulk removal while quality metadata remains
and the selected successor stays readable. A separate low-budget compaction probe
refuses unadmitted request/policy companion decoding before removing any keys.

Source 07's five-native/six-wrapper proof and source 09's changed budget unit and
actual-wrapper proof retain their exact tuple identities separately. Expected
business values are independently authored small mechanism examples. Full
SpicyRegs and congressional-tech replacement acceptance remains separate work.

Source identities, review coordination and raw execution records are retained
under `/Users/mikewolfd/Work/artifacts/ddk-replacements-20261106/native-update`.
Those records preserve earlier failed/interrupted attempts, including the initial
wrong-compiler runs, offline dependency miss and repaired compaction boundaries.

The tested extension is local, independent and source-only. Refresh, Backfill,
candidate recomposition, computed/related or multi-view qualification, existing
native-table admission, retained multi-output SQL and publication remain outside
this evidence. These are greenfield application integrations. Historical readers
in these examples use protected native versions inside the new stack.

## Plan completion

The [implementation plan](PLAN.md) is **complete for the supported v1 scope**.
Local processing, recovery, incremental joins/summaries, scalar backfills, schema
evolution, history, compaction and retention/restore have the scoped evidence below.
The full local 10-million-Comments gate passes in **311.61, 346.31 and 392.03
seconds**, including exact independent readback. Those results do not establish
full-scale remote throughput.

The final [provider maintenance gate](reviews/remote-maintenance-closeout-2026-10-11.md)
now passes: exact-key deletion with cold reconciliation, scoped and expired
credentials, interrupted fresh-generation catalog restore, obsolete native commit
refusal, and independent source/export reads. The qualified remote maintenance
profile is quiescent and source-only; see the [operator procedure](remote-maintenance.md).
Completed Build, export and deletion work was reused across the recorded repairs.

Promised SpicyRegs MCP delivery, provider publication races, Dagster worker/host
recovery and the required [bounded lifecycle cost observations](reviews/lifecycle-costs-2026-10-11.md)
also pass. No accepted implementation gate remains open. Broader capacity,
physical I/O totals and unsampled disk/scratch peaks remain unmeasured; deployment
and capabilities outside the documented scope are not implied.

The [minimum closeout audit](reviews/minimum-closeout-audit-2026-10-11.md)
identifies the required closeout cases. Their remaining provider work is now
closed by the evidence above. Further generic schema,
retention or failure matrices need a specific uncovered supported boundary.

Earlier checkpoint notes retain the limitations known at their completion. Use
this summary and the requirements table for the current overall status.
The [revision and consumer evidence map](reviews/supported-scope-2026-10-18.md)
reconciles the final implementation amendments with retained proof and separates
the qualified local consumer route from unresolved production adoption decisions.

The [provider recovery follow-up](reviews/dagster-provider-recovered-2026-10-11/receipt.json)
now qualifies loss of the actual Dagster worker and Rust host after retained
readback but before final publication. A fresh local host directory resumed the
same operation after removal of its original input file, preserved all retained
phases/readback, published once, and independently read the exact old/new values
and schemas. No phase work repeated. This is separate processes on one computer,
not machine power-loss or concurrent-host qualification. The original probe's
setup error and pause-observation timeout remain in the
[review](reviews/dagster-inflight-provider-review-2026-10-11.md); the intended
earlier processing-only boundary did not pass that probe.

The [MCP admission review](reviews/mcp-admission-review-2026-10-11.md) records
actual application reads of canonical DocSpec exports across correction/deletion
and evidence-only changes, including held old readers. Admission verifies local
bytes once, retains the exact export/release reference, and reuses unchanged
connections without repeating metadata lookup or hashing. Duplicate physical
file bindings refuse before effects. The opt-in adapter is committed locally in
`spicy-regs`; no deployment is implied.

The [independent-process provider race](reviews/process-publication-review-2026-10-11.md)
preserved exactly one winner and the losing completion. The
[remote consumer transfer](reviews/q8-mcp-transfer-review-2026-10-11.md) reused the
retained export and fetched only the missing half after worker loss: one HEAD,
two conditional GETs, 824 bytes total, and one native admission hash. Transfer,
resume and exact MCP read took 5.090 seconds; prior update/export work is excluded.
Provider deletion and restore have their separate closeout evidence linked above.

## Requirements

| Requirement | Implemented and scoped qualifications | Qualification limits and closeout |
| --- | --- | --- |
| R1 Durable data and commits | Retained input bytes; native tables and complete snapshot read inventories; shared-file source updates; guarded selection; stable retry identity; completed phase reuse; process-kill recovery after acknowledged build, update and scalar-backfill handoffs; protected initial native candidate recovery before processing acknowledgment | Independent-process provider publication, worker/host recovery after readback, epoch handoff and Q6 maintenance/restore pass. Process-loss evidence does not promise machine power-loss recovery or object-loss backup. |
| R2 Incremental publication | Immutable local manifest; native independent readback before catalog selection; retry reconciliation; original completed release reuse; authorized all-row primitive-column Parquet export with streaming digest, retained materialization/validation, guarded channel selection and CLI/HTTP; initial remote Build through public library and explicit CLI/loopback HTTP startup, protected source admission, S3 query, native candidate/append recovery, bounded routine inspection, recoverable release creation, readback and guarded selection; actual R2/Basin controlled-gap recovery and fresh-host exact source reads; primitive initial-source remote exports with separately retained staging/validation, conditional transfer, guarded channel selection and configured Arrow readers; actual R2/Basin missing-stage recovery after transfer, completed retry after channel advancement and fresh-host exact export reads; source-only remote correction/deletion with exact completed-processing reuse, unchanged-file sharing and cold update-to-export readback; two independent configured clients racing final publication from the same native metadata, with one winner and exact retained losing completion; actual local SpicyRegs MCP BIGINT/text export reads across correction, deletion and evidence-only releases while an old reader retains its original immutable file | Local correction/deletion/evidence-only application delivery, retained remote-export transfer/admission, independent-process publication, worker recovery and delayed-authority checks pass. Tiny transfer timing excludes prior source-update/export work; full-scale remote throughput is unqualified. |
| R3 Schema evolution and backfill | Typed pinned schemas; logical field IDs mapped to native IDs; public root rename/reorder/hide and nullable scalar additions/defaults with atomic writer-definition cutover; durable supplied/omitted values; scalar computed groups; exact scalar input bindings and value verification; complete source-occurrence coverage; per-file progress and failures; retained computation, validation and readback; unchanged-file reuse keyed to consumed source fields; coordinated source/scalar-group updates and full rebuilds preserving retained field IDs, schema history and allocation high-water; source requalification; guarded source/target selection; combined reads; scoped omitted-field corrections with immutable supplemental qualification and guarded adoption; one retained local continuous scalar intent with exact source captures and bounded intake fencing; independently versioned scalar validation preserves prepared values and current readback after upstream retirement; correction, sibling backfill and compaction overlap with exact old/new readback and guarded catch-up; actual worker death with a live intake fence preserves accepted source and sibling work through fresh-process recovery | Bounded composition/export/maintenance costs, repeated correction/backfill/compaction and actual sibling overlap pass (see [cost evidence](reviews/lifecycle-costs-2026-10-11.md)). Wider capacity is not qualified. Basic overlap, guarded cutover, omitted-dependency correction and current scalar/general validator behavior have scoped evidence; additional invalidation cases need a named uncovered boundary. |
| R4 Verified changes | Shared count/stream comparison with exact endpoint descriptors, value/occurrence identity, retained source rename/reorder alignment, metadata effects, typed addressed members, unchanged-pin skip and explicit full path/reason; stable kept-row origins on source/related writes; typed removed/added tables from applied source, join and summary writes; exact endpoints and key field IDs; independent removed-row membership and multiset reconstruction; accepted-version succession independent of optional change files; occurrence-keyed receipt replacement/deletion with exact native changes; locally qualified versioned certificates co-committed with results; independent optional-history retirement and complete-state reconstruction after physical history removal; qualified local forward comparison with bounded planning and sequential delta readers; shared qualified history discovery for local R5 consumers under existing maintenance and processing protection; two-workspace qualification proves foreign or mixed endpoint pins refuse despite same IDs and independently audited producer certificates, while genuine local fast comparison remains exact | Bounded fixed two-row changes over independent population/version/phase/evidence growth and the required sustained cases pass; wider capacity is not qualified (see [cost evidence](reviews/lifecycle-costs-2026-10-11.md)). Additional fault cases must identify an uncovered supported identity, schema or effect boundary; no portable certificate importer is advertised. |
| R5 Dependent refresh | Repeatable DataFusion query execution over one retained Parquet input; coverage regression refusal; bounded accepted-history proof; producer-declared coupled/independent inputs; fixed family membership and create-once exact generation seals; metadata-only related-input capture; native full equality joins with contributor evidence, captured/latest guarded selection, transitive eligibility checks and catalog-free reconstruction; complete-key source updates with coordinated scalar-group refresh; old/new-key affected-group join replacement; unchanged source/evidence file sharing and exact no-op adoption; typed grouped/global summaries with exact contributors and complete affected-group replacement; narrow raw old/new key discovery through qualified multi-hop history with conservative changed-file fallback and completed-processing reuse; receipt-only input succession with exact value/contributor reuse and new coverage; same-consumer captured-to-latest policy change reuses exact processing while fresh selection still rejects an advanced producer; changing null-match semantics reuses input admission but recomputes affected values/evidence after an actual interrupted completion | The full Comments gate and bounded successive-input join/summary and scalar-backfill observations pass with exact independent reads and scoped process/storage measurements. Wider sustained throughput and complete physical I/O totals are not established. Existing evidence-only, policy, null-match and validator cases already qualify their specific reuse decisions. |
| R6 Maintenance and retention | Retained native history; catalog-free pins; owner protection before reference admission and preparation; exact request/phase/result protection bindings; logical operation abandonment; exact-generation phase, result/readback availability, terminal-operation and compaction recovery, standalone generation-seal availability, and unused owner-grant retirement; actual obsolete intermediate-layout reclamation through native registration detachment and exact removal; shared-root inspection with bounded native expansion; owned caller-independent worker lifetime; Engine stream/compare admission and shutdown drain; explicit local Unix removal preview, durable reservation, native registration detachment, exact file effects and cold reconciliation; SIGKILL at acknowledged removal handoffs, controlled unlink/sync failures and independent local review; stable source occurrence identities and guarded equivalent-representation compaction for managed reads, source updates and incremental join/summary outputs with exact captured-layout recovery; dependent refreshes capture and protect compacted producer source layouts; same-workspace catalog restore points with exact native registration closure, backup reuse, explicit retirement and fenced fresh-catalog restore, including actual process death after object restoration and around catalog selection; withdrawn unselected qualification evidence remains protected until its last promise retires, followed by exact removal and cold readback; independent and coupled full rebuilds retain ancestor interpretation while permitting exact obsolete-payload reclamation after separate availability/recovery promises end, with historical inline-proof protection preserved; full Refresh results retain exact current dependencies separately from execution grants, and captured subsets retain unused cohort member interpretation without permanent payload retention; exact closed remote-export host-stage reclamation using durable remote completion, existing removal recovery and reader/owner-grant protection; authoritative old receipt payload removal after a new receipt-free material selection and explicit retirement of every old promise; foreign admission of qualification-created bytes preserves the exact witness until owner, consumer and final grant promises retire, followed by physical removal and cold readback; exact newly created partial/losing export files can retire and use original-host removal while public pins and owner grants remain protected | Provider exact-key removal, expired authority, interrupted fresh-generation catalog restore, obsolete native commit refusal and cold reads pass; see [maintenance closeout](reviews/remote-maintenance-closeout-2026-10-11.md). Remote maintenance requires operator quiescence and independent source-only data. Object-loss backup and online failover are not qualified. |
| R7 Operations and qualification | Shared services; CLI and loopback HTTP with explicit remote startup; plan, run, inspect, resume, read, verify, compare/changes, schema edits, backfill and native join/summary refresh; exact-version native and combined HTTP Arrow streams; structured refusals; plans name pending selection, preserve completed older-operation status and distinguish absent completions from explicitly retired recovery; plans link reusable phases to their exact retained keys and native revisions; inspect exposes consumed references, runtime identity and partial writer counters, with documented retry/provenance lookup; fresh general Engine phases report elapsed work and shared native writers sample accepted rows/decoded bytes without extra scans or lifecycle-write noise; backfill plans expose committed file progress and selection refusal; configured budgets; fault harness; three fresh full 10-million-Comments local acceptance runs with exact readback; raw local experiments; bounded local Dagster scheduling with native completion-response loss, actual Python worker death, cold Rust host recovery after retained processing and replacement-worker reconciliation; every advertised local Dagster route executes against Rust in one selected lifecycle, and completed export-response loss reuses exact native output without rewriting retained state; actual R2/Basin completed Update replay through a fresh Rust host and Dagster recovers a lost response without advancing selection or repeating material work | The provider maintenance operator sequence now passes through interruption and cold recovery. Required bounded phase/resource observations and advertised Dagster/application routes pass. Physical I/O totals, unsampled peaks and wider throughput remain unknown; no public deployment is implied. |

The CLI exposes implemented operations only. Source updates support complete key
replacement and deletion against an exact base; unsupported transformations require
an explicit full query. Independent scalar backfill and coordinated source/scalar
updates and explicit full rebuilds are available. Incremental reuse of a globally
invalidated source refuses until a full rebuild requalifies it. General incremental SQL is explicitly deferred; unsupported transformations use a full rebuild. A retained source file establishes whole-input provenance. Explicit receipt
associations add occurrence-level evidence; neither alone establishes complete
DocSpec conformance.

Unsupported capabilities remain explicit limits, not an obligation to implement
every possible type or transform. Arbitrary nested/type evolution, nested computed
outputs, related-output schema editing, computed groups as join inputs, extra
aggregate/key types and extra Dagster routes need a promised consumer or accepted
lifecycle case. Unsupported cases must use a correct rebuild, transform or refusal.
This does **not** waive retained nested values, exact typed compaction, stable field
meaning or material dependency invalidation. General incremental SQL, automatic
failover, universal indexes, orphan sweeping and automatic scheduling remain
outside scope without demonstrated need.

The [requirements audit](reviews/remaining-requirements-audit-2026-10-11.md)
and independent scope check preserve those distinctions. Provider removal and
restore with obsolete actors fenced now have the closeout evidence above.
Promised-consumer delivery and the required bounded resource/scaling observations
now have the scoped evidence above.
Inspect/plan and existing progress remain the shared operator surface. Existing PyArrow/DuckDB correctness oracles are evidence, not a
substitute for the promised application-consumer path.

## Component qualifications

| Component | Evidence and boundary |
| --- | --- |
| Iceberg and Iceberg SQL catalog 0.10.1 | Native reads/writes and expected-snapshot commits execute in integration tests. A narrow catalog guard prevents stale transaction refresh. Local ownership uses an OS lock. Actual-provider publication by independent OS processes and fresh-host recovery after readback pass; scoped destructive authority and fresh-generation catalog restore now pass. |
| Arrow/Parquet 58 and DataFusion 53.1.0 | Exact retained flat and nested inputs pass an independent PyArrow comparison. The duplicate-removal regression demonstrates why component qualification is necessary. General SQL correctness and all source types are not established. |
| Filesystem and SQLite | Process termination after acknowledged handoffs is exercised. Machine power loss, storage faults and host loss are not qualified. |
| Resource controls | The application reserves reader/writer capacity; Budget owns the shared DataFusion execution/spill runtime. A native probe confirms leaked disk accounting after spill-quota failure; reopen is required until a maintained fix is qualified. Whole-process memory includes allocations outside these controls. |
| Append-only lifecycle layout | Deliberately provisional. The bounded history probe exposed repeated scans; one disposable exact-snapshot cache reduced that cost. There is no durable auxiliary index. Cold lookup and retained metadata still grow with history. Warm admission and cold replay now enforce the same bound; history growth refuses new commits before acknowledged records become unreadable. |

## Delivery gates

The local foundation, complete Comments path, incremental changes/backfill,
local history/maintenance and promised consumer path have the scoped evidence
above. Actual-provider removal and fresh-generation catalog restore now complete
the final delivery gate. Broader capacity, automatic failover,
machine power loss and public deployment are not qualified.

The defined full local performance gate **passes**: admission, deterministic
shaping, docket joins/summaries, evidence, native/flat outputs, selection and
exact independent readback completed within 1,800 seconds in each fresh workspace.
See [acceptance evidence](#full-local-performance-acceptance). The separate
[bounded lifecycle observations](reviews/lifecycle-costs-2026-10-11.md) cover
unchanged work, updates, backfill, interruption/resume and required growth axes;
they do not establish full-scale remote throughput.

Q1–Q8 remain the acceptance framework. Existing evidence covers its local cases,
actual provider publication/recovery and promised application delivery in their
recorded scopes. The [provider maintenance closeout](reviews/remote-maintenance-closeout-2026-10-11.md)
completes Q6. See the
[qualification plan](requirements/07-operations-qualification.md).

## Exact export-attempt cleanup

New local exports and remote host stages record exact file creation before bulk
writing and retain each closed child, including a losing writer's output. Explicit
export recovery retirement ends retries for that operation. A named partial or
losing child then uses the existing removal intent and reconciliation path on its
original Unix host. Public export pins, active owner grants, and readers retain
their independent protection. Existing completed acknowledgments remain usable.

The [focused checks](reviews/export-host-retirement-focused-2026-10-11.log) pass
partial-file retirement, interrupted removal/retry, unchanged winning duplicate/null
values, current-channel refusal through HTTP, and replacement-inode refusal. The
[independent review](reviews/export-attempt-retirement-review-2026-10-11.md)
approves the shared path. This adds two bounded lifecycle writes per completed
export child; it adds no repeated creation hash or directory scan. Partial cleanup
requires a first content identity, and removal rechecks it before unlinking.
The loser fixture invokes the actual writer sequentially; it does not qualify a
new concurrent provider race. Unrecorded legacy files and remote deletion remain
unsupported. An interrupted allocation before the creation record may leave an
unqualified empty file, which is not adopted for cleanup.

The first compilation found a moved string in a path comparison; the correction
borrows the string. The first combined gate found a collapsible conditional;
the correction preserves its conditions. Original diagnostics are retained in the
[initial compile log](reviews/export-attempt-retirement-focused-2026-10-11.log)
and [initial gate](reviews/minimal-lifecycle-full-check-2026-10-11.log).
The [combined gate](reviews/minimal-lifecycle-full-check-fixed-2026-10-11.log)
passed the library suite and all but two integration assertions. Those assertions
assumed the former public/private readback shape and processing-first inventory
ordering. The correction preserves exact public pins and unchanged private rows;
the inventory assertion resolves the actual blocker to the same operation's
processing or validation phase with the exact same change pins. The
[review](reviews/optional-history-first-root-review-2026-10-11.md) records that
boundary. The [completion run](reviews/minimal-lifecycle-gate-completion-2026-10-11.log)
passes formatting, strict Clippy, both corrected cases, restore, worker and doc
checks. Already-passing suites were not repeated. This completes the repository
checks for this increment; it is not a performance or provider qualification.

## Independent routine-validation identity

General and related processing now retain routine-check identity separately from
computation identity. A changed checker reuses prepared values and contributors,
checks the unfinished result once, and retains that qualification with its exact
readback. Current readback survives upstream phase retirement without recreating
those phases or checking payloads again. Completed acknowledgments and ordinary
reads keep their existing behavior.

The [focused checks](reviews/core-validator-fixed-2026-10-11.log) pass, including
cold recovery, exact native phase revisions, missing-input refusal and inherited
file reuse. Only an exact base manifest with current qualification permits the
inherited-file shortcut. The [independent review](reviews/core-validator-review-2026-10-11.md)
records that correction. The [first attempt](reviews/core-validator-focused-2026-10-11.log)
exposed two fixture assumptions: the existing missing-input refusal is
`unavailable_phase`, and a global summary's synthetic grouping column precedes
its named count. Both assertions were corrected without changing production
behavior. These compatibility-shaped fixtures do not establish provider recovery
or support for arbitrary external validators. The combined repository checks and focused fixture corrections are recorded
with the export-retirement change above.

## Cross-workspace change evidence

The [focused check](reviews/cross-workspace-certificate-focused-2026-10-11.log)
creates real independent workspaces with matching dataset/operation IDs and
values but distinct immutable result identities. An independently audited,
serialized producer certificate cannot authorize the other workspace's comparison.
Foreign or mixed endpoint pins refuse for value and occurrence comparison,
including explicit full comparison; the consumer's actual local certificate and
fast path remain exact. This is the supported refusal boundary, so no importer
or trust framework was added. The [review](reviews/cross-workspace-certificate-review-2026-10-11.md)
records the public entry-point and authority checks. Scaling remains separate.

## Latest recovery qualification

The [current gate log](reviews/lifecycle-final-boundaries-check-2026-10-11.log)
records passing formatting, strict all-feature Clippy, library, integration,
restore and worker checks, followed by the doc-test command. The outer supervision
session disappeared before its resource receipt was retained; the
[reconciliation record](reviews/lifecycle-final-boundaries-check-2026-10-11.reconciled.json)
keeps that missing exit/resource evidence explicit. Completed stage output is
sufficient to avoid repeating the unchanged suite; it establishes no resource
peak or performance result.

The [live-fence check](reviews/continuous-live-fence-focused-2026-10-11.log)
kills the actual CLI after its durable backfill intake fence commits. A fresh
host invalidates the dead host's fence, resumes the already accepted source
update without re-admission or processing, and cuts over against the exact new
source boundary. Original child completions and native generations, sibling
values, duplicate/null/Unicode values and completed retry remain exact. The
[review](reviews/continuous-live-fence-review-2026-10-11.md) limits this evidence
to local process death; native-commit uncertainty and sustained overlap cost
remain separate cases. The only controller change is a test-util pause hook.

The [foreign qualification witness check](reviews/foreign-qualification-lifetime-fixed-2026-10-11.log)
uses real managed-input admission to share a scalar output with another dataset.
Retiring the original qualification does not release the live consumer's bytes.
After a new independent consumer selection and explicit retirement of its old
availability, phases, recovery and final owner grant, exact physical removal and
cold reads of both current datasets pass. The
[review](reviews/foreign-qualification-lifetime-review-2026-10-11.md) records an
initial fixture error: inventory reports the first valid protection root, which
can be the selected foreign consumer. The corrected fixture preserves exact
object/root checks and requires the intended `grant_in_use` refusal. No
production retention change was needed.

The [actual-provider Dagster receipt](reviews/dagster-retained-provider-2026-10-11/receipt.json)
records a fresh loopback Rust host backed by the retained R2/Basin namespace.
The real Dagster job loses one completed Update response, retries the identical
request once, and receives the exact original result while the newer selection
and all visible lifecycle records stay unchanged. No material phase-work event
occurs. The runner (`experiments/dagster-retained-provider.py`) and the Dagster
adapter were retired in `ss-g27q`; both remain in the pre-removal commit
`6e520c2`. The receipt remains the historical record. The
[review](reviews/dagster-retained-provider-review-2026-10-11.md)
distinguishes this completed-response recovery from worker loss during unfinished
remote processing, provider request counts and throughput; those are unqualified.

## Stable rebuild identity and obsolete ancestor payloads

Every explicitly based full Build now reuses the retained native schema and shared
replacement writer. Reordering SQL output preserves field IDs, public order,
renames, hidden-field history and the allocation high-water mark. Schema edits
remain explicit operations. Reuse keys bind this interpretation; a value-only
change with unchanged schema can reuse completed work, while a new hidden-origin
schema correctly requires processing. New format12 pins enforce this identity;
retained format10/11 results keep their recorded interpretation. The
[review](reviews/stable-build-schema-review-2026-10-11.md) and
[focused results](reviews/stable-build-ancestry-focused-2026-10-11.log) cover these
cases. The focused invocation failed only on the separate qualification-history
fixture described below; its other passing cases remain usable evidence.

An independent full Build without related results or receipt evidence can now
retain ancestor manifests and schema metadata without retaining every ancestor's
payloads. Current inputs, outputs and execution origins remain protected. Separate
availability, recovery and historical inline qualification still retain their exact
required bytes. The [follow-up checks](reviews/stable-build-ancestry-followup-2026-10-11.log)
pass exact reclamation after those separate promises retire, cold literal readback,
deep verification and completed retry after removing the external input producer.
They also prove that historical inline proof keeps its original payloads protected.
The [root-order check](reviews/stable-build-ancestry-unit-2026-10-11.log) proves a
stronger availability root wins regardless of encounter order. The
[independent review](reviews/build-ancestry-review-2026-10-11.md) records this scope.

The first proof-history fixture attempted a rebuild under a deficient dependency
definition and correctly received `correction_mismatch`. Its corrected version
uses the public replacement-definition backfill before rebuilding; no guard was
weakened. Current/legacy admission and cutover checks also pass in the follow-up.
The first full gate found that initial-to-based Build repeated unchanged processing.
The correction preserves the original material key when its active completion
exactly matches the captured source. If that generation is later replaced, both
plan and run compare the replacement's retained schema before accepting reuse.
The original no-repeat assertion and a compatible/incompatible replacement case
pass in the [focused check](reviews/reuse-stage-focused-2026-10-11.log); that
invocation's separate reader-fixture failure is resolved below. The
[independent reuse review](reviews/build-reuse-review-2026-10-11.md) records the
bounded metadata checks and preserved identities. The earlier failed gate remains
in [its log](reviews/stable-build-ancestry-full-check-2026-10-11.log).
The same interpretation-only ancestry now applies to coupled full Builds without
related outputs or receipt evidence. The
[focused test](reviews/coupled-snapshot-worker-focused-2026-10-11.log) creates and
seals successive coupled generations, retires the old seal/result/recovery and
exact old owner grants, then deletes one exclusive old payload. Current generation
coverage, old schema/manifest metadata, cold current reads, deep verification and
completed retries remain valid. The
[review](reviews/coupled-build-lifetime-review-2026-10-11.md) preserves separate
seal, recovery, grant and inline-qualification protections. Related full Refresh now has the separate result-lifetime qualification below.
Remote maintenance, foreign qualification roots and total retained-storage scaling
remain separate work.

## Full refresh result retention

A fresh full Refresh without receipt evidence now acquires protection for
its exact completed result before taking the consumer commit lock. Old execution
grants retain their independent recovery promises until explicit retirement.
Historical related manifests, input identities and native schemas remain available;
current inputs, contributors, computed origins and inline qualification keep their
required payloads. Existing completed readback remains unchanged.

The [focused check](reviews/related-result-lifetime-focused-2026-10-11.log) builds
successive independent producer generations and full joins, refuses early grant
retirement, ends old availability and terminal recovery, retires exact old grants,
and physically removes one exclusive old producer payload. Cold current duplicate
values, exact contributor pairs, deep verification and completed retry all pass.
The [review](reviews/related-result-lifetime-review-2026-10-11.md) records the
boundary. This adds one bounded metadata expansion and owner-protection acquisition
for a fresh eligible readback; a lost handoff may leave extra protection requiring
explicit retirement. It does not establish a throughput improvement or qualify
incremental Refresh, receipt-bearing outputs or every descendant lifetime.

Captured subset coverage now retains every sealed member's exact identity and
schema metadata while retaining payloads for the inputs actually consumed. The
standalone generation seal continues to protect the whole generation until its
own retirement. The [focused follow-up](reviews/unused-cohort-lifetime-fixed-2026-10-11.log)
proves a two-input duplicate join remains readable after the unused third member's
old payload is physically removed. Consumed payloads remain protected; literal
values, contributor pairs and catalog-free coverage/deep verification pass after
a cold reopen. The [review](reviews/unused-cohort-lifetime-review-2026-10-11.md)
records the initial `grant_in_use` failure and correction: initial full Refresh
also needs exact result protections, and the consumer's separate execution recovery
must end before its broader grants can retire. No existing binding is rewritten.

## Remote source updates

Configured remote engines now support complete-key replacement and deletion on
independent source-only Build/Update selections. Shared files keep their exact
identities, new output uses the existing protected attempt locations, and completed
processing is resolved before querying inputs or creating native output again.
Computed/related groups, receipts and based rebuilds still refuse on this path.
Unknown remote datasets refuse without creating lifecycle state.

The [local connected check](reviews/remote-update-local-focused-2026-10-11.log),
[startup refusals](reviews/remote-update-startup-2026-10-11.log),
[independent review](reviews/connected-remote-update-review-2026-10-11.md) and
[actual R2/Basin continuation](reviews/r2-engine-update-resumed-provider-2026-10-11.json)
cover correction/deletion, exact retained processing, a second update sharing an
unchanged file, authorized primitive export, original/current pins and cold-host
exact readback. Literal expectations preserve field IDs, types, duplicate rows,
nulls and empty strings. The second update reused one **2,275-byte** data file;
the observed pins reference **79,885 bytes**, excluding catalog history and
unpinned attempts. These are small synthetic-fixture observations, not storage
amplification or throughput qualification.

The [initial provider attempt](reviews/r2-engine-update-provider-2026-10-11.json)
failed after first-update validation: the receipt-absence check still opened its
parent manifest with the local backend. It now uses the configured object reader
while preserving the exact parent and no-discarded-receipt checks. The
[reviewed continuation](reviews/remote-update-continuation-review-2026-10-11.md)
reused the same namespace and exact acknowledged processing generation. Its
[work log](reviews/r2-engine-update-resumed-provider-2026-10-11.stderr.log)
resumed at readback before admitting the second update. No first-update payload
processing or validation repeated. The failed run and all provider objects remain
retained. Unacknowledged Update work may restart in a new protected prefix;
unknown native-response and process-death boundaries remain separate tests.

The [two-client R2/Basin publication race](reviews/r2-publication-race-provider-2026-10-11.json)
also passes its [frozen protocol](reviews/publication-race-protocol-2026-10-11.md).
Two independent Engine/catalog clients prepare distinct exports, then submit
their original native commits from the same catalog metadata version. Exactly
one wins. The loser retains its unchanged materialization and validation; retry
with its stale expected channel refuses. Winner retry is exact, both clients
resolve it, and a cold client reads the old and winning immutable exports against
literal expectations. The [review](reviews/publication-race-review-2026-10-11.md)
covers the test-only held-commit adapter and configured parent-read repair.
Clients use separate execution-host directories in one OS process. This does not
qualify separate-process failure, source-update races, unknown responses or Q6's
destructive authority handoff. All provider objects, including the losing export,
remain retained.

Remote destructive maintenance and restore remain unavailable. The
[implementation analysis](reviews/remote-maintenance-restore-seams-2026-10-11.md)
identifies the missing provider-enforced old-worker fence and coherent catalog
restore procedure. Existing filesystem host custody cannot supply those guarantees
across remote hosts. [Official credential documentation](reviews/r2-temporary-credential-prerequisite-2026-10-11.md)
provides local derivation of nonrenewable-to-the-worker, prefix-scoped temporary
R2 credentials from the existing keys, so S3 credential minting needs no new
user configuration or shared credential change. That does not fence the separate
Basin catalog bearer or establish the ordering of already accepted writes after
expiry. Those exact provider boundaries and coherent catalog restore remain
prerequisites. Shared application credentials are not revoked for qualification;
automatic expiration remains disabled.

## Receipt payload retirement and material configuration changes

The [receipt-lifetime check](reviews/receipt-lifetime-focused-2026-10-11.log)
keeps predecessor receipt bytes protected while a receipt-bearing replacement
still requires them. After a genuinely new receipt-free material selection, it
explicitly ends old availability, optional changes, phases and operation recovery,
then removes one exact authoritative receipt file. Cold current values, deep
verification and removal reconciliation pass. The
[review](reviews/receipt-lifetime-review-2026-10-11.md) keeps foreign qualification
and still-required receipt ancestry outside this reclamation claim.

The [material-configuration check](reviews/refresh-material-config-focused-2026-10-11.log)
changes null matching for the same join consumer and exact producer captures.
Retained admission is reused; processing, contributor evidence, validation and
readback execute under the changed semantics. Original phase records and native
revisions remain unchanged after actual worker death. A direct occurrence-based
oracle checks duplicate and partial-null results. The
[review](reviews/refresh-material-config-review-2026-10-11.md) qualifies this built-in
configuration boundary, not arbitrary processor dependency inference.

## Remote primitive exports

Initial independent remote sources can now produce authorized primitive-column
Parquet exports using the shared writer and conditional upload implementation.
One protected destination precedes side effects; staging, local validation and
remote completion remain separate recovery boundaries. Remote materialization
and validation commit together before channel selection. Corrupt or half-written
completion metadata refuses before promotion. The
[focused checks](reviews/remote-export-focused-2026-10-11.log) pass the shared
reader and native completion-revision cases; the
[storage review](reviews/remote-export-storage-review-2026-10-11.md) and
[lifecycle review](reviews/remote-export-lifecycle-review-2026-10-11.md) record the
resolved findings. The [actual R2/Basin check](reviews/r2-engine-export-provider-2026-10-11.json)
passes: after verified transfer but before its catalog completion, the fixture
removes its own host stage. The same operation recovers the same remote object,
retains a newer channel selection on completed retry, and a fresh host reads the
original authorized values and schema. The exports each contain **810 bytes**
and four synthetic rows, including duplicates, null and empty text. This is a
controlled interruption, not a process-kill, unknown-provider-response, transfer
request-count or throughput qualification. Every remote object remains retained.
The [provider review](reviews/remote-export-provider-review-2026-10-11.md) records
the exact boundary. The [combined repository gate](reviews/remote-export-plan-full-check-2026-10-11.log)
passes, including the actual CLI/HTTP Arrow readers and known plan-reason cases.

Library, CLI and HTTP readers resolve an exact retained export under existing
reader admission. They use the configured store, known object length and one
bounded footer decode, with no separate existence request or ordinary full-file
hash. The local fixture verifies range counts, decoded values and release of
reserved memory. Those reservations are admission estimates, not measured
whole-process memory bounds.

Scope is an initial independent source with explicitly authorized primitive
columns. Remote updates, computed/related exports, anonymous hosting and
application release/evidence admission remain open. Completed remote exports
can be read without host staging; unfinished stages require their original
exclusive host. After durable remote materialization and validation, explicit
`plan-export-stage-removal` and existing removal execution can reclaim the exact
closed host file. Its original metadata and remote object remain protected.
Incomplete transfer, changed bytes, forged children, symlinks and active exact
owner grants refuse. Removal reconciles intent/unlink/outcome gaps without
repeating transfer. The [focused checks](reviews/reuse-stage-focused-2026-10-11.log)
pass those cases. The original held-reader fixture returned a whole file for a
range request; its range-correct [follow-up](reviews/held-stage-reader-fixed-2026-10-11.log)
proves cleanup waits both while the configured read opens and while its admitted
stream remains alive. The [independent review](reviews/export-stage-cleanup-review-2026-10-11.md)
records this original-host scope. Partial or losing stages remain protected but
are not counted as completed objects; their accounting and justified retirement
remain required work. No broad remote performance or resource
qualification follows from this slice.

## Generation seal retirement and application readback

`plan-generation-retirement` and `retire-generation` end one seal's standalone
availability through the existing exact-generation retirement service. New
capture and resealing refuse; admitted consumers retain their separate protection.
The immutable seal and family identities remain. Owner grants and physical removal
still have separate eligibility checks. [Lifetime tests](reviews/generation-retirement-lifetimes-2026-10-11.log)
prove exact local reclamation of one exclusive old member object after its
applicable promises end, and cold readability when a selected consumer still
requires the old bytes. The
[transport suite](reviews/generation-retirement-transport-2026-10-11.log) and
[independent review](reviews/generation-retirement-review-2026-10-11.md) cover the
shared Engine/CLI/HTTP path. Failed fixtures initially attempted unsupported
relationship changes; corrected fixtures preserve those guards. Ending retention
below still-required coupled or related descendants remains outside this result.

The [actual SpicyRegs MCP check](reviews/spicy-regs-mcp-export-qualification-2026-10-11-2.log)
passes cold reads of immutable local exports across correction, deletion and an
evidence-only release, with an old application reader retained throughout. Literal
expectations cover duplicate rows, null/empty distinctions, Unicode, BIGINT/VARCHAR
interpretation and authorized columns. Separate DocSpec reads verify exact evidence
changes. The application still labels these files `local_unversioned`: this does
not supply application release/evidence admission, remote transfer, public hosting,
full Comments schema compatibility or Q8 completion. The
[consumer matrix](reviews/consumer-matrix-audit-2026-10-11.md),
[source identities](reviews/spicy-regs-mcp-export-source-2026-10-11.json),
[run instructions](reviews/spicy-regs-mcp-export-run-2026-10-11.md) and
[review](reviews/spicy-regs-mcp-export-review-2026-10-11.md) retain the precise scope.
The first failed fixture used an undeclared table name; using the isolated declared
`comments` table exercises the application's existing publication-status behavior.

## Pending selection is visible in plans

An incomplete `RunPlan` now names the final `selection` handoff. After retained
readback it reports only selection remaining; a retained result remains complete
after a later release is selected. This uses existing metadata and adds no payload
read or status record. The [lifecycle checks](reviews/plan-selection-focused-2026-10-11.log)
include an actual killed CLI worker, unchanged planning records and resume without
payload work. The [independent review](reviews/plan-selection-review-2026-10-11.md)
approves this correction. `required_phase_reasons` additionally distinguishes
`no_retained_completion` from `recovery_retired` using the existing exact
completion/retirement lookup. It does not infer failure, running work or changed
input content, and it adds no payload read or durable record. The
[review](reviews/plan-reasons-review-2026-10-11.md) covers this bounded explanation;
its new assertions pass in the [combined gate](reviews/remote-export-plan-full-check-2026-10-11.log).
`reusable_phase_origins` now connects each observed reusable completion to its
exact retained key and native revision, from the same planning lookup. It adds
no payload read or durable record. The [focused checks](reviews/plan-origins-focused-2026-10-11.log)
cover cross-operation provenance after producer removal, exact retirement and
replacement generations, completed older operations and readback-only recovery.
The [independent review](reviews/plan-origins-review-2026-10-11.md) and README
explain how to inspect consumed inputs and the original runtime. Remaining phase/resource observations and their interruption qualification remain
open.

## Policy reuse and live work observations

A same-consumer refresh can change from captured-input to latest-input policy
without repeating identical joined-value processing. The
[real-process check](reviews/schema-policy-progress-focused-2026-10-11.log)
retains the exact native completion revision and protection, kills workers at
processing/readback, then advances a producer. Latest selection refuses while
original captured selection completes with the old exact values/contributors and
reported lag. The [review](reviews/refresh-policy-reuse-review-2026-10-11.md)
records this policy boundary; validator-specific invalidation remains separate.

Fresh general Engine admission, processing, validation and readback now emit
elapsed work events through existing tracing. The shared native writer reports
start, the first accepted batch, then at most one sample per second while batches
arrive, and close/failure/unknown abandonment. Counters use necessary batch work:
accepted rows and decoded Arrow bytes, with unknown totals. They are not committed
rows, whole-process memory or complete I/O. Lifecycle-table writes use the same
writer quietly. Completed CLI retries and ordinary reads produce no new writer
or phase-start events in the focused check above. The
[independent review](reviews/writer-progress-review-2026-10-11.md) records exact
coverage. This adds no durable status record, scheduler, heartbeat or payload scan.
The [held-writer checks](reviews/writer-progress-drop-fixed-2026-10-11.log) pass
progress before completion, distinct failure/abandonment, pre-commit close and
quiet catalog writing. Its original failure was a test subscriber inactive during
explicit future drop; the corrected fixture keeps that subscriber active and
preserves all assertions. Resource metrics, remaining phase coverage and
performance qualification remain open.

## Scalar validator reuse and overlapping maintenance

Scalar validation now has its own built-in version. A validator change rechecks
retained scalar output without changing computation or per-file reuse identities.
A current readback retains that qualification independently, so retiring its
upstream validation phase neither repeats native inspection nor recreates retired
phase generations. Legacy or older readback proof requires the current check;
already completed operations still return their exact original result.
The [focused checks](reviews/scalar-validator-codec-fixed-2026-10-11.log) cover
actual native field-ID maps, literal duplicate values, cold sibling recomposition,
current-check reuse and strict rejection of unknown retention fields. The
[initial review](reviews/scalar-validator-review-2026-10-11.md) and
[decoder repair review](reviews/scalar-readback-codec-review-2026-10-11.md) retain
the earlier defects and their corrections. The failed decoder run remains in
[its log](reviews/scalar-validator-readback-fixed-2026-10-11.log). This qualifies
the built-in scalar routine validator, not every processor or validator family.
The full gate also exposed an older worker fixture comparing the private record
to the public pin's JSON. Its correction preserves exact public-pin equality,
unchanged full private records, current validator identity and the missing-phase
work checks. Actual killed-worker recovery
[passes](reviews/coupled-snapshot-worker-focused-2026-10-11.log); the
[fixture review](reviews/backfill-readback-fixture-review-2026-10-11.md) and
[failed gate](reviews/lifecycle-validator-parent-full-check-2026-10-11.log) retain
the evidence.

The [overlap fixture](reviews/lifecycle-overlap-cutover-fixed-2026-10-11.log)
retains continuous-backfill readback, admits a correction/deletion/insertion,
and submits sibling backfill with compaction while an old reader stays open.
Sibling cutover correctly refuses pending source work; after the update selects,
its old capture refuses and catch-up selects the new boundary. Exact combined
values and both enrichments survive, old reader values remain unchanged, and
original child completion revisions remain intact. The
[review](reviews/continuous-overlap-review-2026-10-11.md) records this Q2 correctness
subset. Its first fixture incorrectly expected cutover past an unresolved source;
the corrected fixture tests the existing guard instead of weakening it. Sustained
ingestion, native-commit uncertainty and resource scaling remain open. Live-fence worker death now has the separate qualification below.

## Configured parent reads

Existing field-binding history and applied-change checks now read parent manifests
through the configured object adapter. They retain the same bounded cache, exact
identity checks and local convenience path. The
[focused check](reviews/lifecycle-overlap-parent-focused-2026-10-11.log) proves one
parent GET, cached reuse without another request, conflict/scope refusal and exact
configured release decoding using the maintained client against a local fixture.
That invocation passed the parent and retirement cases but failed the initial
overlap fixture described above. The
[independent review](reviews/configured-parent-read-review-2026-10-11.md) records
this metadata-only prerequisite. Remote update writes,
publication and provider qualification remain unfinished; their guards stay closed.

Exports, trusted-file reuse and key replacement now share the configured native
snapshot/inventory reader. It preserves exact paths, inherited file identities,
sparse field IDs and the inventory's memory reservation. Local callers avoid the
unused remote identity-map copy. The
[focused check](reviews/coupled-snapshot-worker-focused-2026-10-11.log) proves one
GET per native metadata object, no inherited payload reads and admission release.
The [review](reviews/configured-snapshot-review-2026-10-11.md) records this bounded
reuse improvement. Remote output creation and result-retention traversal still
need integration; this is not a remote Update or throughput qualification.

## Interrupted local restore

The [actual process-kill check](reviews/restore-interruption-fixed-2026-10-11.log)
passes after restoring missing objects, after verifying/syncing the candidate
catalog before selection, and after selection before returning. A competing host
refuses while the restore process holds the workspace fence. After SIGKILL, a cold
process sees the newer original selection before cutover and the saved selection
after cutover. Retry reuses the restored original objects; duplicate/null/Unicode
values, scalar lengths, immutable scalar-origin evidence and deep verification
remain exact. This closes those local Unix restore interruption boundaries.

The [review](reviews/restore-interruption-review-2026-10-11.md) preserves the
initial fixture's physical-type downcast failure and correction through the
maintained Arrow cast. [The failed run](reviews/restore-interruption-focused-2026-10-11.log)
remains available. Each explicit restore retry creates a fresh catalog candidate,
including after a lost response; unused candidates remain retained. This test does
not establish idempotent catalog creation, power-loss durability, receipt transfer
or provider restore/fencing.

## Advertised local Dagster routes

The [complete adapter suite](reviews/dagster-routes-suite-2026-10-11.log)
passes with the retained Python 3.13/Dagster 1.13.16 environment and the actual
Rust test-util executable, without skipped native cases. One small lifecycle
schedules every documented route through the existing Dagster job: plan, Build,
export, receipt attachment, source Update, schema rename/cutover, scalar backfill
and captured summary refresh. Exact acknowledgment identities, native selected
pins, source/receipt sharing and contributor coverage are checked. A single
catalog-free deep verification checks the summary and its exact producer closure.
The [review](reviews/dagster-routes-review-2026-10-11.md) removed a redundant producer
verification pass. No production adapter change or dependency was needed.

The [export-response-loss check](reviews/dagster-export-recovery-2026-10-11.log)
discards a real completed native export response. Dagster sends the unchanged
request once more and receives the exact completed pin. Native materialization and
validation each execute once; lifecycle records and retained file identities,
sizes and modification times stay unchanged through recovery and later replay.
The [review](reviews/dagster-export-recovery-review-2026-10-11.md) distinguishes this
from losing a host during export transfer. The full adapter suite also retains
the prior actual worker-death and cold-host recovery checks. Selected-provider
scheduling/recovery and sustained scheduling cost remain unqualified.

## Latest local verification

The [current complete repository gate](reviews/remote-update-lifecycle-full-check-2026-10-11.log)
passes formatting, strict all-feature lint, library/integration tests, restore,
worker initialization and the documentation-test command. It includes connected
source-update/local publication-race checks, material-configuration invalidation
and authoritative receipt retirement. Actual R2/Basin update and publication-race
results are separately linked above; ignored provider cases are not counted as
gate executions. The [resource receipt](reviews/remote-update-lifecycle-full-check-2026-10-11.resources.json)
records at least **2,356,895,744 bytes** of free disk against the 1 GiB stop threshold.
Other workspace activity shared the volume; its free-space change is not this
task's storage footprint. The accepted Comments benchmark was not repeated.

[Default-feature library/CLI lint](reviews/remote-update-default-clippy-2026-10-11.log)
also passes. After the gate, [bounded cache cleanup](reviews/continuation-cache-prune-2026-10-11.json)
removed **997,995,714 logical bytes** of inactive debug example files and the empty
environment created by a failed offline dependency resolution. Open-handle checks
preceded removal. Observed whole-volume free space increased **499,503,104 bytes**;
that change is separate from logical file size and shared activity. Current
executables, source corpora, retained results and qualification evidence remain.

The preceding checkpoint passed the [library suite](reviews/lifecycle-observer-library-2026-10-11.log)
and [integration, restore and worker-initialization suites](reviews/lifecycle-retention-recovery-integration-2026-10-11.log).
These include retained scalar validation, overlapping correction/backfill/compaction,
exact obsolete-payload removal, configured object reads and actual interrupted
restore. The suites ran separately after correcting the failures below; they are
not reported as one successful combined invocation. Formatting,
[strict all-feature lint](reviews/lifecycle-observer-clippy-2026-10-11.log) and
the [documentation-test command](reviews/lifecycle-observer-doc-tests-2026-10-11.log)
also pass; the latter discovers no documentation tests.

The first [combined attempt](reviews/lifecycle-retention-recovery-full-check-2026-10-11.log)
passed formatting and strict lint, then found an obsolete collector expectation
that required unused cohort payloads. The [corrected check](reviews/cohort-collector-focused-2026-10-11.log)
also proves that a separate full protection restores the payload requirement in
either traversal order. A [second attempt](reviews/lifecycle-retention-recovery-full-check-fixed-2026-10-11.log)
found an intermittent tracing observation failure. The original writer assertions
now run in isolated processes; both children executed their exact test and passed,
as did the complete library suite. The [independent review](reviews/progress-observer-isolation-review-2026-10-11.md)
records the shared-callsite explanation and its limits. Production writer behavior
was unchanged. Failures and resource receipts remain retained; whole-volume free
space is not attributed to this task or presented as a performance result.

The [full repository gate](reviews/remote-export-plan-full-check-2026-10-11.log)
passes formatting, strict all-feature Clippy, library/integration tests, restore,
worker initialization and documentation tests. It includes exact CLI/HTTP Arrow
export reads and metadata-only explanations of absent versus retired phases.
The [resource receipt](reviews/remote-export-plan-full-check-2026-10-11.resources.json)
records the disk guard and observed free space. Actual R2/Basin and SpicyRegs MCP
checks are separately linked above; ignored opt-in cases are not counted as gate
passes. The accepted 10-million-Comments benchmark was not repeated.

Earlier failures remain in their original logs. The
[previous combined gate](reviews/seal-plan-consumer-full-check-2026-10-11.log)
found an outdated pending-selection assertion, now corrected. The first
qualification-lifetime fixture incorrectly tried to discard selected computed
groups through an unbased Build. Its corrected withdrawn, unselected case
[passes](reviews/qualification-lifetime-withdrawn-2026-10-11-2.log), including exact
removal and cold reconciliation; the
[review](reviews/qualification-lifetime-review-2026-10-11.md) preserves that narrower
scope. Independent and coupled full Builds and the scoped related full Refresh case are
covered above; other descendant lifetimes and foreign qualification roots remain
separate required work.

## Connected Build recovery, inspection and release

Initial Builds now retain the exact native candidate before creation. A committed
native append can be recovered before reopening Parquet or planning SQL, even
when the original producer file is gone. The shared native commit guard refuses
stale appends before new manifests are written. Local metadata publication uses
a synced temporary and create-only final link, so a partial write cannot poison
the retained destination.

The candidate key binds the operation generation, prior processing generation
and exact admitted input. Explicit phase retirement can therefore produce new
work without reusing the previous generation's ownership. The
[existing ownership regression](reviews/connected-build-generation-2026-10-11.log)
and [native recovery tests](reviews/connected-build-focused-2026-10-11-2.log)
pass. Broad tests exposed excessive overlapping memory reservations; saved
metadata now carries an actual-size reservation through its use, and fresh
serialization releases its unused ceiling before native processing. The
[first](reviews/connected-build-library-2026-10-11.log) and
[second](reviews/connected-build-library-2026-10-11-2.log) failing library runs
remain retained. Memory limits were not increased. The
[review](reviews/connected-build-review-2026-10-11.md) covers these fixes.

Routine validation and selected source reads now use the configured object
backend. Inspection keeps its existing footer and bounded sample checks, reuses
known file qualifications, and builds native sample tasks from the guarded file
inventory. This removes a repeated manifest walk and duplicate identity-map copy.
The [populated remote fixtures](reviews/remote-inspection-read-focused-2026-10-11-2.log)
pass exact values, null/default field interpretation, scope refusal, known-file
reuse and request-count checks. The
[inspection review](reviews/remote-inspection-read-review-2026-10-11.md) approves
this shared path; ordinary source reads do not repeat routine inspection.

Release creation now saves its exact destination and protection before writing.
The pending record contains the release identity rather than another copy of the
complete dataset manifest. Material-identical retries reconcile that same object
with one bounded read/hash/decode; only definite absence permits creation.
Completed readback remains the first reuse boundary. Recomputed material after
explicit phase retirement receives a distinct protected release. The
[release tests](reviews/connected-release-focused-2026-10-11.log) and
[independent review](reviews/remote-release-review-2026-10-11.md) pass.

The [actual R2/Basin Engine run](reviews/r2-engine-build-provider-2026-10-11.json)
passes. A fresh synthetic dataset completed admission and native append; the
fixture withheld the processing acknowledgment and removed the original source.
The actual Engine recovered that same table, validated it and retained readback.
A fresh host then selected the same release and streamed exact duplicates, nulls
and an empty string with no query execution. Its
[raw records](reviews/r2-engine-build-provider-2026-10-11.jsonl) retain the pins and
**3,620-byte** release manifest. This was a controlled acknowledgment gap, not a
process-kill or throughput test; all synthetic provider objects remain retained.
The [provider review](reviews/remote-build-provider-review-2026-10-11.md) records
its scope. The [combined repository gate](reviews/connected-remote-build-full-check-2026-10-11-4.log)
passes formatting, strict all-feature Clippy and all enabled tests. The
[resource receipt](reviews/connected-remote-build-full-check-2026-10-11-4.resources.json)
records the run and observed disk headroom. Earlier attempts exposed
an accidentally removed retirement scope branch; restoring the original
prepared-change and protection rules passes the unchanged
[retirement regression suite](reviews/connected-retirement-regression-2026-10-11.log).
The subsequent full run exposed a concurrent native-append loser before release
selection and tests that confused pending intents with completed phases. The
[reconciliation review](reviews/candidate-concurrent-reconcile-review-2026-10-11.md)
covers one exact-candidate reload after failure, with no query or append retry.
Completion assertions now select the `phase/` records explicitly. The
[three focused regressions](reviews/connected-build-concurrency-regressions-2026-10-11.log)
and [repeated concurrency check](reviews/candidate-retry-race-repeat-2026-10-11.log)
pass. Failed gate logs remain retained.

The public `Engine::with_remote` constructor accepts the existing explicit
configuration and preserves local host custody and execution limits. Remote
lookups of an unknown dataset do not create catalog state. Unsupported operations
refuse before source or lifecycle mutations; the qualified Build scope is the
first selection and recovery of that operation. The
[startup fixtures](reviews/remote-startup-selection-2026-10-11.log) verify custody,
redacted diagnostics and early refusal without network access. Two real prepared
candidates also prove the final selection rechecks this boundary, preserves the
losing readback and reuses the completed winner without query execution. The
[independent startup review](reviews/remote-startup-review-2026-10-11.md) records
the provider and constructor evidence separately.

CLI and loopback HTTP now accept `--remote remote.json`, reusing the same
explicit catalog/S3 properties, secret environment references and Engine. Selected
source reads stream through the configured Engine; the local default retains its
independent reader. Unsupported direct local commands refuse before startup or
output effects. Configuration parse failures omit sensitive values, and loopback
binding remains required. The
[transport review](reviews/remote-cli-review-2026-10-11.md) distinguishes routing
and refusal tests from a successful provider CLI/HTTP run; the retained provider
test exercised Engine directly. The [default-feature CLI checks](reviews/remote-cli-default-features-2026-10-11.log)
also pass remote-feature refusal, the unchanged local command and early loopback
enforcement. [Default-feature library/CLI Clippy](reviews/remote-cli-default-clippy-2026-10-11.log)
passes with warnings denied. Disabled test-only imports produce existing
integration warnings; the strict all-feature gate passes. This checkpoint does not qualify remote updates,
related refresh, computed groups, maintenance, multi-host races or the remaining
requirements above. The accepted local Comments benchmark has not been rerun.

## Recoverable remote admission and direct S3 queries

The shared Build admission service now saves exact remote input destinations and
protection before transfer. Resume resolves the saved operation generation before
opening the producer file. Matching retained bytes are reused; only definite
absence permits another conditional upload at the same destination. Lost write
responses reconcile that destination. Completed admission uses availability checks
without another upload or payload read. Pending records remain distinct from
qualified creation evidence and are included in operation recovery metadata.

The [Engine admission tests](reviews/remote-source-admission-tests-2026-10-11.log)
pass reservation/transfer interruption, source removal, lost responses, authorization
failure, wrong identity and independent-operation recovery. The
[review](reviews/remote-source-admission-review-2026-10-11.md) closes the original
permanent-retry-refusal and disconnected-test findings. These are actual Engine
calls using localhost S3 and the maintained local catalog. Concurrent unfinished
attempts may duplicate transfer effort; conditional creation prevents overwrite.
No distributed lease or second authority was added.

Remote composition now registers the maintained S3 reader in the existing shared
DataFusion runtime, using the same explicit credentials and configured resource
limits. Queries stream remote Parquet without staging a local payload copy.
The [query fixture](reviews/remote-s3-query-tests-2026-10-11-2.log) passes column
selection, filtering, duplicates and nulls. Build SQL uses maintained query-only
options to reject COPY, DDL and session mutation before execution. The original
[test failure](reviews/remote-s3-query-tests-2026-10-11.log) is retained: the fixture
assumed Utf8 rather than DataFusion's Utf8View; its small oracle now uses Arrow's
cast. The existing locked object_store package gains its AWS feature; this also
adds the feature's required lockfile dependencies.

A [fresh R2/Basin append](reviews/r2-native-append-provider-2026-10-11.json) passes
maintained native writing, catalog commit, scoped file inventory and exact fresh
catalog-free readback of duplicate/null rows. Its
[raw result](reviews/r2-native-append-provider-2026-10-11.jsonl) retains the exact
references. The selected object closure is **6,958 bytes**, plus **775 bytes** of
initial candidate metadata; all synthetic objects remain retained. This measures
visible referenced bytes, not bucket-wide storage or a performance workload.
The [probe review](reviews/native-append-probe-review-2026-10-11.md) approves after
adding explicit integer-null and decoded-row collection checks.

Basin returned gzip metadata without setting the table's future-write compression
property. A [bounded metadata inspection](reviews/r2-native-append-codec-2026-10-11.json)
identified that real compatibility issue. Selected pins now follow the maintained
reader's compression behavior while preserving canonical URI, scope and ownership
checks. The [populated gzip fixture and storage tests](reviews/remote-object-backend-tests-2026-10-11.log)
and [independent review](reviews/selected-gzip-review-2026-10-11.md) pass without
repeating inherited payload reads.

The [complete repository gate](reviews/remote-admission-query-full-check-2026-10-11.log)
passes. A final startup-only endpoint normalization then passes the
[focused remote suite](reviews/remote-query-final-tests-2026-10-11.log); the
[query review](reviews/remote-s3-query-review-2026-10-11.md) covers that supplement.
[Strict all-feature lint](reviews/remote-query-final-clippy-2026-10-11.log) and
[local-feature lint](reviews/remote-query-local-feature-2026-10-11.log) also pass.
Public constructors still select local storage, and remote native Build processing
deliberately refuses. Exact candidate/append recovery, release completion, guarded remote
selection and fresh-host Engine readback remain the next connected work. Remote
maintenance, multi-host qualification and the wider requirements table remain
open. The accepted full local Comments benchmark was not rerun.

## Shared native pins and bounded metadata reads

The engine now owns one private object backend for native pin creation, direct
manifest reads and completed-phase availability. Remote native inventory and
identity reads bind to the same configured storage. Scope checks precede manifest
access; new files require candidate containment, while inherited files retain
their captured owner and digest. New nonempty payload identities use one streamed
GET. Maintained manifest decoding still requires a separate read of new native
metadata; inherited identities skip that hash pass.

Bounded JSON reads fill one admitted buffer, hash it and parse those same bytes.
Completed-phase reuse checks file availability and size without reading payloads.
The [remote object tests](reviews/shared-manifest-tests-2026-10-10.log) and
[cancellation tests](reviews/shared-manifest-cancellation-tests-2026-10-10.log)
pass, including actual held-GET cancellation through the engine's manifest reader.
The worker keeps its memory and execution admission until decoding finishes.
The [pin review](reviews/shared-object-io-review-2026-10-10.md) and
[manifest review](reviews/shared-manifest-io-review-2026-10-10.md) approve the
scoped changes. Inventory admission now precedes copying shared identities.
The [local-feature Clippy check](reviews/shared-object-local-feature-check-2026-10-10.log)
and [complete repository gate](reviews/shared-object-manifest-full-check-2026-10-10.log)
pass. Its [disk guard](reviews/shared-object-manifest-full-check-2026-10-10.resources.json)
observed at least **9,406,337,024 bytes** free against a 1 GiB stop threshold;
this is whole-volume capacity, not attributed storage usage or a benchmark.

Public engine constructors still select local storage. Standalone verification
and retention traversals still select local readers explicitly. Remote admission,
protected attempt locations, DataFusion inputs, release writes and complete
selection/readback remain unfinished; the
[next implementation analysis](reviews/remote-build-seams-2026-10-10.md) identifies
those concrete connections. This checkpoint adds no dependency, public workflow,
remote maintenance capability or representative performance claim.

## Shared local and remote candidate creation

Local and remote candidate creation now use the same bounded serializer and
admitted worker. Remote creation uses the existing conditional OpenDAL writer,
with no additional payload read, digest pass, nested reservation or automatic
write retry. The caller retains the exact metadata URI before effects; mismatched
locations and unsupported compression refuse before writing. Registration follows
an acknowledged object write. A catalog error leaves the immutable object available
for reconciliation, while cancellation during registration can still leave an
unknown committed result.

The [focused HTTP tests](reviews/shared-candidate-tests-2026-10-10-2.log) pass
conditional creation, conflict, lost response, held-write cancellation, location
and compression refusal, and successful creation followed by catalog failure.
They check exact bytes and request sequences without implying process-crash or
real-provider fault qualification. The first compile failure is retained in its
[original log](reviews/shared-candidate-tests-2026-10-10.log). The
[independent review](reviews/shared-candidate-review-2026-10-10.md) approves, and
the [full repository gate](reviews/shared-candidate-full-check-2026-10-10.log)
passes with its [free-space guard](reviews/shared-candidate-check-resources-2026-10-10.json).

A [fresh actual-provider run](reviews/r2-shared-candidate-provider-2026-10-10.json)
through the shared helper also passes. Its
[readback](reviews/r2-shared-candidate-provider-2026-10-10.jsonl) preserves sparse
field IDs, schema, UUID, properties and the exact metadata URI; fresh catalog and
catalog-free readers agree. The synthetic metadata is **775 bytes**, remains
retained, and contains no data payload. Remote Engine admission, native pinning,
release/evidence completion, transfer recovery and multi-host maintenance remain
unfinished. The next integration must share explicitly configured object I/O,
preserve protection boundaries and stream each new remote object identity once.

## Basin candidate registration and remote write failures

Basin now has actual-provider evidence for registering a DocSpec-prepared empty
Iceberg table without changing its field identities. The
[fresh scoped run](reviews/r2-candidate-profile-provider-2026-10-10.json) and
[native readback](reviews/r2-candidate-profile-provider-2026-10-10.jsonl) preserve
field IDs **7 and 42**, the table UUID, schema, field-ID high-water mark, properties,
table location and exact metadata URI. A fresh catalog client and a catalog-free
pinned reader recover the same native metadata. The metadata object is **775
bytes**; it and its synthetic namespace remain retained. No data payload,
multi-host execution, cleanup or complete remote Engine path is qualified here.

The first [Rust attempt](reviews/r2-candidate-provider-2026-10-10.json) failed at
registration after creating its **757-byte** metadata object. A bounded
[read-only reconciliation](reviews/r2-candidate-reconciliation-2026-10-10.json)
found the exact table absent and the object retained. One explicitly diagnosed
registration replay reused that object without uploading it again: Basin returned
[HTTP 400 `InvalidLocation`](reviews/r2-candidate-registration-diagnostic-2026-10-10.json),
requiring metadata beneath `s3://spicy-regs/__r2_data_catalog`. The successful new
run uses a fresh UUID child beneath that profile and keeps the writer confined to
that child. The failure did not require replacing the catalog or weakening field
identity. Both outcomes remain evidence. An earlier Python reconciliation failed
to decode HTTP compression; its [invalid result](reviews/r2-candidate-reconciliation-invalid-2026-10-10.json)
is explicitly excluded from the table-absence conclusion.

The [remote-write fault suite](reviews/remote-write-fault-tests-2026-10-10.log)
also passes against real localhost HTTP through OpenDAL. It transfers multipart
bytes before refusing a wrong digest, then aborts only that unfinished upload.
Accepted PUT and multipart completion followed by lost responses reconcile through
readback without another write. Canceling a caller after the server receives its
PUT keeps byte admission until the worker finishes. This proves those local
transport boundaries, not R2 fault behavior, process death, durable resume or
whole-process memory limits. Existing shared-budget tests separately cover worker
slot retention.

Independent reviews approve the [provider probe](reviews/r2-candidate-probe-review-2026-10-10.md)
and [local failure cases](reviews/remote-write-fault-review-2026-10-10.md). The
full [repository gate](reviews/remote-candidate-full-check-2026-10-10.log) passes:
formatting, strict all-target/all-feature Clippy, library/integration, restore,
worker-initialization and documentation checks. The existing external Comments
plan probe remains ignored. A [free-space guard](reviews/remote-candidate-check-resources-2026-10-10.json)
kept this check bounded; sampled whole-volume free space stayed above its stop
threshold. This is not a benchmark or an attribution of workstation disk growth.
The shared candidate integration above now reuses that bounded serializer and
admitted create-only writer. Namespace/attempt protection remains the caller's
responsibility. Remote native admission, release/evidence completion, transfer
recovery and multi-host maintenance remain unfinished.

## Rust create-only R2 objects and streaming readback

The optional remote composition now supplies a maintained conditional writer and
native table I/O from the same resolved provider configuration. Metadata creation
and bounded local-file upload use OpenDAL's `if_not_exists` option; both ordinary
PUT and multipart completion refuse an existing destination. Upload hashes its
single source pass and checks retained length/digest before close. Unknown write
outcomes have a distinct refusal and require explicit identity reconciliation.
There is no automatic write retry or durable partial-multipart resume.

Independent readback hashes one streamed range response with backpressure and
exact byte counting, plus size checks before and after. It does not collect the
object or issue one GET per MiB. Empty objects use only size checks and the empty
digest. The [localhost checks](reviews/remote-objects-streaming-tests-2026-10-10-2.log)
observe HEAD/GET/HEAD for a nonempty object and cover tail corruption, short
responses, changed size, scope refusal and metadata spare-capacity admission.
The prior failed fixture run is retained: macOS accepted sockets inherited
nonblocking mode; the dedicated test server now uses blocking sockets with
bounded waits. Small wrong-digest uploads refuse before publication.

The [actual Rust/provider receipt](reviews/r2-rust-objects-provider-2026-10-10.json)
and [raw output](reviews/r2-rust-objects-provider-2026-10-10.jsonl) pass concurrent
metadata creates, repeated winner refusal, multipart replacement refusal and one
exact readback per winner in a fresh synthetic SpicyRegs prefix. The multipart
winner contains **17,825,811 bytes**. A scoped, read-only
[storage inventory](reviews/r2-rust-objects-retained-storage-2026-10-10.json) records
**17,825,833 visible bytes** and no unfinished multipart uploads at observation.
The synthetic objects remain retained; no production objects or provider policy
changed. Source and executable digests bind the probe. This is correctness
evidence, not a throughput, network-request or whole-process memory measurement.

The adapter charges owned metadata capacity and retains worker admission through
caller cancellation. Upload buffers/part inventory and read buffers have explicit
admission allowances; native HTTP allocation and aggregate RSS remain unqualified.
The [independent review](reviews/conditional-remote-objects-review-2026-10-10.md)
approves the corrected implementation. Multipart failure after transfer starts,
lost close responses and active-I/O caller cancellation now have the local HTTP
evidence above; real-provider faults and process recovery remain unqualified.
The direct optional OpenDAL declaration uses the already locked **0.57.0** package;
no new package/version was added by this checkpoint.

These are shared storage primitives. Remote native source admission, complete
release/evidence availability, retained transfer/readback phases, single Basin
selection, multi-host fencing and remote maintenance/restore remain unfinished.
The local CLI/HTTP engine does not acquire those capabilities from this probe.

## Dependent refreshes retain compacted producer files

Joins and summaries now capture each producer's selected equivalent source
layout at protected admission. Processing, contributor evidence, recovery and
retention use those exact files even after another compaction. The logical input
version stays unchanged; qualified change history still checks its canonical
endpoints. Older records without a capture retain their canonical interpretation.
The shared maintained readers preserve original row occurrences. This extends the
existing compaction path without adding a second selection or metadata cache.

The [focused suite](reviews/related-compacted-input-tests-2026-10-10.log) passes
full and subsequent incremental joins/summaries, old/new compacted inputs,
duplicate/null-key moves, retired-history fallback, completed-processing reuse,
legacy recovery and phase-only retention. Independent value/contributor oracles,
full-versus-forward changes and explicit deep verification agree. A forged
replacement with changed values refuses. The
[blind review](reviews/related-compacted-input-review-2026-10-10.md) approves after
fixing the legacy aggregate fallback and adding the subsequent-refresh case.

Ordinary reads do not compare full canonical and compacted payloads. Explicit
deep verification still reconstructs canonical inputs and checks equivalence;
this checkpoint therefore does not make every original layout reclaimable.
Contributor-table compaction, selected representation-authority retirement and
broader lifetime/process qualification remain open. No representative latency or
disk-saving claim follows from these synthetic correctness cases.

Both changes pass the [repository gate](reviews/remote-related-full-check-2026-10-10.log):
formatting, strict all-target/all-feature Clippy, library/integration, restore,
worker-initialization and documentation checks. The existing external Comments
physical-plan probe remains explicitly ignored. The accepted full-corpus
benchmark was not repeated; the new evidence covers these changed behaviors.

## Native read measurements and shared footer inspection

Qualification can now retain maintained Iceberg `ScanMetrics` while consuming
ordinary, projected and occurrence streams. The optional observer keeps one
active counter plus completed totals, with no extra payload pass or per-file
history. Ordinary readers create no observer. The counter measures attempted
native range bytes, including footers and delete files; it excludes manifest
planning, backend retries and transport overhead. Early drop/error samples are
observations, not final canceled-I/O totals.

The [focused fixture](reviews/native-scan-observation-error-tests-2026-10-10.log)
passes exact values, nulls, schemas and independently read occurrence locations.
On its wide-text input, full reads request **5,313,491 bytes**, while narrow reads
request **1,050,136 bytes**, through the same native implementation. Per-file
scalar selection shows the same reduction. Error and partial-drop cases retain
sampleable counters without new I/O. These are fixture range measurements, not a
representative speedup or network measurement. The
[blind review](reviews/native-scan-observation-review-2026-10-10.md) approves.

Routine footer inspection now uses the table's native FileIO and maintained
Parquet push decoder. It reads the final eight bytes once, bounds the declared
footer before requesting its disjoint body, and preserves size/schema/row checks,
known-file reuse and admitted worker ownership. The
[focused tests](reviews/shared-footer-tests-2026-10-10.log) exercise local and
maintained memory storage, exact requested ranges, short reads, malformed tails
and refusal before oversized body requests. The already locked `bytes` package
is now a direct test dependency for the counting reader; no package version or
production dependency changed. Decoder heap and backend buffering remain outside
an exact RSS claim. The surrounding admission/pin service still requires remote
integration; changing this helper does not make that service remote-capable.
The [independent review](reviews/shared-footer-provider-probe-review-2026-10-10.md)
approves the prerequisite and records the remaining qualification limits.

The [full repository gate](reviews/native-readers-full-check-2026-10-10.log)
passes formatting, strict all-target/all-feature Clippy, library/integration,
restore, worker-initialization and documentation checks. The existing external
Comments physical-plan probe remains explicitly ignored. This checkpoint adds no
production dependency and does not rerun the accepted full-data benchmark.

## Live R2 create-only primitives

The [frozen probe](../experiments/r2_conditional_create.py) and
[provider evidence](reviews/r2-conditional-create-provider-2026-10-10.jsonl)
qualify a prerequisite for immutable remote objects in the existing SpicyRegs
bucket. In a fresh isolated prefix, concurrent conditional PUTs produce one
success and one HTTP 412 refusal; repeating the winning PUT also refuses. Two
multipart uploads start before either completes: the first completion succeeds,
the delayed competing completion refuses with HTTP 412, and exact size/SHA-256
readback confirms the original winner. Each selected object is read once after
the competing writes. This tests provider primitives through retained boto3
1.42.33, not Rust integration, transport-response loss or throughput.

The visible synthetic objects and the losing unfinished multipart upload remain
retained under the exact prefix and upload identities in the evidence. No
production object, catalog table, policy or expiration setting changed. The
accepted multipart object is 5,242,896 bytes; incomplete-part storage is separate
and not claimed as reclaimed. No corpus download or local acceptance rerun occurred.

The pinned OpenDAL S3 implementation carries `If-None-Match: *` on both PUT and
multipart completion. Iceberg FileIO still exposes no conditional-write option,
so the Rust object adapter must use and qualify that maintained capability before
remote publication. The provider result does not close bulk transfer reuse,
single-authority selection, multi-host fencing, remote protection or restore.

## Avoid redundant join and metadata reads

Cardinality checks now first prove the constrained input's matchable keys unique
with maintained DataFusion grouping. When unique, they skip the partner's payload
scan. Duplicate keys retain the matched-key proof, preserving legal unmatched
duplicates, composite/null keys and both roles of a self-join. The
[focused checks](reviews/duplicate-first-cardinality-tests-2026-10-10.log) pass
exact value/evidence cases and observe zero partner executions with one constrained
execution for the unique many-to-one check. Duplicate branches execute the partner
once and constrained input twice. The
[independent review](reviews/duplicate-first-cardinality-review-2026-10-10.md)
approves; these counts are not a representative throughput or memory result.

Pinned metadata now uses one bounded FileIO range read for both its digest and
native interpretation. Local and injected storage share the implementation;
`max_metadata_bytes` caps stored bytes and decoded JSON separately. Maintained
`flate2` handles gzip without a second decoded-byte buffer. Size checks surround
the read; snapshot/schema identity remains exact. The API now accepts the
operation's shared budget. Opening work retains temporary admission through
worker cancellation, while returned tables remain subject to their callers'
lifetime accounting. This is neither an atomic object-version fence nor a complete
retained-table memory bound.

The [focused metadata checks](reviews/pinned-metadata-tests-2026-10-10.log) pass
plain/gzip decoding, configured limits, corrupted metadata and local/injected I/O.
The [first gate](reviews/join-metadata-full-check-2026-10-10.log) caught an unused
fixed copy-buffer allowance rejecting small reader budgets. Metadata workers now
use their own byte reservations through the same shared worker limiter; copy/hash
workers retain their existing allowance. The
[small-budget checks](reviews/pinned-metadata-small-budget-tests-2026-10-10.log)
pass after that correction. The
[review](reviews/pinned-metadata-review-2026-10-10.md) records the scope and
remaining resource limitations.

The [final repository gate](reviews/join-metadata-full-check-2026-10-10-2.log)
passes formatting, strict all-target/all-feature Clippy, library/integration,
restore, worker-initialization and documentation checks. It includes the added
small-budget cancellation case: both worker capacity and owned bytes remain
reserved after caller abort and recover after actual worker exit. The existing
external-data physical-plan probe remains explicitly ignored. The original failed
gate and focused repair checks remain retained.

This removes the metadata reread and supplies injected native I/O for the next
remote slice. Remote admission, object ownership, bulk readers, publication and
maintenance still require integration and provider qualification. No full-data
benchmark or real-provider operation was repeated for this checkpoint.

## Live R2/Basin catalog foundation

The optional `remote` feature uses maintained Iceberg REST and OpenDAL S3 adapters.
It resolves credentials from environment references, redacts catalog debug output,
and bounds REST connection/request time. The
[independent review](reviews/r2-catalog-foundation-review-2026-10-10.md) caught
and resolved a missing REST-specific HTTPS feature and absent request deadlines.
The [resolved feature record](reviews/r2-resolved-features-2026-10-10.json)
keeps this optional stack distinct from the default local build.

Using the existing SpicyRegs bucket and Basin catalog, the
[live synthetic probe](reviews/r2-catalog-provider-2026-10-10.jsonl) **passes**:
an actual server expected-snapshot conflict rejects the stale candidate, the
winning rows remain selected, and a fresh client recovers exact native rows after
an injected lost commit response. The [run receipt](reviews/r2-catalog-provider-2026-10-10.json)
identifies the isolated namespace. Test objects remain retained; no existing table,
production dataset or maintenance policy was changed. The earlier
[read-only preflight](reviews/r2-provider-preflight-2026-10-10.json) is retained.

The [full gate](reviews/schema-dagster-remote-full-check-2026-10-10.log) passes
for the combined local checkpoint and initial adapter. The final HTTPS/client
adjustment additionally passes its network-free unit tests, strict all-target
lint and example build in the [follow-up](reviews/r2-catalog-final-check-2026-10-10.log),
followed by the live probe. This is coverage across runs; the complete suite was
not repeated after that adapter adjustment. The offline dependency check's
[missing-package failure](reviews/r2-catalog-build-2026-10-10.log) and subsequent
[successful resolution/build](reviews/r2-catalog-build-2026-10-10-2.log) remain retained.

This qualifies the native catalog/lifecycle seam only. Bulk transfer/reuse,
independent remote release admission, Basin-selected native release delivery,
multi-host ownership, protection/expiration and restore remain unfinished.
The [next-slice review](reviews/remote-publication-next-slice-2026-10-10.md)
identifies the remaining filesystem and reader dependencies without introducing
a second release authority.

## Compare retained column renames and reordering

Source comparisons now align compatible root fields across retained schema edits.
They use the before endpoint's field order and names while reporting the schema
change separately. Both counts and streamed members retain value and occurrence
identity; changed schemas use the existing full comparison path.

The [independent review](reviews/stable-schema-comparison-review-2026-10-10.md)
caught coincident numeric field IDs from unrelated datasets and ordinary full
rebuilds. Relaxed name/order alignment now requires the same dataset and an exact
native schema retained in the other endpoint's history. Unknown correspondence
keeps the previous refusal. Additional canonical metadata reads have explicit
size checks and scoped admission. This does not establish global field identity
across arbitrary rebuilds or add a payload verification pass.

Positive rename/reorder/value-change cases and negative coincident-ID cases pass
in both directions, both identity modes and automatic/forced full comparisons in
the [repository run](reviews/schema-dagster-remote-full-check-2026-10-10.log).

## Dagster recovery after actual process death

The [complete adapter suite](reviews/dagster-inflight-tests-2026-10-10.log)
passes with real Python SIGKILL during an unfinished native operation, including
a separate case that also kills and reopens the Rust host. Processing has already
completed durably at this boundary. A replacement Python worker resubmits the
exact original request after the private source locator is removed. Completed
processing records and retained file hashes, sizes and modification times stay
unchanged; work traces show only missing phases execute. Completed replay preserves
the exact selected pin and lifecycle state.

The [independent review](reviews/dagster-inflight-recovery-review-2026-10-10.md)
required direct observation of the HTTP submission and a bounded interruption
deadline below its socket timeout. The live-host case now waits for the surviving
native operation to finish before testing replacement reconciliation; the
host-kill case separately tests cold recovery. These local cases do not establish
arbitrary-instruction crashes, simultaneous competing-attempt deduplication,
power-loss durability or remote recovery.

## Continuous backfill recovery and obsolete-file removal

The first source capture now survives an admission race. If ingestion advances
before protected admission, the engine retains the exact parent and child with
their input protection, then recaptures before computing obsolete work. This
keeps the bounded intake-fence fallback available under repeated source movement.
The regression covers both a new accepted input and a newly selected source.

Actual SIGKILL tests at acknowledged admission, file completion, assembly,
validation, readback and selection boundaries resume through a fresh CLI process.
They compare exact values, occurrence coverage and retained evidence, including
source edits between attempts. Work traces confirm that recovery executes only
missing phases; completed retries do no payload work.

The retention case supersedes a child, independently retires its recovery,
phase and readback promises, and physically removes only its obsolete output.
An output reused by the selected child remains protected and readable after
reopening the catalog. Retirement itself does not delete bytes, and removal
retries preserve the exact recorded outcome.

The [independent review](reviews/continuous-process-retention-design-review-2026-10-10.md)
found the admission race and approved its repair. The
[targeted run](reviews/continuous-lifecycle-scalar-targeted-2026-10-10.log)
passes strict lint and the affected unit, recovery and retention cases.
These checks do not qualify death while a live intake fence is held, death inside
a native commit, concurrent reader/removal races or large-history performance.

## Scalar reads select consumed columns

Missing scalar file computations now use the existing native selected-column
reader and DataFusion physical expressions compiled against that selected schema.
Authored field IDs, field metadata, defaults, nulls and stored occurrence origins
retain their interpretation. Completed work still resolves before payload reads.
This adds no reader implementation, payload pass, cache or retained data.

The [independent review](reviews/scalar-dependency-read-review-2026-10-10.md)
found that Iceberg decodes every column when none of the requested fields exists
physically. The scalar path now authorizes native selection only when its captured
file descriptor contains a selected primitive field's column metric, including
stored origins. Without that evidence, it retains the previous full-batch check
and then selects Arrow columns before evaluation. Metric sizes do not estimate
decoded memory; their field IDs rely on the existing admitted native-file trust
boundary. This is not a general raw-decoder allocation bound.

Fixtures cover exact values and addresses with reordered/reused names, repeated
dependencies, field metadata, wide unused values and compacted origins. New
constant-only and absent optional/default-field cases check the conservative
memory refusal and exact results with adequate allowance. Native requested-byte,
elapsed-time and whole-process memory improvements remain unmeasured.

The [complete repository gate](reviews/continuous-scalar-full-check-2026-10-10-2.log)
passes formatting, strict lint and all-feature tests, including the new scalar
fallback, continuous recovery and retention cases. The earlier
[attempt](reviews/continuous-scalar-full-check-2026-10-10.log) stopped at an
integration fixture's private-type reference; the fixture now uses public native
manifest APIs. Production visibility was not widened. The external full-data
physical-plan probe remains ignored; no performance workload was repeated.

## One recoverable scalar backfill across advancing source versions

The local engine now implements `continuous_backfill` and
`plan_continuous_backfill`, with thin CLI and HTTP entry points. One immutable
`ContinuousBackfillSpec` retains the user's original target and authored input
field IDs. Exact child requests capture successive selected sources. They use the
existing scalar processing, file completions, validation, readback and owner
protections; an unchanged file does not need another computation. An intermediate
child cannot select through the ordinary public backfill API.

Selection checks the original target through accepted history, including
same-definition competing replacements and changes that later revert. Compatible
source updates and sibling groups can compose. A full rebuild that renumbers an
authored field refuses; this does not implement global source-field identity
across arbitrary rebuilds. Schema changes still fence the existing writer
definition, and nested/global computations remain outside this scalar path.

After a finite number of optimistic attempts, a host-bound monotonic fence stops
new source admissions for the requested bounded interval. Previously admitted
requests can finish. Unresolved requests remain retained and visible; the
controller never abandons them to force convergence. The drain checks pending
admissions only when the lifecycle revision changes. Expiry releases admission
policy and leaves expensive completed work resumable. The deadline does not bound
a stalled native commit while a dataset lock is held; that delay needs measurement.
These lease semantics qualify only the exclusively owned local catalog.

The shared selection commit records the winning child, parent completion and any
active parent-owned fence closure together. An optimistic concurrent retry also
consumes an active fence owned by the same parent. Fence acquisition checks the
parent under the same lock as registration, so an abandoned or completed parent
cannot install another fence. Completed retries resolve their original child
before current-head or lease checks; completed planning avoids later history work.

Control records contain metadata references, without duplicating the payload
protection graph. Each child uses existing protected admission. Superseded
children receive exact abandonment decisions and can use ordinary recovery
retirement; shared phase and result lifetimes remain independent. Parent
abandonment stops child completion/selection and closes its fence without deleting
work. Parent completion follows the winning child's availability retirement.
Typed inventory handling includes these records in retention and restore.

Independent [consistency](reviews/continuous-controller-consistency-review-2026-10-10.md)
and [resource](reviews/continuous-controller-resources-review-2026-10-10.md)
reviews cover the implementation. The resource review prompted metadata admission
before full result decoding and removal of an unnecessary authority copy. No
new scheduler, SQL database, cache or data-processing engine was introduced.
History proofs remain bounded metadata work at mutable admission/selection
boundaries; no whole-process memory or full-scale backfill performance claim is made.

The [repository gate](reviews/continuous-controller-full-check-2026-10-10.log)
passed strict lint and the new unit cases, then stopped in an older history
fixture whose default 32 GiB scratch reservation exceeded available disk during
the run. That tiny fixture now requests 16 MiB; production limits are unchanged.
The [continuation](reviews/continuous-controller-gate-continuation-2026-10-10.log)
passes that corrected case, the complete integration target, isolated restore and
worker tests, and documentation checks. The
[final focused run](reviews/continuous-controller-final-check-2026-10-10.log)
passes formatting, strict lint and the controller unit/integration suites after
the last review correction. Every gate component is covered across these runs;
this is not an uninterrupted gate pass. The external Comments physical-plan probe
remains explicitly ignored, and no full-data performance workload was rerun.

Earlier targeted attempts retain a corrected deletion-fixture schema and two
integration findings in the new lineage proof: admitted source paths may move
into retained storage, and only some request types populate the optional
`Operation::base_manifest`. The proof now uses material request identity and the
exact accepted base receipt. Passing fixtures cover native recovery, source edits,
target conflicts, intake/drain/expiry, same-parent fence adoption, malformed
pending and completed control records, retired result availability and
fresh-catalog restore at the original workspace. They do not complete R3:
broader dependency/evolution semantics, related-input races, process-death windows,
retirement/removal races and population/history/resource scaling remain open.

## Complete source-admission accounting before cutover

Strict backfill and schema selection now account for every accepted source
request, including unfinished requests below the selected source boundary.
Each request must belong to the accepted selection history or have an exact,
later abandonment decision. A later full build cannot silently resolve an older
request. An unresolved request returns `pending_source` while preserving the
completed candidate, validation and readback for exact retry.

The shared proof traverses accepted history once and scans operation records
once from one captured lifecycle view. It reads metadata only and accepts retained
ordering receipts after historical result availability and recovery retirement.
Malformed receipts, request identities, abandonment decisions and missing or
duplicate source sequence numbers refuse. Both supported saved-operation formats
are checked; an older schema operation resolves its own source admission through
the same guarded selection, without exempting another unfinished request.

Work grows with retained operations and selections, with `O(H log H)` map/set
operations and linear serialized metadata processing. A conservative cumulative
metadata allowance refuses oversized histories before further decoding. This is
neither a whole-process memory proof nor population-scale performance evidence.
The proof runs at strict cutover and requested backfill planning, not ordinary
reads or every source update.

This is the admission prerequisite identified by the independent
[consistency design](reviews/continuous-backfill-design-consistency-2026-10-10.md)
and [resource design](reviews/continuous-backfill-design-resources-2026-10-10.md).
The [continuous scalar controller](#one-recoverable-scalar-backfill-across-advancing-source-versions)
now implements those coordination mechanisms. This older prerequisite checkpoint
does not by itself qualify that workflow or complete the broader R3 requirement.

The [metadata checks](reviews/cutover-admissions-unit-2-2026-10-10.log),
[real operation checks](reviews/cutover-admissions-integration-2026-10-10.log)
and [saved-format checks](reviews/cutover-admissions-formats-2026-10-10.log)
pass. They cover hidden admissions stopped at durable phases, cold retry,
unchanged completion records/output timestamps, independent values, retired
history and both supported formats. The initial
[unit attempt](reviews/cutover-admissions-unit-2026-10-10.log) exhausted the
fixture's memory admission before reaching the proof; only the fixture budget
changed. Production limits are unchanged.

The [independent review](reviews/cutover-admissions-implementation-review-2026-10-10.md)
approves the corrected prerequisite. The
[repository gate](reviews/cutover-admissions-full-check-2026-10-10.log) passed
lint, library and the other integration cases but found an older race fixture
expecting cutover while its replaced source request remained unresolved. The
fixture now proves inherited file reuse before executing the candidate, checks
`pending_source`, and explicitly abandons that request before retrying.
The [focused continuation](reviews/cutover-admissions-continuation-2026-10-10.log)
passes strict lint, that corrected case, restore, worker-isolation and documentation
checks. Formatting also passes. Every gate component is covered across these
runs; this is not an uninterrupted gate pass. The external Comments physical-plan
probe remains explicitly ignored, and no full-data performance workload was rerun.

## Exact streamed endpoint comparison

The Rust engine, CLI and HTTP now expose changed members with typed values,
before/after occurrence addresses and a versioned description of the exact
endpoints, comparison identity and chosen path. Value comparison preserves
duplicate counts; occurrence comparison also detects equal-valued replacement
with a new birth identity. Counts and row streams use the same admission and
metadata interpretation. Consumers needing both should count the streamed rows,
without requesting another full comparison.

Identical field-group pins skip payload reads unless full comparison is requested.
Compatible local source comparisons can report `forward_changes`, reading the
qualified applied rows between the requested versions. Missing or retired history,
reverse comparisons, unsupported groups, changed schema rules and history limits
select `full` with an explicit reason; `force_full` always uses the endpoint path.
Present invalid history refuses instead of silently falling back.
Metadata effects distinguish input references, coverage, definitions,
schema rules, source/contributor evidence and computed execution evidence.
Default-only rule edits can report a schema effect and no value difference.
Computed groups use their retained source addresses. Incompatible visible field
identities/types refuse streamed comparison instead of silently casting values.

Source updates, incremental joins and summaries preserve stored origins on kept
rows through the shared replacement path, including receipt-free datasets.
Zero applied rows preserve the exact captured source and matching empty change
schemas. Related refresh now uses qualified applied rows to discover old/new keys,
with changed physical files as the conservative fallback. It can deliberately
recompute equal-valued groups when contributors change. Applied outputs receive
new birth identities, while rows outside the applied scope retain theirs.

The [package audit](dependency-efficiency-audit-2026-10-10.md) caught whole-partition
window buffering outside DataFusion's memory pool. The comparison now uses
maintained grouped signed `SUM` to cancel exact occurrences first, scanning each
endpoint once. Occurrence streams need no ranking, sort or window. Value streams
rank only the remaining members with sorted `ROW_NUMBER`, grouped signed `SUM`
and vectorized `MAX`. This preserves duplicate counts and selects actual endpoint
addresses even when signed changes include an intermediate occurrence.
A narrow input adapter checks actual sorted batch bytes and
rows before window execution and retains its buffer/bookkeeping allowance. It
preserves physical ordering and partitioning; it implements no sort, merge or
window logic. The metadata and window allowances are admission estimates, not a
whole-process memory guarantee. Native reader page bounds and population-scale
memory, spill and disk qualification remain open.

The [normalization checks](reviews/comparison-normalization-targeted-3-2026-10-10.log)
cover endpoint membership, composed signed relations, hot duplicate groups,
insufficient operator memory and oversized sorted batches. The earlier resource
failure exhausted the operator pool before reaching the byte guard; only that
fixture's pool was enlarged to isolate the intended check. Production limits are
unchanged. That earlier fixture demonstrates composition algebra; the forward-history
qualification below separately exercises trusted discovery and public acceleration.
Value mode adds an initial aggregate; its cost depends on how many occurrences
cancel before ranking. High-churn time, memory and spill remain to be measured.

The [independent normalization review](reviews/comparison-normalization-review-2026-10-10.md)
approves this checkpoint. The [repository gate](reviews/dependency-normalization-full-check-2-2026-10-10.log)
passes formatting, strict Clippy and every executable test suite. The first gate
exposed an existing SQL fixture that assumed row order without `ORDER BY`; the
corrected assertion compares paired rows, preserving nulls and column association.
The second gate reached documentation tests, where compiled Arrow, DataFusion and
other dependency files were missing from the build directory. The
[documentation-only continuation](reviews/dependency-normalization-doc-check-2026-10-10.log)
rebuilt those artifacts and passed without repeating the executable suites.
All gate components are covered across these runs. This is not an uninterrupted
gate pass or a benchmark.

The [focused checks](reviews/change-stream-targeted-6.log) pass independent Rust
value/address expectations, duplicates/nulls, forward/reverse comparison,
computed groups, default-only edits, failure propagation, unchanged payload
avoidance, source/related origin preservation, CLI/HTTP and reader lifetime.
The [resource checks](reviews/change-stream-window-plan-5.log),
[repository gate](reviews/change-stream-full-check-3.log),
[corrected defaults check](reviews/change-stream-defaults-check.log) and
[gate continuation](reviews/change-stream-gate-continuation.log) retain the
verification evidence. The gate exposed a stale defaults-fixture expectation;
the continuation exposed a real related-refresh no-op bug that reset evolved
native schema IDs in empty change tables. The correction reuses the existing
metadata-preserving constructor without changing validation or the related tests.
The existing [related-refresh suite](reviews/change-stream-gate-continuation-2.log)
passes after that correction; the same run records restore, retention and scalar
binding passes before the schema-fixture failure. Later continuations correct schema-fixture
expectations for added origin IDs and the earlier retained-file size refusal:
[schema and succession](reviews/change-stream-gate-continuation-3.log),
[updates, remaining tests, formatting and strict Clippy](reviews/change-stream-gate-continuation-4.log).
All gate components are covered across these runs; this is not a claim that one
uninterrupted gate passed. Unchanged passing suites were not repeated. Earlier
logs retain fixture/API setup failures, the corrected Clippy predicate, and an
interrupted build superseded by the final resource-admission correction. The
[independent review](reviews/change-stream-implementation-review.md) records
resolved findings and remaining qualification limits.

Local R4 forward composition now reuses the qualified certificates and the same
occurrence-first operators. Selection checks exact co-committed result identities,
decreasing native revisions, source continuity and delta schema rules from one
captured catalog view. Receipt-only transitions preserve logical source identity;
retired intermediate complete results do not invalidate retained certificates.

Planning is limited to 64 links and the configured cumulative metadata bound.
The link limit is a conservative safety bound, not a measured crossover. A finite
DataFusion `StreamingTable` and futures sequencing open one native delta reader
at a time. Shared memory admissions and maintenance custody remain with the
returned stream. This creates no additional durable delta copy. Cold catalog
resolution still reads lifecycle history; admission estimates do not prove a
whole-process memory ceiling or reduced peak disk use.

The [history checks](reviews/forward-history-tests-2026-10-10.log) compare exact
members and addresses with forced full comparison under both identities, covering
reversions, duplicates, nulls, compaction, intermediate retirement, receipt-only
hops and corrupt descriptors. They also prove that the accelerated path avoids an
endpoint payload required by the full path. The
[related-output check](reviews/forward-related-tests-2026-10-10.log) covers
one- and two-link join and grouped-summary histories with typed equality and
independent final-output expectations. The
[sequence checks](reviews/forward-sequence-tests-2026-10-10.log) cover lazy child
activation, errors, early drop and permit lifetime; the
[authority check](reviews/forward-authority-tests-2026-10-10.log) covers link-limit
fallback and a certificate rewritten at the wrong revision. The
[independent review](reviews/forward-changes-review-2026-10-10.md) approves this
local scope after resolving related-output coverage.

The [repository gate](reviews/forward-changes-full-check-2026-10-10.log) passes
formatting, strict Clippy and all-feature library, integration, restore,
worker-isolation and documentation checks in one run. The retained Comments
physical-plan probe remains explicitly ignored because it requires its external
run path; this gate does not rerun the full-data performance workload.

Shared local R5 discovery is implemented below. Schema-mapping comparisons,
portable trust and remaining R4/R7 scaling cases are unfinished. No full-data
performance rerun or speedup claim accompanies this increment.

## Shared history for dependent refresh

Incremental joins and summaries now use the same qualified local history resolver
as endpoint comparison. The resolver checks exact result/certificate authority,
continuity, native schemas and the existing link/metadata limits. Refresh reads
only key columns from the raw removed and added sides. It does not cancel equal
keys: a same-docket text edit, changed measure or new occurrence still affects that
group. Complete affected-group recomputation and contributor evidence remain.
Each delta inventory is captured once and reused by its selected-column reader;
readers open sequentially. Global summaries need only whether applied rows exist.

Missing or retired optional history and supported discovery fallbacks use the
existing changed-file path. Present corrupt history refuses without changing the
selected result. The complete local refresh already holds maintenance admission;
no new lock, persistent chain grant or discovery phase was added. Completed
processing retains its own outputs, base and exact input coverage through the
existing protections. A retry before processing can use fallback after history
retirement; a retry after processing resolves that completion before discovery.
The [independent design review](reviews/r5-change-discovery-design-2026-10-10.md)
traces these lifetimes and explains why retaining consumed history would add disk
without improving recovery.

The [focused checks](reviews/r5-history-targeted-2026-10-10.log) exercise multi-hop
join and summary updates, same-key edits, moved groups, new matches, duplicates
and nulls. Independent value/contributor oracles and fresh full outputs agree.
Unrelated output origins stay exact even when input keys shared a rewritten file.
Completed processing resumes after its optional input descriptor is retired and
damaged. The [negative/fallback check](reviews/r5-history-fallback-2026-10-10.log)
requires active corruption to refuse, then completes the same captured operation
through conservative discovery after explicit history retirement.

The [independent implementation review](reviews/r5-history-implementation-review-2026-10-10.md)
approves the local change. Its static lifetime trace and existing shared-guard
tests support transient consumption; a dedicated in-flight R5 retirement/crash
race remains part of broader failure qualification.

The [repository gate](reviews/r5-history-full-check-2026-10-10.log) passes
formatting, strict Clippy and all executable and documentation suites. The
retained Comments physical-plan probe remains explicitly ignored because it
requires an external run path. This gate includes the metadata/hash cleanup
below; it does not rerun the full-data performance workload.

This narrows discovery and unnecessary output replacement; it does not establish
complete-path speed or disk savings. Cold catalog lookup, later scoped joins,
contributor queries and required inventory checks still have population/history
costs. Raw key staging grows with the sum of retained delta rows, so high-churn
histories can stage more keys than endpoint-file discovery. The existing link
and metadata caps do not bound those key bytes. Writers retain their buffer and
free-space checks; counters include written key files but exclude several later
input scans. Qualify crossover, peak additional disk, retained bytes, spill,
old/new coexistence and failed attempts before claiming a complete resource gain.

## Optional applied-change history

Complete source and receipt states now have independent lifetimes from optional
applied-row history. Qualified local writes prepare an immutable change descriptor;
the guarded lifecycle commit selects its certificate with the exact result.
Production rules and the shared native commit revision establish local trust.
Markerless older processing remains reusable without gaining a certificate.
Inspection returns bounded metadata and creates no lasting consumer protection.
See [the lifecycle behavior and interfaces](optional-change-history.md).

CLI and HTTP expose inspection and exact planned retirement through the same
engine services. Retiring a certificate ends only its protection promise.
Recovery phases, operation reservations and consumer protections retain their
independent authority; physical removal still uses the existing guarded planner.
Complete-state verification no longer reads optional change files. Explicit deep
checks reconstruct source and receipt results from required originals and parents,
including schema continuity, duplicate/null semantics and unchanged source origins.
The separate applied-change audit resolves both immutable endpoint manifests.

The focused fixtures retire and physically remove delta files and their descriptor,
reopen the engine, and exercise reads, retries, deep verification, dependent-input
admission, full comparison and restore. Negative cases cover malformed or rebound
certificates, wrong values, schema coercion and rewritten surviving origins.
Supported older state fields are normalized only at exact typed retention paths;
unknown dependency claims still refuse. Required recovery changes remain roots.

The [independent review](reviews/optional-history-implementation-review-2026-10-10.md)
approves the inspected semantic scope after source verification, strict legacy
decoding, exact endpoint binding, descriptor ownership and receipt-schema fixes.
The [focused run](reviews/optional-history-targeted-2-2026-10-10.log) passed source,
receipt, related-refresh and HTTP retirement checks. All repository gate components
now have passing evidence: formatting and strict Clippy in the
[initial gate](reviews/optional-history-full-check-2026-10-10.log),
[library tests](reviews/optional-history-lib-continuation-2026-10-10.log),
[integration continuation](reviews/optional-history-gate-continuation-2026-10-10.log),
[remaining integration suites](reviews/optional-history-gate-continuation-2-2026-10-10.log),
[worker/documentation checks](reviews/optional-history-gate-continuation-3-2026-10-10.log),
[final fixture and lint checks](reviews/optional-history-final-fixture-check-2026-10-10.log)
and [example compilation](reviews/optional-history-examples-2026-10-10.log).

This was not one uninterrupted gate pass. The initial build exhausted disk while
linking test executables. Sequential continuation reclaimed only completed test
binaries; one unusable partial executable from that failed build was rebuilt.
The markerless-recovery fixture initially replaced a claim without its matching
reference binding and correctly hit the owner-protection guard. Its correction
commits the markerless claim and updated digest/revision together, preserving the
same protection references. That fixture then passed without production changes
or repeating unaffected suites. The other source-update tests passed in the
preceding run, including actual history removal, restore and semantic forgeries.
The [package follow-up](reviews/dependency-audit-followup-2026-10-10.md#build-storage-follow-up)
records native Cargo target grouping as a separate remedy for build amplification.

Local certificate selection, optional-history retirement and the local forward
comparison described above are implemented. Portable trust and population-scale
resource qualification remain open. No new throughput or disk-reduction
measurement is claimed.

The independent [admission review](reviews/chain-admission-architecture-2026-10-10.md)
and [resource review](reviews/chain-resource-architecture-2026-10-10.md) informed
the forward implementation: one captured certificate resolver, existing
maintenance custody, sequential native delta readers and shared occurrence-first
operators. R5 shares the qualified raw sides and derives old/new affected keys
without key-only value cancellation, which could hide a real same-key update.

## Native column selection

SQL column selection now reaches the maintained Iceberg reader before value
decoding. The adapter composes SQL indices through captured-file selections,
selects each required native field once, and returns the requested order and
repeated columns through shared Arrow arrays. Occurrence reads retain complete
file traversal and original row positions, include paired stored origins when
needed, and avoid constructing unrequested locator arrays.

The shared selection code preserves stable field IDs, defaults, the transient
native file-column workaround and stream-owned admission. Selection maps and
projected schemas share one allocation estimate. Independent review found the
initial query estimate omitted schema handles and copied metadata; the correction
admits those before allocation and retains the permit with the source.

The [focused checks](reviews/native-column-selection-targeted-2.log) pass direct
and composed selections, repeated and empty outputs, origin fallback/refusal,
capacity lifetime and SQL reads with a damaged unselected page. Selected reads
over evolved schemas and native defaults also pass in the library suite. The
[nested-root check](reviews/native-column-selection-nested-check-4.log) preserves
sparse parent/child IDs, nulls, metadata and occurrence rows for a Struct root.
Its earlier attempts retain fixture setup failures; production schema guards
remain unchanged. The
[implementation review](reviews/native-column-selection-implementation-review.md)
approves the semantic checkpoint and records its coverage limits.

The [second repository gate](reviews/native-column-selection-full-check-2.log)
exposed a normal-stack overflow during incremental join planning. The
[declared probe and debugger trace](reviews/native-column-selection-stack-probe.md)
led to boxing the maintained native planning future at one shared boundary. The
[unchanged failing case](reviews/native-column-selection-stack-boxed.log) now
passes. The [final repository gate](reviews/native-column-selection-full-check-3.log)
passes formatting, strict Clippy and all-feature tests with that correction;
no stack or resource limit was raised.

This establishes column skipping in the fixtures. Requested-scan-byte counters
and the bounded timing comparison remain pending; there is no throughput or
whole-process memory improvement claim. Empty or entirely absent physical-field
selections can still trigger the pinned reader's full-column fallback. Reader
concurrency, row-group layout and the known selected-page memory limit are unchanged.

## Dependency efficiency audit

The [package audit](dependency-efficiency-audit-2026-10-10.md) covers direct Rust
and Python dependencies, enabled Rust features and material transitive APIs.
The [utilization followthrough](reviews/dependency-utilization-followthrough-2026-10-10.md)
records the earlier direct-package coverage; the
[current delta](reviews/package-audit-current-delta-2026-10-10.md) adds the optional
REST/S3 stack and direct use of the already resolved gzip decoder. Scalar
dependency selection, duplicate-first cardinality proof and single-read metadata
opening are implemented above. Remaining priorities are actual scan/transfer
measurements and controlled native row-group/spill-compression experiments. Native Avro writer
codec configuration is an upstream opportunity only if metadata growth proves
material. No replacement dependency or measured speedup is established. The audit
covers material transitive integrations; it does not inspect every transitive
implementation or freeze the complete installed Python environment.

The audit supports keeping the current stack. The reader change above implements passing
requested columns into Iceberg before decoding; the
[reviewed design](reviews/native-column-selection-design-review.md) preserves
stable field IDs, defaults, output order and occurrence identities.

Captured inventories and pinned metadata now avoid the identified repeated work.
Native row-group layout needs separate reader-memory qualification. The remaining
experiments are researched opportunities, not
implemented changes or measured speedups. Each has a bounded verification step;
the audit does not justify additional concurrency, caches or blanket upgrades.
The [independent follow-up](reviews/dependency-audit-followup-2026-10-10.md)
confirmed coverage against the same manifest identities and found two remaining
hash-only JSON buffers that can use the existing streaming digest helper.

The [utilization audit](reviews/dependency-utilization-audit-2026-10-10.md)
rechecks every direct Rust and Python package and the material transitive APIs.
Its additional finding led join/summary changed-key discovery to use the existing
selected-column reader. Each captured schema resolves its own key indices, and
the returned Arrow arrays are shared directly in the requested key order.
Unchanged-file exclusion, empty-key discovery and sequential consumption remain.
The new fixture checks reversed, non-leading composite keys through full and
incremental joins and summaries, with independent values and contributor evidence.
The [independent static review](reviews/selected-key-read-review-2026-10-10.md)
approves the change. Formatting, [strict Clippy](reviews/selected-key-clippy-2026-10-10.log)
and [all-feature tests](reviews/selected-key-test-2026-10-10.log) pass, covering
every repository-gate component without repeating completed lint work.
Tests started after shared-volume capacity recovered; no test was skipped for
that temporary constraint. No throughput, whole-process memory or requested-byte
reduction has been measured for this call-site change.

The [independent coverage check](reviews/package-coverage-check-2026-10-10.md)
confirms the current direct Rust/Python inventory and finds no reason to expand
package features. It also confirms that DataFusion's generic streaming table
selects columns after opening its input; keep the native selected-column provider
underneath any suitable stream-composition wrapper. The next candidates remain
captured-metadata reuse, avoiding redundant join scans and native layout qualification.
Scalar preparation has a similar opportunity but also needs expression indices
rebound to the selected schema. Package features and versions remain unchanged;
these findings establish no measured speedup.

The [current package recheck](reviews/package-utilization-audit-2026-10-10.md)
confirms every direct package and selected material transitive APIs against the
unchanged manifests. It marks selected-key reading, native Cargo target grouping
and maintained sequential stream composition as adopted. The ranked metadata,
join-scan and native-layout opportunities remain; no additional package, optional
feature or infrastructure is justified by this source review.

Constrained full joins now capture each input's native file inventory once and
reuse the existing selected-column provider across cardinality probes and the
main join. Exact self-joins share that capture between aliases. Joins without
cardinality probes retain lazy inventory loading; ordinary readers and sequential
history providers are unchanged. This adds no cross-request cache or invalidation
mechanism. The [focused checks](reviews/join-inventory-targeted-2026-10-10.log)
replay the probes and join after removing a fixture manifest list, verify exact
values including null keys, and check sharing and final-owner admission release.
The [independent implementation review](reviews/join-inventory-reuse-review-2026-10-10.md)
approves preserved interpretation and ownership, with the capacity tradeoff below.
The [repository gate](reviews/join-inventory-full-check-2026-10-10.log) passes
formatting, strict Clippy and all registered executable and documentation suites.
The retained Comments physical-plan probe remains explicitly ignored; no full-data
performance run accompanies this change.

Captured metadata stays admitted through its last provider or execution owner.
Full-schema file tasks are retained before selected payload reads, so very wide,
many-file inputs can reach the capture limit earlier than a projected lazy scan.
The change removes repeated inventory discovery; it does not eliminate repeated
payload scans or establish elapsed-time, process-memory or disk savings. Native
row statistics and early field selection still use the existing provider.

The remaining pure hash-only request fingerprint and physical-schema identity
sites now use the same streamed JSON digest helper, preserving their normalized
values and exact compact bytes. Original-table construction shares the admitted
Iceberg metadata `Arc` instead of cloning its object graph; the existing reuse
fixture now asserts shared pointer identity. The
[independent review](reviews/metadata-hash-reuse-review-2026-10-10.md) approves
serialization, error behavior and ownership. These changes remove temporary byte
vectors and a metadata copy. The shared
[repository gate](reviews/r5-history-full-check-2026-10-10.log) passes;
process-memory and throughput savings are unmeasured.

The hash-only file reader now uses BLAKE3's `update_reader` and `count`, removing
the custom read/count loop and its one-MiB heap buffer. The pinned reader uses a
64-KiB stack buffer and retries interrupted reads; other failures still return
errors without a partial identity. Admission copy/hash remains a single pass.
The [independent review](reviews/hash-reader-review-2026-10-10.md) approves the
change, and the [repository gate](reviews/hash-reader-check-2026-10-10.log) passes
formatting, strict Clippy and all-feature tests, including digest/count and I/O
failure fixtures. No throughput or process-memory improvement is claimed.

Hash-only JSON now streams through Serde directly into BLAKE3's maintained writer.
The shared helper removes temporary serialized byte vectors from request,
dependency, phase and owner-protection identities. It preserves exact compact
bytes, error propagation and existing admission; serialization buffers needed for
persistence or size checks remain. The [focused checks](reviews/hash-json-targeted-lib-2026-10-10.log)
compare the previous digest path, frozen typed requests, nested/Unicode inputs
and partial serialization failures. The [independent review](reviews/hash-json-implementation-review-2026-10-10.md)
approves the substitution. No throughput or whole-process memory gain is claimed.
The repository gate and documentation continuation linked above also cover the
existing lifecycle identity and recovery consumers.

## Cargo integration-test build storage

Ordinary integration suites now share one Cargo test executable and common
fixture modules. Restore's self-spawned test and the worker-initialization
quarantine fixture retain separate processes. CLI recovery tests still launch
the real executable. New suites register in `tests/integration.rs`; the
repository instructions record the new targeted-test command. No assertions,
feature gates, production dependencies or build profiles changed.

The [independent review](reviews/cargo-test-grouping-review-2026-10-10.md)
approves coverage, fixture isolation and subprocess behavior. The first
[gate](reviews/cargo-grouping-check-2026-10-10.log) caught duplicate helper
modules; centralizing those helpers resolved it. The
[next gate](reviews/cargo-grouping-check-2-2026-10-10.log) passed formatting,
strict all-target/all-feature Clippy, library tests and all but one integration
case before the shared volume reached the configured free-space floor.
The [targeted continuation](reviews/cargo-grouping-test-continuation-2026-10-10.log)
passed that remaining case and both isolated targets.
[Documentation checks and default-feature compilation](reviews/cargo-grouping-default-compile-2026-10-10.log)
pass. An extra [strict default-feature lint check](reviews/cargo-grouping-default-check-2026-10-10.log)
exposed existing feature-only fixture imports/helpers; ordinary default
compilation retains those warnings. All required gate components are covered
across these runs, not by one uninterrupted invocation.

The ordinary integration executable measured **271,107,696 logical bytes**.
The library and integration-test executables together measured **803,545,248
logical bytes**, excluding the CLI and common dependency artifacts. These are
linked-output observations, not a clean-build benchmark or dataset storage result.
The earlier partial executable inventory used a different scope, so it does not
establish a reduction ratio. Shared-volume observations include unrelated builds.
Under continued disk pressure, the root reclaimed only completed executables
after exact no-reader checks; [library cleanup](reviews/cargo-grouping-completed-binary-cleanup-2026-10-10.json)
and [continuation receipts](reviews/cargo-grouping-test-continuation-resources-2026-10-10.json)
record logical/allocated bytes separately from volume free-space changes.
Common dependencies, retained data and evidence remain intact.

After the shared-candidate gate passed, user-requested cleanup removed inactive
DocSpec package artifacts through maintained Cargo commands. Cargo reported
**9.1 GiB** of dev artifacts and **173.5 MiB** of release artifacts; measured
whole-volume free space increased by **9,206,673,408 bytes** during that cleanup.
The [receipt](reviews/inactive-package-cleanup-2026-10-10.json) records exact
profile scopes, empty open-handle checks, previews and unchanged source/lockfile
and worker-ownership hashes. Dependency builds, retained workspaces and experiment
evidence stayed intact. The provider example was subsequently rebuilt as needed.
A separate [generated-cache cleanup](reviews/generated-cache-cleanup-2026-10-10.json)
removed **121,307,136 allocated bytes** of inactive Python, pytest and Vite caches
after an independent content/path review and fresh open-handle checks. Each
receipt distinguishes removed-file accounting from shared-volume observations.

## Scoped scalar dependency correction

The local engine now records omitted source-field requirements for one exact
scalar group definition. Corrections preserve original execution records,
selected output and unrelated reuse eligibility. CLI and HTTP use the same
service; identical retries reconcile, including a lost native commit response.

Eligible retained outputs can acquire a small inline qualification without
rewriting values. Qualification compares the same immutable source files and
stable primitive field interpretations with the original executions. Missing
history and changed context refuse distinctly. New executions of a known
deficient definition cannot manufacture a qualifying baseline. Final dataset
selection checks all included computed groups in its guarded lifecycle view;
new exports check only the group they consume. Completed replay and ordinary
historical reads preserve their original meaning.

A retained readback keeps its target binding. If a correction requires new
qualification, the caller uses a new operation ID and reuses eligible outputs.
Independent review found and resolved a race between the initial reuse check
and readback acknowledgment: the commit now compares the target with existing
readbacks in that same locked view. Qualification also reuses compact captured
source-file facts, avoiding a repeated native inventory read for the same
metadata. Both caches preserve caller-specific object checks. No throughput or
memory improvement is claimed without a controlled measurement.

The shared protection inventory follows inline and recovery qualifications to
original execution evidence and exact source snapshots. Qualification recovery
can retire without retiring correction authority or weakening selected results.
The [design and limits](dependency-corrections.md),
[record review](reviews/dependency-correction-records-review.md),
[proof design review](reviews/dependency-correction-proof-design.md) and
[adoption review](reviews/dependency-correction-adoption-review.md) retain the
reasoning. The [complete repository gate](reviews/dependency-correction-full-check-2.log)
passes formatting, strict Clippy and all-feature tests with normal stack limits.
The fixtures cover actual file-cache reuse during a correction, CLI/HTTP retries,
export interruption, and selected qualification through retirement and restore.

The [first gate](reviews/dependency-correction-full-check-1.log) caught an incorrect
test-array downcast, corrected without changing production behavior. The
[continuation](reviews/dependency-correction-check-continuation.log) then exposed
stack pressure while planning an incremental join. The
[retained trace](reviews/dependency-correction-stack-backtrace-full.log) and
[focused passing check](reviews/dependency-correction-stack-boxed.log) support
boxing the new qualification futures, following existing preparation calls.
The adoption review covers that fix and the empty-group return, which avoids a
correction lookup when the dataset has no computed groups. No stack or resource
limit was raised.

The independent [retention review](reviews/dependency-correction-retention-review.md)
retains a coverage warning. New [isolated qualification fixtures](../tests/qualification_roots.rs)
pass in the [complete reader-change gate](reviews/native-column-selection-full-check-3.log).
They test inventory expansion and original-owner
lookup with qualification as the only completion root, including target-only
native dependencies and mismatched-identity refusal. The
[coverage note](reviews/qualification-roots-review.md) and
[independent review](reviews/qualification-roots-independent-review.md)
distinguish synthetic catalog isolation from supported retirement transitions.
Retirement/replacement sequences, standalone restore and inherited foreign-owner
witness lifetimes still need qualification; the selected-result restore fixture
does not establish them.

This first case does not qualify correspondence across rewritten source files,
nested omitted fields, arbitrary classifier correctness or remote execution.
It uses original acknowledgment revisions as a conservative pre-correction
cutoff, rather than inferring when computation began. Broader Q1–Q8 and performance
qualification remain open; the full-data acceptance benchmark was not repeated.

## Original scalar execution metadata

Scalar groups now retain the actual file-completion generations, original
operations, declarations and source-schema references in immutable metadata.
Prepared work, validation and selected results keep the same descriptor through
reuse and recovery. Older records remain explicitly unknown; a later adopting
operation does not become their original execution.

Assembly and qualification share bounded metadata checks within the operation.
Avro descriptors are read and hashed from the same buffer, and unchanged facts
are reused through direct recovery and composition. Caller-specific associations
still check material dependencies. Ordinary data reads do not traverse these
original executions. Related dependency traversal retains its existing separate
bounded check context; no complete-path speedup is claimed.

The shared retention inventory and restore points follow the descriptor's exact
references. Owner lookup can recover original creation evidence from retained
prepared, validation and result records after same-key file completions have
been retired and replaced. Source-schema references for individual original
files remain metadata leaves, avoiding unrelated historical payload retention.

Formatting, Clippy and all repository test targets pass across the
[full-gate run](reviews/scalar-origins-full-check-3.log) and
[focused continuation](reviews/scalar-origins-check-continuation.log). The full
run stopped at an older deep-value fixture now rejected earlier by the origins
check. After correcting that test-only setup, the continuation reran its target,
the remaining integration targets and doc tests, plus formatting and Clippy.
Earlier attempts retain compilation/lint failures and a two-row export fixture
that requested the production scratch allowance; that fixture now uses 16 MiB.
Production limits and the performance acceptance protocol are unchanged.

Independent [capture and retention](reviews/scalar-origins-capture-retention-review.md)
and [verification](reviews/scalar-origins-verification-review.md) reviews approve
after corrections. Tests cover mixed original/adopted file generations, reuse
and recovery, legacy unknowns, metadata association refusals, historical owner
grants after phase replacement, validation-only retention and restore without
old file/prepared/validation roots. No full-data performance run was repeated.

This completes the retained-originals prerequisite for
[scoped dependency correction](dependency-corrections.md). The subsequent
[correction checkpoint](#scoped-scalar-dependency-correction) records the service,
supplemental evaluator, adoption guards and local qualification.

## Canonical scalar file completions

Scalar preparation now assembles the file completion that actually won its
guarded acknowledgment, together with that record's native revision and retained
protection. Concurrent workers therefore consume the same retained files and
scope. Cached completions keep their original generation; retirement followed by
recomputation creates a new generation. Bundled acknowledgment and metadata
bounds remain, and assembly shares protection allocations and moves output
references without adding a payload scan.

The [focused checks](reviews/canonical-completion-focused-check.log) cover
concurrent winners and retirement/reopen/retry. The
[complete repository gate](reviews/canonical-completion-full-check.log) passes
with two compiler jobs and two test threads. Independent
[consistency](reviews/canonical-completion-consistency-review.md) and
[efficiency](reviews/canonical-completion-efficiency-review.md) reviews approve
this increment. They record nonblocking gaps for a mixed existing/new bundle and
distinct nonempty protection scopes; no performance improvement was measured.

This is a prerequisite for [scoped dependency correction](dependency-corrections.md).
Original execution descriptors and their retention integration are now covered
by the checkpoint above; the [correction checkpoint](#scoped-scalar-dependency-correction)
records later service and Q4 work. The
[retention seam review](reviews/scalar-origins-retention-seams.md) maps the next
changes onto the existing protection inventory.

## Native query planning

Native scans now expose the selected pin's row count through maintained
`DataSourceExec` planning. Captured-file queries use their existing file index;
no payload scan is added to obtain statistics. Decoded byte sizes remain unknown,
and the existing native reader retains schema, occurrence and admission rules.
Column pushdown and cardinality-query changes remain separate work.

The [updated official-source research](datafusion-performance-research-2026-10-10.md#current-decisions-and-next-work)
prioritizes reader column selection, reuse of captured file-task metadata,
cardinality scan reduction and native writer layout. It also identifies selected
Parquet row-group buffers missing from batch-based admission, serial native file
reads, and existing Iceberg scan metrics that can measure requested bytes without
another read. It records the pinned reader's defaults/pruning limits and
whole-process resource caveats. These remain
research-backed candidates; no new speedup or storage reduction is claimed.

The [baseline plan](reviews/native-join-plan-baseline.log) builds the main join
from Comments; the [corrected plan](reviews/native-join-plan-corrected.log)
builds it from Dockets. The cardinality probe builds Dockets in both. These early
captures did not verify the enclosing manifest identity. The [final capture](reviews/native-join-plan-verified.log)
reuses production manifest admission and confirms Dockets as the build side with
279,719 retained rows, probing 10 million Comments. Physical plans establish
optimizer choice, not successful execution or lower memory use.

The [design review](reviews/native-statistics-design-review.md) identified an
upstream filter/offset/count defect. The [initial runtime check](reviews/native-statistics-initial-check.log)
reproduced zero where four rows should remain. The shared session now omits only
`aggregate_statistics`, preserving maintained join selection. This sacrifices
metadata-only aggregate shortcuts in affected sessions to preserve results.
There is no compatible published 53.x fix or narrower general-purpose setting
identified by the official-source follow-up. The native and flat-Parquet
regressions cover this path.

The [repository gate](reviews/native-statistics-full-check.log) passed before the
final review corrections. Those corrections replace a repeated file-inventory
walk with a map lookup and bind diagnostic manifests through the production
reader. Post-correction [strict lint](reviews/native-statistics-review-fixes-check.log),
[library checks](reviews/native-statistics-review-fixes-tests.log), and verified
plan capture pass. The [implementation review](reviews/native-scan-implementation-review.md)
approves the final static change.

The [new acceptance attempt](../experiments/comments-e2e/acceptance-native-statistics-20261010.json)
uses the [captured `881eb8c` release](../experiments/comments-e2e/release-build-native-statistics-20261010.json).
Its complete join/evidence/validation stage finished in 47.58 seconds, followed by
the docket summary in 18.94 seconds. Run 1 stopped after 116.53 seconds when flat
export's conservative accumulated-footer accounting exceeded the 32 MiB metadata
allowance. This is an admission estimate, not a measured serialized footer size.
The independent oracle and remaining repetitions did not run.

Sampled aggregate memory peaked at 5.06 GB, sampled scratch remained zero, and
retained logical storage reached 9.62 GB (3.50× the 2.74 GB input). This includes
partial export and completed native results; it is not final-output amplification.
The original hash-build failure is cleared for these inputs, while complete-path
acceptance remains unqualified. The next investigation targets output row-group
layout under the unchanged memory and metadata allowances.

## Flat-export row-group layout

The export writer now separates reader batches from Parquet row groups. It keeps
ArrowWriter's maintained row cap and flushes when estimated writer memory reaches
the existing batch allowance. The writer reservation, conservative accumulated
footer check and independent serialized-footer check remain unchanged. The final
pending group is charged before `finish`, which consumes the writer's completed
group metadata. No new tuning option or writer implementation is added.

The [design review](reviews/export-layout-design-review.md) ties the earlier
refusal to a deterministic group-count estimate. The small-batch fixture now
exports exact values in one group. The first [focused run](reviews/export-layout-focused-check.log)
also found an input-buffer allowance problem in the new refusal fixture; its
corrected [refusal/retry check](reviews/export-layout-refusal-check.log) reaches
the intended export guard, preserves the selected release and resumes exactly.
The [complete repository gate](reviews/export-layout-full-check.log) passes.
The [implementation review](reviews/export-layout-implementation-review.md) approves
the change, noting that final-pending-group-only refusal lacks an isolated fixture.
The [frozen comparison](../experiments/comments-e2e/export-layout-plan.md) retains
the failed baseline and resource limits. A writer memory estimate checked between
batches is not a whole-process memory bound.

The [captured `e40be01` attempt](../experiments/comments-e2e/acceptance-export-layout-20261010.json)
completed engine processing, evidence, summaries, exports and selection lookups in
about 135 seconds. The 10-million-row flat export completed in 32.67 seconds, with
sampled process-tree memory peaking at 2.00 GB. Its [retained layout](../experiments/comments-e2e/export-layout-observation-20261010.json)
is 10 row groups, a 30,192-byte serialized footer and a 2.47 GB file. Summary export
also completed. The earlier obsolete-source build was canceled before measurement
and retained separately; this attempt's captured executable matches the successful
[corrected build receipt](../experiments/comments-e2e/release-build-export-layout-corrected-20261010.json).

The full attempt failed after 239.29 seconds in DuckDB's independent exact native
join comparison. DuckDB refused another temporary block at its 32 GiB scratch
limit. Before that failure, full shaped Comments and nested Dockets/receipt values
passed; the native join comparison and later checks remain incomplete. Subsequent
fresh runs did not start. Sampled aggregate memory peaked at 23.38 GB and scratch
at 32.27 GB (30.05 GiB); sampling missed the higher instantaneous spill usage
reported by DuckDB. Retained run data is 10.59 GB (3.86× input), with peak additional
logical disk about 42.86 GB including temporary work. This clears the export
blocker, not the complete acceptance gate. The next investigation targets a more
efficient exact oracle over retained completed outputs, preserving all checks and
resource limits.

That [retained-output diagnostic](../experiments/comments-e2e/oracle-threads4-20261010.json)
passed every exact check in 164.19 seconds with only DuckDB threads reduced from
12 to 4. Sampled aggregate RSS was 21.74 GiB and scratch 30.44 GiB, within unchanged
limits. It verified all joined values, contributor relations, summaries and both
flat outputs, including 9,988,138 matched and 11,862 unmatched Comments. Adopt the
smaller active oracle count; retain 12 engine threads. The [independent review](reviews/oracle-efficiency-design-review.md)
finds no correctness blocker. No new comparison algorithm is needed. This is a
complete oracle result over retained pins; catalog selection remains historical
evidence, and renewed fresh-run acceptance is pending. The [synthetic harness](reviews/oracle-threads4-check-20261010.log)
and [complete repository gate](reviews/oracle-threads4-full-check-20261010.log) pass.

## Full local performance acceptance

The [fresh-run receipt](../experiments/comments-e2e/acceptance-oracle-threads4-20261010.json)
records all required repetitions passing. Each workspace independently admitted
the frozen 10-million-Comments inputs, shaped values, joined Dockets, produced
summaries and evidence, wrote native and flat outputs, checked catalog selections,
and completed exact readback. No hash or sample replaced full qualification.

| Fresh run | Complete path | Exact oracle | Sampled tree RSS | Sampled scratch | Retained logical data | Peak additional logical disk |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 311.61 s | 180.92 s | 21.47 GiB | 30.12 GiB | 10.591 GB | 42.934 GB |
| 2 | 346.31 s | 216.00 s | 21.53 GiB | 29.00 GiB | 10.596 GB | 41.730 GB |
| 3 | 392.03 s | 261.26 s | 20.58 GiB | 26.55 GiB | 10.597 GB | 39.104 GB |

The captured harness is `582ea80`; the unchanged Rust executable matches the
successful `e40be01` build receipt. The engine used 12 threads and the oracle four,
with unchanged 24 GiB aggregate RSS, 32 GiB combined scratch and 1,800-second
limits. OS caches were not cleared. Normal desktop load remained; these timings
establish acceptance on this workstation, not an isolated speedup. RSS and disk
peaks are sampled lower bounds. The additional child maximum-RSS observation
peaked at 21.85 GiB; no recorded bound or stop condition fired.

Each run retained about **3.86×** the 2.745 GB frozen inputs. Peak additional disk
includes scratch and new retained files, excludes earlier completed runs, and
differs from allocated blocks and whole-volume free-space change. All repetitions
together retained 31.97 GB; raw evidence reports allocated storage separately.
This remains a resource optimization opportunity. The exact oracle accounts for
most elapsed time and scratch; ordinary reads do not perform this reconstruction.

Prior failed attempts remain failures in their original receipts. The complete
repository gate passed before collection, and the [independent evidence review](reviews/comments-full-acceptance-evidence-review.md)
is retained alongside the [raw run log](reviews/oracle-threads4-acceptance-20261010.log). Unchanged, small-update, backfill and
interrupted/resumed scale tests, remaining Q1–Q8 cases and R2/Basin qualification
remain open.

## Receipt changes without value recomputation

The [receipt interface](evidence-updates.md) replaces complete receipt groups for
stable source occurrences. It retains original input bytes, nested values,
duplicates and nulls, records actual removed/added rows, and adopts existing
source, computed and contributor tables. Source corrections preserve surviving
occurrences and prune replaced/deleted associations in a durable phase. Scalar
backfills incorporate intervening receipt selections without repeating completed
computation. Value-only dependent refresh retains its tables while advancing exact
input coverage. Opaque receipt URIs do not promise custody of external bodies.

The [focused checks](reviews/evidence-updates-focused-final.log) pass for these
behaviors, invalid keys/conflicting retries, exact receipt-phase retirement,
restore-point capture, and actual process loss after receipt processing, pruning
and validation. The many-file fixture uses managed compaction, then holds one
receipt correction and the memory allowance fixed. Projected origin reads use one
sequential reader, avoiding buffer admission proportional to the file count.
This establishes bounded reader admission in the fixture, not measured peak memory
or a complete update-cost result. Writer metrics omit source-association reads.

The [consistency](reviews/evidence-consistency-review.md) and
[efficiency](reviews/evidence-efficiency-review.md) reviews led to the sequential
reader, accurate no-work planning and pruning recovery tests. Runtime checks then
found native string-view compatibility and missing receipt-phase recognition;
both are corrected. Default-stack failures also exposed large embedded async state
and inline receipt metadata. Shared boxed futures and boxing receipt metadata like
related results reduce that state without changing serialized data or resource
limits. The measured `DatasetPin` size fell from 2,432 to 1,328 bytes; failed runs
and [type measurements](reviews/evidence-type-sizes-boxed.log) remain retained.
The subsequent full gate exposed the same stack pressure in an existing
incremental join. Isolating the new validation futures fixes the
[original regression](reviews/evidence-related-stack-verified.log) under the
default stack. The disk-refusal fixture now exercises a real input change;
unchanged values correctly reuse their tables without reserving payload scratch.
The [final repository gate](reviews/evidence-updates-final-check.log) passes
formatting, strict linting, and every library, integration and documentation test.
It includes the receipt suite after the final future correction and the existing
incremental oracle. The separate [related-refresh suite](reviews/evidence-related-final.log)
also passes. Independent reviews approve the static implementation; the primary
agent executed these runtime checks without increasing stack or resource limits.
These fixture checks do not establish throughput, remote support, the Q4 discovered
dependency-omission case, or the complete Comments acceptance target.

## Complete Comments qualification harness

The [frozen full-path protocol](../experiments/comments-e2e/protocol.md) and runner
now cover full-width Comments shaping, real docket joins, summaries, nested docket
receipts, contributor relations, native/flat selection and independent exact
readback. They share one deadline and account for aggregate memory, combined
scratch, retained output and peak additional disk. Each series captures its
executable and oracle sources before timing. Pilot results cannot pass acceptance.

The [synthetic complete-path and adversarial checks](reviews/comments-e2e-harness-check.log)
pass against a real Rust executable. They include duplicates, nulls, Unicode,
nested receipt order, unmatched rows, missing/corrupt retained input and incorrect
exported field IDs. The [independent review](reviews/comments-e2e-review.md) approves
controlled collection. A DuckDB initialization error found during qualification
was corrected before this pass.

The [input preparation](../experiments/comments-e2e/preparation-20261009.json) reuses
the frozen Comments identity and verifies the smaller Dockets/receipt members in
one digest pass each. The [first acceptance attempt](../experiments/comments-e2e/acceptance-20261010.json)
used the separately [built and captured `ce3ad6b` executable](../experiments/comments-e2e/release-build-20261010.json).
Run 1 failed after 48.76 seconds: Comments admission/shaping completed in
30.50 seconds, while the Comments-to-Dockets join exhausted DataFusion's hash-build
memory pool. The protocol retained that failure and did not start the remaining
runs. The log does not distinguish the cardinality probe from the result join;
physical-plan inspection is required before assigning the exact cause.

Sampled aggregate resident memory peaked at 9.54 GB, sampled scratch was zero,
and retained logical bytes were 5.48 GB against 2.74 GB of input (2.00×). Original
admitted files and native data account for almost all that retained size. This is
storage at failure, not final-output amplification: joins, summaries, exports and
independent reconstruction did not complete. Raw logs and workspaces remain
retained; the resource limits and acceptance criteria are unchanged.

The [documentation research](datafusion-performance-research-2026-10-10.md)
prioritizes physical-plan statistics, native column projection, avoidable
cardinality scans and output row-group layout. Statistics are now integrated as
described above; the remaining opportunities and full-path benefit are unqualified.

## Local Dagster scheduling

The [thin adapter](../adapters/dagster/README.md) submits an unchanged native JSON
request to a loopback Rust HTTP host. Stable IDs, explicit native refusals and
bounded uncertain-outcome retries preserve Rust's recovery decisions. Python
keeps no lifecycle database and returns bounded identity/status metadata.

The [recovery suite](reviews/dagster-recovery-check.log) passes with Python 3.13,
Dagster 1.13.16 and the `ce3ad6b` Rust executable. A relay drops a real native
completion response; native Dagster retry and a separate replacement Python
process both reconcile the unchanged request. Exact native pins, lifecycle rows,
retained file hashes, sizes and modification times remain unchanged. The
[independent review](reviews/dagster-recovery-review.md) approves this local scope.
The receipt route also forwards a structured native refusal. Successful receipt
materialization through Dagster, worker loss during processing, Rust host crashes
and hosted credentials/provider behavior remain separate qualification work.

## Local exports, compaction and restore points

Local exports now produce independently readable Parquet using an explicit
all-active-rows policy and an ordered list of authorized primitive columns.
The writer projects those columns, removes source metadata, hashes as it writes,
and retains materialization and bounded validation separately. A guarded catalog
commit selects the channel; completed retries return the original immutable file
without moving an advanced channel backward. Library, CLI and HTTP share these
services. Nested/combined-group disclosure, row filtering, remote upload and public
hosting remain outside this implemented slice.

Compaction rewrites selected native files and verifies exact typed values,
occurrence identities, multiplicity and order before selecting a physical
representation. Selection uses the logical source identity, so an independent
backfill can advance the dataset version without losing the shared representation.
Existing exact pins stay unchanged. Managed group/combined readers resolve the
representation through the same host admission as other reads. Source updates
and incremental joins/summaries capture and protect an eligible physical output
representation at admission, share its unaffected files, and retain that capture
across retries. Their change endpoints still identify the canonical logical base.
Compaction does not reclaim old storage or retire obsolete representation recovery
records.

The maintained native writer now bounds footer accumulation through periodic
writer closure and separately charges retained file descriptors. A very large
requested target can close earlier at the metadata bound; a target creating too
many files refuses before exhausting the declared allowance. Compaction checks
free space during streaming, including declared scratch and writer headroom.
These are conservative admission checks, not measured peak memory or storage
bounds. Exact equivalence requires a source/output comparison at this physical
replacement boundary; ordinary reads do not repeat it. The fixture assertions
establish file sharing, preservation and bounded refusal, not throughput gains.

Restore points capture the native catalog and every registered native table's
required files, including unpromised registrations that a later cleanup could
remove. Backup paths reuse existing immutable objects across checkpoints and
owners; temporary reuse dependencies remain protected until the completed point
takes over. Hard links avoid payload copies on the same filesystem. Recovery
checks each physical inode once, restores missing original names, fences old
local actors and selects a fresh catalog file. This is same-workspace Unix
recovery, not portable or off-device disaster recovery.

Capture retries use one stable reserved attempt. An incomplete attempt can
rebuild only its validated, unpublished flat files; a completed descriptor
reconciles without copying again. Explicit point retirement ends its recovery
promise. Failed shared preparation can be retired through the existing phase
API, after which the same point ID refuses further capture. Its own attempt
prefix remains conservatively protected; dedicated abandoned-prefix disposal is
still unfinished. Restore execution interruption and reuse of fresh candidate
catalog generations need further qualification.

Independent semi-formal reviews of [compaction](reviews/compaction-review.md),
[exports](reviews/local-export-review.md) and [restore](reviews/local-restore-review.md)
record the initial findings and subsequent static corrections. Review findings
led to bounded writer metadata, nonquadratic file lookup, recovery independent
of retired historical availability, complete native backup closure, stable failed
attempts and shared backup references. The expanded primitive fixture also found
UTC-label incompatibility in native writes and the missing `LargeBinary` export
case; both now preserve native types, epoch values, bytes and nulls.

The focused receipts cover typed and nested compaction, backfill races, phase recovery, primitive
export disclosure, footer refusal/retry, process-killed export handoffs, native
registration recovery, repeated/shared checkpoints, interrupted capture and
explicit retirement. These use temporary fixtures. No corpus was deleted and no
10-million-row or remote performance acceptance run occurred.

A further [independent review](reviews/compacted-updates-review.md) covers source
updates that consume compaction. It found a reuse mismatch when repeated
compactions changed physical layout after a scalar group was first computed.
Group completions now retain their logical source identity alongside the exact
physical snapshot; justified reuse survives an equivalent layout change. Missing
old correspondence proof refuses cross-layout reuse. The [focused tests](reviews/compacted-updates-focused.log)
cover the original counterexample, partial-file sharing, stable surviving
occurrences, native defaults and captured-update recovery after later compaction.
The first real post-compaction update can still recompute scalar groups across
the population because per-file progress is tied to physical input names; this
change does not establish a measured speedup.
The [complete repository gate](reviews/compacted-updates-check.log) passes for
this isolated increment, including existing schema, backfill, refresh, retention
and restore behavior.

Incremental join and summary outputs now use the same admitted physical-source
capture and protection as source updates. No-op refreshes advance input coverage
while adopting that exact output layout. A new operation can reuse previously
completed processing even after capturing a newer equivalent layout; the reused
phase retains its original physical dependencies. Older admissions without a
capture use their canonical source instead of selecting a newer layout on retry.
One shared helper checks logical identity, row count and public schema and returns
the opened table for reuse by source updates, joins and summaries.

The [independent review](reviews/compacted-related-review-2026-10-10.md) approves
this scope. The [source checks](reviews/compacted-related-source-check-2026-10-10.log)
pass valid optional-origin metadata and invalid logical/count/schema captures.
The [expanded fixture suite](reviews/compacted-related-targeted-2-2026-10-10.log)
passes, covering edits inside and outside compacted files,
stable surviving occurrences, independent values/contributors, explicit deep
verification and public accelerated/full change streams. It also covers global
empty/nonempty transitions, no-op coverage, admission-only protection, restart
after later compaction and reuse of prior processing by a new operation.
The [repository gate](reviews/compacted-related-full-check-2026-10-10.log) passes
formatting, strict Clippy and all executable suites, including restore and worker
isolation, plus documentation checks. The retained Comments physical-plan probe
remains explicitly ignored because it needs its external run path; this gate does
not repeat the full-data performance workload.

These changes preserve compacted output layouts; they do not establish a measured
speedup, reduced peak disk use, compacted related-input selection or contributor
table compaction. The compaction-recovery slice below addresses obsolete
intermediate layouts. Continuous-ingestion backfill and bounded cutover remain
required R3 work.

### Explicit compaction recovery retirement

The engine, CLI and HTTP can end one compaction's retry/recovery promise using
the existing exact-generation retirement service. The plan captures its request,
completed rewrite/verification/result records and owned attempt reservations.
Execution drains admitted work, rechecks the captured set and retains the durable
decision. It can end interrupted work; later reuse of that compaction ID refuses
with `compaction_retired` before the saved-result path. Ordinary operation
retirement keeps separate attempts even when the operation strings match.

Selected representation records now protect their replacement and logical
metadata without rooting predecessor payload. Exact selection grants use those
same references; broader source grants remain on recovery records. The shared
protection helper includes logical metadata even when it is absent from the
replacement's physical object list, and admits the temporary inventory clone.
This changes protection lifetimes, not file format, logical result or reader
verification.

The [focused integration checks](reviews/compaction-retirement-targeted-2026-10-10.log)
pass actual removal of intermediate Parquet and native metadata after successive
compactions and recovery retirement, including native registration detachment.
Cold reopen preserves selected values/schema, original occurrence identities and
the independently retained canonical pin. Other cases cover completed processing
that still needs the intermediate layout, interrupted recovery, stale plans,
concurrent identical compactions, shared operation IDs and CLI/HTTP agreement.
The [unit checks](reviews/compaction-retirement-unit-2026-10-10.log) pass lost-response
reconciliation and malformed receipt refusal.

The [consistency design review](reviews/compaction-retirement-design-consistency-2026-10-10.md)
and [resource design review](reviews/compaction-retirement-design-resources-2026-10-10.md)
explain why both recovery and selection roots must change while preserving the
existing removal service. The
[independent implementation review](reviews/compaction-retirement-implementation-review-2026-10-10.md)
approves the local change. The direct grant fixture uses genuine native pins and
checks exact foreign-consumer grants: selected replacement objects and logical
metadata are retained, while obsolete predecessor payload and its release
manifest are excluded. It does not qualify a complete workflow with different
physical and logical owners.

The [repository gate](reviews/compaction-retirement-full-check-2026-10-10.log)
passes formatting, strict Clippy and all executable suites, including the direct
grant fixture, restore and isolated worker checks, plus documentation checks.
The retained Comments physical-plan probe remains explicitly ignored because it
requires its external run path. This gate does not rerun the full-data workload.

This is fixture-level physical reclamation evidence, not measured peak-disk or
throughput improvement. Selected `representation/` authorities, including
historical logical versions, remain live; this does not
retire them. Existing broad foreign-grant bindings remain conservative until a
new selection replaces them. Broader mixed-owner/process failure qualification,
remaining protection lifetimes and remote-provider maintenance remain unfinished.

The expanded writer exposed a default-stack regression in incremental summaries.
The [backtrace](reviews/native-writer-stack-backtrace.log) and
[disassembly](reviews/native-writer-stack-disassembly.log) identified large nested
application future frames. A shared boxed writer boundary preserves writer and
budget behavior while moving its state off callers' stacks. The original
[regression now passes](reviews/native-writer-stack-corrected.log) without changing
thread limits; an [independent review](reviews/native-writer-stack-review.md)
checks the focused change. The complete gate also exposed a duplicated inventory
and encoding reservation in physical removal; the corrected handoff keeps the
intent covered without charging moved inventory twice. No resource limit was
raised. The [complete repository gate](reviews/local-lifecycle-check.log) now
passes formatting, strict linting and all library, integration and documentation
tests. The failures remain retained with their corrections.

## Explicit local physical removal

The library, CLI and HTTP interface now share preview, execute, inspect and resume
for an explicit bounded set of owned files. Preview batches creation proofs and
uses the existing protection inventory without reading payloads. Execution holds
exclusive maintenance ownership, intersects the preview with fresh eligibility,
and records exact intent and owner unavailability in one guarded commit. It does
not end availability, phase recovery or any other protection by inference.

Affected native registrations are captured by identifier, UUID and metadata head,
including provisional tables with no completed result. The maintained catalog's
registration-only drop runs before file effects; native purge remains disabled.
Shared selected files survive when an obsolete registration also names an eligible
file. New or changed native references refuse without expanding the submitted
plan. Saved registration validation excludes lifecycle and unrelated tables.

Each still-present target gets a final bounded digest and Unix file-identity check
before exact unlink and parent-directory synchronization. This is an irreversible
effect boundary, not a hash on preview or ordinary reads. Symlink ancestry,
nonregular files and changed bytes refuse. Arbitrary simultaneous external
filesystem mutation remains outside the cooperative local workspace model.

Removal progress durably reserves enough lifecycle history for its bounded next
report and terminal reconciliation. Every owner commit and cold replay honors
that reservation. A failed report keeps terminal capacity; already-absent targets
can finish without obtaining more room. New effects require their reporting room
first. Outcome records distinguish acknowledged unlink, reconciled absence, failure
and unresolved effects; logical byte totals do not claim freed allocated blocks.

The initial execution reuses the proof captured under the same exclusive guard.
Nonterminal retries recheck current protections and native heads against their
saved exact scope. Completed retries return saved outcomes without a root walk,
hash or unlink. Typed unavailable markers remain permanent, and inspection refuses
malformed or orphaned removal records. No filesystem sweep, reverse-reference
index, separate SQL ledger or automatic maintenance was added.

The [focused service and file checks](reviews/physical-removal-internal-corrected.log)
pass for actual retired-output deletion, exact selected replacement reads after
reopen, protected previews, new owner grants, provisional native heads, reader
exclusion, corruption refusal, permanent unavailability and completed retries.
The [fault checks](reviews/physical-removal-faults.log) pass cold resume after
intent, registration removal and unlink, lost native intent/outcome replies, and
terminal reconciliation at the metadata limit. These use injected interruptions
and fresh Engine instances. Subsequent [process checks](reviews/physical-removal-process.log)
send actual SIGKILL after the acknowledged intent, registration and unlink
handoffs, then inspect and resume through fresh CLI processes. They preserve the
exact replacement values, including duplicates, nulls and Unicode, and distinguish
confirmed unlink from reconciled absence. Completed retries leave replacement
bytes at an old path untouched. The pause follows an injected service return;
these tests do not kill an in-flight native commit, hash or system call.

The [first process attempt](reviews/physical-removal-process-capacity-failure.log)
exposed overlapping maximum metadata reservations under the existing 512 MiB
fixture profile. Proof decoding, inventory capture and intent encoding now hold
their allowances only during their respective phases. Saved retries charge the
exact intent/state records; fresh inspection has its own allowance for namespace
growth. The unchanged-profile process test now passes. This corrects admission
and allocation lifetimes; it does not measure peak resident memory or throughput.

The [filesystem checks](reviews/physical-removal-filesystem.log) inject failed
unlink and failed parent synchronization through the actual adapter. Failed unlink
preserves bytes; failed synchronization after unlink returns uncertainty, and a
retry acknowledges absence only after synchronization succeeds. The HTTP fixture
also exercises successful execute, inspect and resume for an empty protected
intersection. Power loss, arbitrary in-flight failures and real-provider behavior
remain unqualified. The initial
[focused run](reviews/physical-removal-internal-initial.log),
[test compilation failure](reviews/physical-removal-internal-expanded.log),
[lint correction](reviews/physical-removal-check-initial.log) and
[fixture lint correction](reviews/physical-removal-check-fixture-lint.log) remain
retained. The corrected [complete repository gate](reviews/physical-removal-check.log)
passes formatting, strict linting and all library, integration and documentation
tests. It includes exact data-and-metadata batch removal, malformed saved native
registration refusal and shared CLI/HTTP preview behavior. The
[resource snapshot](reviews/physical-removal-resources.json) separates allocated
build-cache space from shared-volume free space; it does not measure peak usage,
dataset storage, throughput or reclaimed blocks.

The [independent review](reviews/physical-removal-review.md) identified the missing
resume check and terminal-capacity problem. Both were corrected and tested. Review
agents then hit their usage limit. A subsequent
[independent review](reviews/physical-removal-final-review.md) approves the local
implementation and the process, filesystem, transport and memory-lifetime
follow-up. The [complete follow-up repository gate](reviews/physical-removal-qualified-check.log)
passes formatting, strict linting and all library, integration and documentation
tests. The [new resource snapshot](reviews/physical-removal-qualified-resources.json)
again separates allocated build cache from shared-volume free space. Native catalog
listing allocation and the workspace-wide maintenance pause remain scaling
limitations to measure under Q7. The [compaction analysis](reviews/compaction-prerequisites.md)
records the stable-identity and representation-selection work required before
rewriting source files can preserve backfills, evidence and history.
This implementation supports explicit local Unix file removal. Automatic native
cleanup, directory sweeping, lifecycle history compaction, restore, remaining
history/protection lifetimes, remote deletion and the complete R1–R7 qualification
remain unfinished. Only temporary fixture files were removed; no retained corpus
cleanup or performance experiment occurred.

## Reader lifetime during maintenance

Engine group, evidence and combined reads now hold shared maintenance admission
from opening through stream EOF or drop. Their opening task retains custody if
the caller disconnects. Comparisons run as owned finite work under the same
admission. Maintenance and shutdown wait for these readers; internal processing
uses already-admitted helpers rather than nesting locks behind a queued writer.

Engine read admission resolves an exact available result or independently
completed readback from this host before opening the immutable selection. A
mismatched pin refuses, and new reads of a retired result return
`availability_retired`. There is no dependency-graph walk,
payload hash or full validation on this path. The existing stream and worker
mechanisms own the lifetime; no reader registry, durable lease or background
scheduler was introduced.

Standalone read and verification functions remain catalog-free. Their callers
must keep objects retained for the operation or rely on the applicable published
availability window. Saved pins identify exact content; they do not create an
indefinite availability promise. Logical retirement still preserves physical
files. Existing detached native read-only work has no retained-publication or
file-mutation authority; dropping a reader does not drain unread payloads.

The [focused checks](reviews/protected-readers-internal-complete.log) pass for
opening cancellation, EOF/drop, workspace ownership, shutdown, exact host/pin
identity and all Engine read kinds. An actual retirement race waits through the
last returned batch until EOF, then permits retirement and refuses new Engine
reads and comparison. A standalone reader still returns exact values from the
retained file. The earlier [focused run](reviews/protected-readers-internal.log)
is retained as well.

The [initial full gate](reviews/protected-readers-check-initial.log) exposed an
overly narrow result-only check: a completed readback must remain readable after
its parent is abandoned before selection. The correction uses exact result and
readback keys, including the existing Backfill manifest-digest key, rather than
scanning phase history. It also avoids creating a lifecycle table when the pin
belongs to a different host. The
[corrected abandonment checks](reviews/protected-readers-abandonment-corrected.log)
pass; independently completed work retains its original availability promise.

The [next gate](reviews/protected-readers-check-batch-failure.log) reached a
payload-size test whose deliberately tiny batch limit refused the new lifecycle
lookup before reaching the joined output. The unchanged combined-reader body now
has the same catalog-free form as group and evidence readers. Engine reads call
that shared body under reader admission; the payload test exercises it directly
with the tiny `Budget` and still requires the specific joined-output refusal.
No alternate join implementation or relaxed limit was introduced.

The corrected [complete repository gate](reviews/protected-readers-check.log)
passes formatting, strict linting and all library, integration and documentation
tests. This includes both independently completed Backfill compositions before
and after retirement, wrong-host non-mutation, and the shared combined-reader
output limit. The [independent review](reviews/protected-readers-review.md)
approves the corrected checkpoint. Both earlier full-gate failures remain
recorded above. The [resource snapshot](reviews/protected-readers-resources.json)
separates allocated build-cache space from shared-volume free space; it does not
measure peak usage, dataset storage or reclaimed bytes.

The parallel [consistency](reviews/physical-cleanup-consistency.md) and
[resource/native-metadata](reviews/physical-cleanup-resources.md) reviews define
the remaining deletion boundary: fresh bounded eligibility, exact durable intent
and owner unavailability, registration-only native table removal, exact file
effects, durable outcomes and recovery capacity. This reader prerequisite does
not enable deletion. Those effects, their fault qualification, compaction and
restore remain required for R6. No reclaimed bytes or throughput gain are claimed.

## Owner-grant retirement

An operator can now retire an exact owner-grant generation after its named
consumer has ended every binding that still uses it. Planning groups grants by
consumer and reads each consumer's lifecycle metadata once. Execution waits for
admitted workers, repeats the eligibility check under exclusive maintenance
ownership, and uses the existing retirement commit and retry reconciliation.
No dataset enumeration, external dependency expansion or payload read is needed
for this proof. Ordinary data reads and local protection propagation gain no
owner-history scan.

Live phases, results, readbacks, admitted requests and generation seals block
retirement independently. A failed handoff with no consumer table can retire
without creating that table. Reacquiring the same exact object scope creates a
new native grant generation and reuses its qualified creation evidence. Old
references refuse, and retrying an older retirement decision cannot retire the
new generation. Original grant records remain creation evidence.

Shared retirement-membership and decoded-claim helpers remove duplicated
validation. Temporary metadata reservations cover the actual binding, claim and
any retained base result, separately from bounded retained sets. These are code
and admission improvements; no throughput or whole-process memory gain has been
measured.

The [corrected retention checks](reviews/grant-retirement-internal-corrected.log)
and [transport checks](reviews/grant-retirement-transport.log) pass. They cover
fresh bindings after planning, independent phase and seal blockers, stale grant
references, lost replies, concurrent/cold retries, absent consumers, malformed
bindings and bounded request refusal. A complete owner/consumer case ends their
old promises, makes the old object unblocked, preserves its file, and reads exact
replacement values after reopening. The initial
[fixture failure](reviews/grant-retirement-internal.log) is retained.

The repository gate exposed an existing disk-test race: observed free space plus
1 MiB could become available before the real preflight. The test now requests
more than total volume capacity while retaining its admission/recovery
assertions; production capacity checks are unchanged. The
[failed gate](reviews/grant-retirement-check-disk-failure.log),
[focused correction](reviews/grant-retirement-disk-corrected.log) and earlier
[strict-lint failure](reviews/grant-retirement-check-initial.log) remain recorded.

The corrected [complete repository gate](reviews/grant-retirement-check.log)
passes formatting, strict linting and all library, integration and documentation
tests, including the disk refusal under concurrent execution. The
[resource snapshot](reviews/grant-retirement-resources.json) separates reusable
build-cache allocation from shared-volume free space; it does not measure peak
usage or dataset storage.

The [independent review](reviews/grant-retirement-review.md) approves this bounded
increment. Historical observation bindings remain conservative blockers, and
generation-seal and descendant dependency lifetimes still need explicit handling.
Physical deletion, reader protection, compaction, restore and the full R1–R7
qualification remain unfinished. No reclaimed bytes are claimed.

## Terminal-operation recovery retirement

A completed or explicitly abandoned operation can now end its recovery roots and
owned attempt-directory protections through the shared scoped retirement service.
Planning captures exact operation, request, dependency, Backfill-capture and
attempt generations. Execution waits for admitted workers, checks the full set
again under dataset ownership, and appends one durable decision. Changed sets
refuse; uncertain responses and identical retries reconcile that same decision.
Original receipts and their native revisions remain available as identity and
creation evidence.

Results and completed phases retain independent availability. An available
completed result still supports lookup and exact run/plan retries; an abandoned
operation remains abandoned. Retired recovery bindings cannot provide protection
to new work. Saved retirement validation visits its named records rather than
rescanning every attempt for each historical decision. Decoding reservations
cover the original request, result and captured attempts, including retry paths.

Completed Backfill planning now returns saved result metadata before opening old
bases, native snapshots or source files. Historical file counters are `null` for
a completed plan; unfinished plans retain exact recovery counters. Identity and
availability checks remain enforced. This removes unnecessary recovery reads;
it is not a measured throughput claim.

The [focused internal checks](reviews/operation-recovery-retirement-internal-corrected.log)
and [integration/transport checks](reviews/operation-recovery-retirement-integration.log)
pass. They cover mismatched requests, canonical attempt ownership, stale plans,
lost responses, concurrent/cold retry, unavailable recovery inputs, exact selected
values, and completed-phase reuse after parent retirement. The positive retention
case now makes an actually unused old output unblocked after its explicitly
chosen promises retire, while the independent replacement stays protected and
readable. No files are deleted and no reclaimed bytes are claimed.

The [independent review](reviews/operation-recovery-retirement-review.md) approves
this scope after corrections to terminal-request identity, Backfill completion
checks and decoded-metadata accounting. The [complete repository gate](reviews/operation-recovery-retirement-check.log)
passes formatting, strict linting and all library, integration and documentation
tests. The [initial test-build failure](reviews/operation-recovery-retirement-internal.log)
is retained alongside the corrected run. The [resource snapshot](reviews/operation-recovery-retirement-resources.json)
separates the rebuilt development cache from shared-volume free space; it is not
a peak measurement or dataset-storage result. Owner grants, seals, physical
removal and the rest of the full plan remain unfinished.

## Explicit historical availability retirement

An operator can now retire a non-current result together with all saved readbacks
for its operation. Planning captures exact native generations; execution checks
the complete set again under local maintenance ownership. A changed set refuses
without expanding the plan. Unfinished work must first be abandoned, and the
current selection cannot retire. CLI, HTTP and library calls share the existing
retirement commit and lost-response reconciliation service.

After retirement, catalog lookup, own-operation replay and fresh dependency
admission refuse with `availability_retired` (HTTP 410). An independently admitted
consumer can still resume from its retained inputs. Result and succession receipts
keep their original values and native revisions, so ordering remains provable.
Retiring availability does not revoke already held immutable pins. Completed
phases, owner grants and other dependent roots remain protected; physical objects
are unchanged.

One shared scoped `RetentionPlan` now represents phase recovery or result
availability. Its generation records, decision receipts and markers replace the
earlier phase-only greenfield representation; no released-format compatibility or
migration is claimed. Ordinary available operations check a cached metadata key
inside admitted work. Retirement checks its pointer, receipt and markers only
when that pointer exists; ordinary payload reads gain no validation scans.
Retention inspection validates each decision once, reuses its exact generation
and operation sets, and ignores only the retired independent roots and bindings.

The [independent review](reviews/availability-retirement-review.md) approves the
scoped implementation. Its authority-identity finding led to one shared check
that the current selection matches its immutable result and original revision.
An otherwise consistent alias cannot select retired availability. The initial
[internal run](reviews/availability-retirement-internal.log) exposed a marker
failure that depended on key ordering; marker membership now validates before
active roots. The [corrected run](reviews/availability-retirement-internal-corrected.log)
and [integration/transport checks](reviews/availability-retirement-integration.log)
passed, covering cold dependent recovery, full Backfill readback membership,
concurrent retries, uncertain commits, malformed records and unchanged files.
The initial [repository gate](reviews/availability-retirement-check.log) caught a
fresh-dataset race introduced by the entry check: simultaneous retries could open
the native namespace before taking the dataset lock. Both run paths now use one
shared locked entry check. The existing [concurrent-retry test](reviews/availability-retirement-concurrency.log)
passed after correction. The [corrected complete repository gate](reviews/availability-retirement-check-corrected.log)
passed formatting, strict linting and all library, integration and documentation
tests.

Unbased Build admission also stops acquiring the previous selection's payload
solely to record ordering. Explicit bases keep their existing protections. This
removes unnecessary dependency traversal and new retained state; it is not a
measured throughput or storage-reclamation result.

Owner-grant and operation/attempt retirement, physical removal, compaction,
restore, hosted adapters and full performance qualification remain unfinished.
The [next-step review](reviews/retention-next-step-review.md) identifies terminal
operation recovery and attempt closure as the next necessary extension, while
preserving independent phases and results. The [resource snapshot](reviews/availability-retirement-resources.json)
separates reusable build-cache allocation from shared-volume free space; it is
not a peak measurement. This checkpoint adds metadata and ends one availability
promise; it reclaims no bytes and does not establish the 10M Comments acceptance
target.

## Ordering evidence and retained content have separate lifetimes

Selection retains succession and input-progress as catalog evidence without
creating another payload-retention obligation for their endpoints. Actual result,
phase and captured-input protection remains in force. This removes the previous
succession scope union and rejects the proposed observed-head acquisition loop:
recording order or lag does not require retaining every observed version's bytes.
The [design correction](reviews/history-metadata-design.md) supersedes those
parts of the earlier selection-protection guidance.

Retention inspection checks succession against its original selection receipt and
progress against the result's exact captured inputs. It uses narrow metadata
decoding and never opens payloads merely to establish order or report lag.
Mutable authority now checks its exact immutable result and original selection
revision, including after later admission or invalidation. It stores no duplicate
binding, and unknown older result protection remains unknown.

The [phase/restart checks](reviews/history-metadata-phases.log),
[captured-refresh check](reviews/history-metadata-refresh.log), and
[inventory checks](reviews/history-metadata-inventory.log) passed. They cover
unavailable old or unconsumed manifests, cold restart, exact retry, malformed
receipts, retained captured inputs, and continued enforcement of older grants.
The [independent review](reviews/history-metadata-review.md) approves this scope;
the [complete repository gate](reviews/history-metadata-check.log) passed
formatting, strict linting, and the regression suite. The
[superseded candidate review](reviews/progress-protection-review.md) preserves why
the discarded acquisition design and its narrow tests were insufficient.

Existing owner grants remain protected until explicitly retired. No objects were
deleted and no reclaimed bytes or throughput improvement are claimed. The
[resource snapshot](reviews/history-metadata-resources.json) separates reusable
build-cache allocation from shared-volume free space; it is not a peak measurement.
Explicit result/readback availability retirement, grant retirement, physical
removal, compaction, restore, hosted adapters and full performance qualification
remain unfinished.

## Protection follows completed work

New source, processing, evidence and validation completions carry their input
protections in the same native commit. Scalar file, prepared-group, validation,
coordinated-group and readback handoffs use the same rule. Reused work keeps the
binding of the actual winning generation, including work originally completed by
another operation. Combining outputs combines their existing scopes; it does not
reacquire owners, walk historical dependencies or rehash payloads.

Unknown older provenance stays unknown downstream. When a bound completion is
explicitly retired and an unbound replacement appears, its old binding cannot
qualify the replacement. Readers and inventory require retirement of that exact
native generation before treating the obsolete binding as absent. Other revision
mismatches refuse. Scalar acknowledgment bundles account for copied bindings as
well as completion records under the existing metadata and memory limits.

The [focused recovery checks](reviews/phase-protection-focused.log) passed for
identical input bytes retained by different owners, exact completion reuse and
unknown replacement generations. The [complete repository gate](reviews/phase-protection-check-complete.log)
passed formatting, strict linting, and all library and integration checks, including
scalar retries/reopen, refresh evidence, schema admission and coordinated groups. The
[independent review](reviews/phase-protection-review.md) approves the scoped change.

The [initial gate](reviews/phase-protection-check-final.log) exposed fixture
problems. Static reservation accounting showed that the pre-existing scalar path
already fills the 256 MiB profile's 128 MiB shared pool before request overhead.
The combined schema/backfill fixture now uses the established 512 MiB scalar test
profile; other small-memory tests and production limits are unchanged. The
[diagnostic log](reviews/phase-protection-capacity-diagnosis.log) retains the failure.
The legacy dependency fixture now explicitly retires its bound predecessor before
installing an unknown replacement, preserving the production generation checks.
The same correction applies to the integration fixtures that replace phase and
scalar completion records. Their [targeted suites](reviews/phase-protection-legacy-fixtures.log)
passed with the original reuse and output assertions intact; the
[earlier integration failure](reviews/phase-protection-check-repaired.log) remains retained.
The intermediate [retention run](reviews/phase-protection-retention.log) and
[lint failure](reviews/phase-protection-check.log) remain retained. No corpus
benchmark, payload revalidation or cleanup was added.
The [post-gate resource snapshot](reviews/phase-protection-resources.json) records
allocated debug-cache blocks and shared-volume free space separately from dataset
storage. It is not a peak measurement; the build outputs remain reusable.

The later selection checkpoint adds immutable result bindings. The current
checkpoint above keeps those bindings, checks authority through its exact result,
and treats succession and observed lag as ordering metadata. Older unbound results
still leave dependent backfill readbacks unbound. Grants remain permanent and
physical removal stays disabled. These checkpoints do not complete retention,
restore, hosted adapters or the full R1–R7 and performance plan.

## Protected request admission and managed input reuse

New Build, Update, Refresh, Schema and Backfill requests acquire protection for
their exact dependencies before acknowledging the request. This includes the
selected predecessor, exact backfill base, captured refresh inputs and every
member of a captured producer seal. Owner acquisition runs outside consumer
locks. The consumer then rechecks its metadata boundary and eligibility before
committing the request, dependency capture and protection bindings together.
Interrupted handoffs retain the owner grants; retries reuse their exact identities.
If another compatible operation changes the consumer during preparation, admission
restarts from fresh state and rechecks its guards. Independent backfills can still
proceed; incompatible source or definition changes continue to refuse.

Inputs already retained by this workspace resolve through the owner's recorded
creation evidence. Admission preserves the original owner and file reference,
without another input copy or digest pass. Provisional files refuse before request
acknowledgment. External files retain the existing copy-and-hash path when that
work is actually missing. Refresh reuses its admitted producer coverage. The disk
preflight excludes the input-copy allowance for reused managed files; retained
source bytes still exist and count toward total storage.

Bindings can combine distinct grants from the same owner. Inspection shares work
only for identical consumer/token sets and requires exact object coverage from
that set. Later local propagation can reuse immutable committed references without
reopening owners. Acquiring a new scope still requires an owner commit first.

Review and the existing small-memory fixture caught duplicate maximum metadata
reservations. Cached rows now supply decoded-record charges from their serialized
sizes; explicit-root traversal reserves graph state separately from each known-size
external decode. Capture transfers its existing allowance to admission. This keeps
the existing 256 MiB fixture usable for based reuse and Refresh without raising its
limits. These are admission-accounting and tested code-path improvements, not
measured whole-process memory or throughput results.

The [focused admission checks](reviews/admission-protection-focused.log) and
[final engine checks](reviews/admission-protection-unit-final.log) passed. They
cover native atomic bindings, lost request responses, restart/reuse, Backfill,
complete producer seals, same-owner grant unions and missing-scope refusal. The
earlier [failed resource check](reviews/admission-protection-unit-focused.log)
and [initial gate failure](reviews/admission-protection-check.log) remain retained.
The latter caught concurrent backfills rejecting one another at admission; the
[targeted concurrency suite](reviews/admission-protection-concurrency.log) passed
after the fresh-decision correction. The [independent review](reviews/admission-protection-review.md)
approves this increment with all findings closed. The
[final repository gate](reviews/admission-protection-check-final.log) passed,
including formatting, strict all-target linting and the complete test suite.
The [resource snapshot](reviews/admission-protection-resources.json) separates
development-cache allocation from shared-volume free space; it is not a peak.

This checkpoint covers initial request admission; the section above records later
phase integration. Selected sibling composition, actual selection predecessors
and observed input heads still need binding integration. Grants remain permanently active;
legacy histories still require conservative inventory. Physical cleanup, token
retirement, compaction, fenced restore, hosted qualification and the remaining
R1–R7 work remain unfinished. No corpus benchmark or cleanup was performed here.

## Durable owner protection and generation seals

Generation sealing now acquires immutable protection from each actual file owner
before acknowledging the seal. The owner commits one batch of exact object
references through its guarded lifecycle table; the family then commits its seal
and exact token bindings together. Acquisition holds no consumer lock. Existing
member/family locks still guard final eligibility. A failed handoff leaves extra
protection, and retry reuses the committed owner records. A family that also owns
a member needs no foreign token for its own files.

The shared retention traversal collects the supplied releases' dependencies,
including history, evidence, changes and sealed siblings, without enumerating the
catalog or reading data payloads. Complete native inventories avoid reopening
native metadata. Compact paths without retained owner/digest evidence refuse.
Owner identity requires the original production reservation and exact typed
creation evidence; merely putting a file in a reserved directory is insufficient.
Protection survives retirement of the original creation phase.

The independent review caught an avoidable memory-admission floor and repeated
owner-history reads. Decoded collections now keep size-based reservations after
their larger temporary allowance is released. Inspection groups obligations by
owner/token and deduplicates direct required roots. It makes at most one additional
history read per referenced owner at the same reported metadata boundary, avoiding
both repeated reads per consumer binding and retention of every owner's full
history in memory. A changed boundary refuses the inspection. No throughput or
whole-process memory improvement is claimed from these structural changes.

The [independent review](reviews/owner-protection-review.md) approves this scoped
increment and retains the original findings and their dispositions. The
[focused checks](reviews/owner-protection-focused-ready.log) cover owner recovery,
exact ownership, provisional-file refusal and interrupted handoffs. The
[repository gate](reviews/owner-protection-check.log) passed. Subsequent
[focused inspection checks](reviews/owner-protection-final-focused.log) cover the
last review-requested assertions without repeating the full integration suite. The
[resource snapshot](reviews/owner-protection-resources.json) separates allocated
development cache from shared-volume availability; it is not a peak measurement.
Original failed compilation and capacity-test logs remain beside the passing logs.

This was the acquisition primitive and its generation-seal integration. The
request-admission follow-up is described above. Independently retained
phases/readbacks and selection progress still need protection integration. Tokens
remain permanently active here. Retry checks validate tokens and direct member
manifests, without reconstructing the complete transitive closure each time.
Token retirement needs separate complete claim-lifetime rules. Legacy histories
remain protected by inventory; missing old bindings never establish removal
eligibility. Physical removal, expiration, compaction, fenced restore, hosted
qualification and complete fresh Comments acceptance remain unfinished. No corpus
benchmark, payload copy or data deletion was added for this metadata increment.

## Exact-generation phase retirement

Library, CLI and HTTP now preview and explicitly retire specific completion
revisions. Execution waits for admitted work, records the markers and decision
in one guarded Iceberg commit, and reconciles identical retries after a lost
response. Later completion generations at the same material key remain reusable.
Retirement preserves files, attempt protections, issued readbacks and releases;
it does not establish reclaimable space or enable deletion.

Recovery resolves surviving processing or readback before upstream preparation.
Captured input references keep their original provenance. A retained column
backfill can reuse its target and compose with a newly selected sibling. Active
validation and evidence refuse a different physical processing generation until
their own completion is explicitly retired. Plans report the work actually still
needed. These changes add bounded metadata decisions, without new payload scans,
a separate state store, or an ordinary-read validation step.

The independent review corrected receipt membership, retry-marker integrity and
legacy admission provenance. Inventory validates each retirement batch once and
keeps a charged set of exact generations; ordinary reuse looks up its exact marker
and referenced receipt. Both paths reject unknown retirement fields. Receipt and
marker history still accumulates within the existing metadata allowance; large
history performance is unqualified.

The [focused recovery and transport checks](reviews/phase-retirement-focused.log)
and [adversarial unit checks](reviews/phase-retirement-unit-focused.log) passed.
The final [repository gate](reviews/phase-retirement-check.log) also covers canceled
exclusive maintenance, lost native retirement replies, concurrent retry and reopen.
See the [independent review](reviews/phase-retirement-review.md) for dispositions
and the [design note](reviews/retention-execution-next.md) for the next boundary.
The full gate passed with normal stack limits, including formatting, strict
all-target linting and the complete tests. The [resource snapshot](reviews/phase-retirement-resources.json)
separates allocated development cache from shared-volume availability; neither is
a measured peak for a corpus run.

Physical cleanup still requires durable owner protections and removal intents,
reservation closure, fresh eligibility and exact deletion reconciliation.
Compaction, fenced restore, the remaining R1–R7 work and the complete fresh
Comments performance acceptance remain open. No corpus benchmark was rerun for
this metadata increment.

## Owned worker lifetime and graceful shutdown

Catalog-using Engine services now execute in private owned Tokio tasks. A caller
that disconnects or drops its future stops waiting; the existing operation retains
its Engine, OS workspace ownership and shared maintenance guard through native
I/O, lifecycle decisions and error reconciliation. Public release and input-capture
entry points have already-admitted internal bodies, preventing nested read-lock
acquisition behind a queued maintenance writer. Unrelated ordinary operations
share admission; no global execution mutex or second worker registry was added.

Owned request metadata is sized and charged to the existing shared Budget before
cloning. The private task also retains a reservation for its inline future/closure
and task allowance. These permits bound detached queued-work admission; they are
not an exact heap or whole-process memory measurement. This adds one task and
small request metadata work per service, without another payload scan, hash,
verification or lifecycle record. Ordinary immutable readers remain catalog-free.

`Engine::shutdown` stops new catalog admission and waits for existing owned work.
The HTTP server drains it after graceful listener shutdown. Local initialization
also owns its host lock independently of the caller. Private panic or runtime
termination during unfinished private work marks the host uncertain and retains
only its OS lock until process exit; subsequent work/reopen refuses. Normal returned errors finish
custody. This does not claim that arbitrary injected adapters or detached native
readers have been drained, or establish a remote storage fence.

The [focused worker tests](reviews/worker-custody-unit-focused.log) passed for
canceled blocking work, concurrent admission, bounded detached requests, permit
recovery, resumable shutdown, actual Build/Refresh calls behind a queued writer,
and private panic. The [native catalog and initialization tests](reviews/worker-custody-catalog-focused.log)
passed for disconnected committed writes, lost acknowledgment, original-operation
retry, caller-independent setup and forced unpolled setup termination. The full
[repository gate](reviews/worker-custody-check.log) passed with normal stack limits.
See the [independent review](reviews/worker-custody-review.md) for the corrected
request-memory finding and residual qualification limits. Initial compilation
errors in private method visibility and a slice-bound preflight were corrected;
the original log remains with the passing evidence.

The [resource snapshot](reviews/worker-custody-resources.json) separates development
cache allocation from shared-volume availability. Existing corpus inputs, selected
outputs and failed attempts were unchanged. No throughput, full-process memory or
ordinary-call overhead result is claimed from these small correctness fixtures.

Physical removal, durable unavailability/removal intent, exact deletion
reconciliation, compaction and fenced restore remain unfinished. Exact-generation
phase retirement is described above. No deletion or expiration is enabled. The full R1–R7 scope and
complete Comments performance acceptance remain open.

## Shared protection inspection

`Engine::inspect_retention`, CLI `inspect-retention` and HTTP
`POST /retention/inspect` accept exact candidate object references and report a
first protecting record, the lifecycle snapshots observed, and deduplicated
logical protected/unmatched bytes. This answers why known objects remain retained
without scanning their payloads. It is an explicit maintenance diagnostic;
ordinary reads and processing do not call it.

The owned embedded catalog is enumerated once. Each dataset or family lifecycle
view is visited separately through the existing bounded snapshot cache. Typed
records cover selected/history/readback releases, general and scalar completions,
operation/request captures, related inputs, generation seals, succession,
coordinated groups and attempt reservations. Complete table/release pins supply
their retained inventories directly. Compact dependencies expand bounded immutable
release or native metadata when that inventory is not already available.

New prepared and validated backfill records retain exact source/output snapshots,
including empty inputs without file completions. Schema admission retains its
base release, and coordinated-group completion retains its source snapshot.
Legacy records still resume without rewriting their provenance; missing dependency
information refuses retention inspection. Unknown record families, discarded
fields, unsupported phase kinds and conflicting identities also refuse. Native
schema/history collections match their stable IDs when the maintained library
reorders them during decoding/serialization.

The inspection holds bounded candidate, visited-metadata and first-blocker state.
It uses a single namespace listing rather than the adapter's repeated full query
per namespace. Known pins avoid redundant native expansion; the complete-pin
fixture asserts zero external metadata reads. These are verified call-path and
fixture results, not large-history performance measurements. The maintained
catalog allocates its listing before application admission, native manifest reads
can repeat across distinct metadata generations, and the metadata-object counter
does not count all underlying requests or bytes. Whole-process memory and scaling
remain unqualified. Strict field preservation adds bounded metadata decoding and
serialization work only during this explicit inspection.

Focused tests passed for isolated phase roots, empty-source worker loss/reopen,
legacy reuse, schema interpretation, active refresh inputs, shared external
release dependencies, missing payloads, unknown metadata, native binding mismatch,
capacity refusal, and matching CLI/HTTP results. See the
[inventory cases](../tests/retention_inspection.rs),
[backfill recovery cases](../tests/backfill_dependencies.rs),
[focused result](reviews/retention-inspection-focused.log) and
[independent review](reviews/retention-inspection-review.md).
The full [repository gate](reviews/retention-inspection-check.log) passed with
normal stack limits. Early test compilation mistakes and a missing native runtime
were corrected; their focused logs remain alongside the final evidence. The first
full gate stopped at a test-only lint, corrected before the passing complete run.
The [resource snapshot](reviews/retention-inspection-resources.json) separates
development cache allocation from shared-volume capacity; existing corpus and
benchmark artifacts were unchanged.

This report is read-only and observes separate table boundaries, not an atomic
catalog-wide snapshot. Unmatched objects are not certified reclaimable. Injected
catalogs remain unqualified. All issued releases and unfinished reservations stay
protected; catalog-internal recovery state is not a removal candidate service.
Exact-generation retirement, worker exclusion, fresh plan intersection, durable
unavailability/removal intents, per-object reconciliation, compaction and fenced
restore remain required. No expiration or deletion is enabled.
The [worker-boundary review](reviews/retention-worker-design.md) supplies the next
implementation step: retain engine and maintenance ownership in an admitted task
through caller cancellation, then qualify nested calls and queued catalog effects.
The owned service boundary above implements that next step; destructive execution
still requires its separate durable rules and qualification.

## Exact dependencies for reusable work

New processing completions retain the exact admitted copies they consumed.
Release assembly uses those captured references when reusing processing, so a
later admission under the same material key cannot silently replace the original
input provenance. Validation inherits those dependencies. Older completions
remain resumable through the existing admission lookup, with missing dependencies
explicitly unknown for future reclamation.

Schema interpretation and consumed table snapshots have distinct references.
An evolved source build retains the native schema/default metadata it actually
read. Full-join evidence retains the processing snapshot it consumed, and
validation retains the evidence snapshot. Scalar file completions retain their
original source schema/default metadata across valid reuse after a schema change.
Existing change and coverage records continue to supply their typed dependencies.

These references are captured from metadata already available during processing.
They add no payload read, hash, verification pass, lifecycle transaction or
per-file inventory copy to the general phase path. Material reuse identities stay
unchanged. This is a correctness prerequisite for retention, not a measured
throughput improvement or permission to delete objects.

Focused tests cover admission-key rebinding for builds and updates, actual legacy
resume, source defaults, scalar completion reuse after schema reorder, and exact
join/evidence snapshot references. See the [input cases](../tests/phase_dependencies.rs),
[expanded focused log](reviews/phase-dependencies-inputs-focused.log),
[snapshot case log](reviews/phase-dependencies-snapshot-focused.log) and
[independent review](reviews/phase-dependencies-review.md).
The full [repository gate](reviews/phase-dependencies-check.log) passed, including
formatting, strict all-target linting and the complete tests with normal stack
limits. No large-data benchmark was rerun for this metadata change.

The [retention design review](reviews/retention-inventory-design.md) established
the typed inventory and backfill dependencies implemented by the inspection work
above. Retirement of exact completion generations, worker
exclusion, durable removal intents and exact deletion outcomes remain required.
Phase retirement, physical cleanup, compaction and restore remain unfinished.
No expiration or deletion is enabled here.

## Explicit operation abandonment

`Engine::abandon`, the CLI `abandon` command and HTTP operation endpoint record
an explicit decision against an admitted, unfinished operation. The retained
record binds its identity, original request digest and admission revision to the
reason. Existing per-dataset locking and guarded native commits decide races
with selection. Identical retries read that decision without another commit;
already selected results refuse abandonment.

All source, refresh, schema and scalar-group reservation/completion paths check
the operation's abandonment key, as does the common selection path. These checks
reuse the exact lifecycle snapshot cache and test key presence without decoding
large results or reasons. They add no payload scan or ordinary-read validation.
Completed phases remain reusable under their material identities by another
operation ID. Readback releases, historical results and attempt protections all
remain retained. Already-started native or blocking I/O may finish; abandonment
is a logical fence, not worker termination or deletion authority.

Source admission counters remain monotonic. A withdrawn admission does not become
consumed input. The following cutover change separates selected source coverage
from the guard against newly admitted work.

The focused tests and full repository gate passed. The fixtures cover reopen/retry, shared
phase and file-completion reuse, unchanged protections, late native source/group
commits, lost abandonment/selection responses, CLI/HTTP, and source-boundary
refusal. See [tests](../tests/abandonment.rs),
[concurrency cases](../tests/rebuild_completion.rs) and the independent
[code review](reviews/operation-abandonment-review.md),
[focused log](reviews/operation-abandonment-focused.log) and
[full gate](reviews/operation-abandonment-check.log). The
[architecture review](reviews/retention-architecture-review.md) identifies the
remaining typed root inventory, worker protection and exact deletion boundaries.
No storage reclamation, phase expiry, release expiry, compaction or restore is
claimed by this checkpoint.

The [development resource record](reviews/operation-abandonment-resources.json)
separates regenerated debug-cache storage from volume-wide free space, which also
reflects other workstation activity. The cache remains available for continued
implementation; retained experiment data and failure evidence were not removed.

## Cutover after abandoned input

New schema operations preserve the selected source boundary and capture the
current admission counter separately. Admission proves that every entry between
those boundaries was explicitly abandoned, checking its original request,
revision and abandonment identity. Missing, duplicate or inconsistent entries
refuse cutover. The schema admission does not rewrite the unchanged authority row.

Backfills can prepare while source work is pending. Final selection checks the
exact source, target group, writer definition and captured admission counter,
then proves abandonment of any captured source gap from the same locked catalog
view. This lets a completed backfill select after pending input is withdrawn.
Any later admission invalidates that capture even if subsequently abandoned;
a fresh operation may reuse completed computation.

New releases use format 11. Readers also accept format 10; its schema changes
retain their original incremented boundary rule. An interrupted operation keeps
its admitted result format, including serialized readback identity and the older
strict backfill rule. Material processing identities remain unchanged, preserving
reuse across this metadata correction.

The gap check visits retained operation metadata only when a gap exists and keeps
a bounded set of qualified admission numbers. It adds no payload scan or ordinary
read validation. Work scales with retained operation records and gap size; large
history performance remains unqualified. No gap index or stored certificate was
added. The [public cases](../tests/abandonment.rs),
[retained-format cases](../tests/admission_formats.rs) and malformed-history unit
tests passed in the [focused](reviews/admission-fence-focused.log) and
[history](reviews/admission-fence-history.log) runs. Format compatibility fixtures
reconstruct retained serialized state; they do not run a historical binary.

The first full gate exposed a debug-stack overflow during native update metadata
reading. Moving construction of the existing boxed `prepare_and_select` future
into a regular function reduced its caller's measured poll frame from 69,952 to
41,888 bytes, including saved registers. The work and allocation count stay the
same; the inner frame remains 629,808 bytes. This is a debug stack measurement,
not a throughput or whole-process memory result. The
[failed gate](reviews/admission-fence-check-stack-failed.log),
[crash trace](reviews/admission-fence-stack-failed.json),
[before](reviews/admission-fence-frame-before.log) and
[after](reviews/admission-fence-frame-after.log) prologues remain retained.
The [defaults retry](reviews/admission-fence-defaults-retry.log) and complete
[repository gate](reviews/admission-fence-check-retry.log) passed with normal stack
limits. The [independent review](reviews/admission-fence-review.md) records the
correction and qualification. The complete R1–R7 scope remains unfinished.
The [resource snapshot](reviews/admission-fence-resources.json) records development
cache storage separately; this checkpoint ran small fixtures and retained the
existing large-data experiment evidence.

## Comments performance and disk checkpoint

The resumed source-processing slice over the frozen 10-million-Comments input
passed in 41.35 seconds through selection and independent readback, or 49.29 seconds
including its original failed attempt. It used the maintained default Zstandard
writer and a measured 768 MiB batch allowance; the generic default stays unchanged.
The first attempt exceeded its 64 MiB batch allowance and remains a retained failure.

The final workspace retains 5.45 GB, **2.04 times the encoded input**, including
admission, selected output, failed output and metadata. The frozen input and codec
diagnostics outside that workspace bring the listed task-owned data to 8.22 GB,
before build artifacts and the shared source corpus. Observed peak process-tree
memory was 3.31 GB; no scratch was observed. Unchanged processing reused the same
input/native objects and added 99.7 KB of metadata; its exact retry changed no
retained files. Physical reuse does not measure absence of cached reads.

This is a potentially warm, resumed `SELECT *` source build. The complete lifecycle
performance target remains unqualified. The [pilot report](../experiments/comments-input/REPORT.md)
records raw results, disk accounting, sampling limits and the independent reviews.
Live experiment stops are not a production disk quota. Repeated history and
maintenance capacity remain open, and no automatic reclamation is claimed.

## Nullable source fields and defaults

`SchemaSpec.additions` supports nullable Boolean, signed 64-bit integer, Double
and String roots. The same operation allocates stable native IDs and selects
Iceberg v3 initial/write defaults plus a required Boolean supplied flag. It shares
every existing source payload file. There is no separate schema registry or
backfill scan for a literal addition.

Initial defaults interpret old physical absence. Future omission defaults can
change by field ID without reinterpreting existing rows or recomputing scalar
groups that only consume their unchanged values. New input normalization applies
the selected rule once; internal kept/removed-row rewrites retain stored values
and flags. Explicit null, explicit equal-default values and omission stay distinct
for every supported type. Combined reads hide flags; raw source-group reads and
scalar expressions expose `__docspec_supplied_<field-ID>`.

Based rebuilds of these sources preserve the retained schema history and native
allocation high-water mark, including after all added fields are hidden. Reuse
depends on the bounded material schema identity rather than a physical metadata
location or snapshot. Verification checks that relationship using metadata.
Tracked update keys cannot omit their values: explicit per-row key flags receive
one streaming probe before replacement scope is derived. This probe can read all
replacement flags in the all-supplied case; it avoids a custom execution operator
and does not scan the existing population solely to validate presence.

Default expansion receives a conservative pre-decode batch check. This is not a
whole-process memory quota. Writer batches retain native nullability without
copying value buffers. Adding fields saves an immediate source rewrite; this
checkpoint does not measure schema-operation latency, marker storage overhead,
history growth or maintenance reclamation on the Comments workload.

The [focused tests](../tests/defaults.rs) exercise exact values/types, preserved
historical reads, partial-file sharing, hidden-field ID history, default changes,
rebuild reuse without original input, omitted-key refusal and forged metadata.
The [independent review](reviews/schema-defaults-review.md) retains findings and
their resolution; [gate output](reviews/schema-defaults-check-retry.log) records the
repository check. Earlier test failures and the native inspection stack trace
remain under `reviews/schema-defaults-*`. A stack failure led to separating the
existing source-admission/processing block from later result assembly. A regular
function constructs its boxed future, so native source state is not embedded in
the assembly poll frame. Bounded debug disassembly measured that frame decreasing
from 903,344 to 607,504 bytes, including its saved registers; this is a debug-frame
measurement, not a release throughput or total-memory result. Phase order,
cancellation, selection guards and payload work stay the same. An attempted
expression-worker change and inspection boxing were removed; normal stack limits
remain in use.

Nested/type evolution, related-output edits, global source IDs across legacy
non-evolved rebuilds, continuous-ingestion catch-up and the broader R3/performance
gates remain open.

The full repository gate passed with normal stack limits. After its process
finished, an owned-reader check found no active debug executable or build in this
repository. `cargo clean --profile dev` removed **5.4 GiB** of rebuildable artifacts;
the release binary's size and modification time stayed unchanged. Free volume
space measured 20.59 GB afterward, including concurrent workstation effects. The
[cleanup log](reviews/schema-defaults-build-cleanup.log) separates this development
cost from retained dataset, historical-result and failure evidence.

## Current verification policy

User steering on 2026-10-08 supersedes earlier notes below that describe automatic
full verification. Creation now checks schema/field IDs/types, file sizes, footer
counts and bounded samples. Output validation runs once at its retained phase;
final assembly checks metadata composition, and readback checks the serialized
manifest. Ordinary reads resolve that manifest and stream the requested data,
without inspecting historical payloads or replaying the dependency graph. Refresh
admission trusts accepted captured versions. Newly created durable objects retain
one initial digest; inherited objects reuse their retained digest.

`verify` is an explicit routine diagnostic. It reports its sample scope (at most
three native files, eight rows each, and one configured decoded batch-byte
allowance per file, at most three allowances across its graph). It reads each live file's footer; work still scales with file
and metadata count. Native readers may fetch/decode compressed pages or row groups
larger than the returned sample. Neither footer admission nor decoded sample limits
establish a whole-process memory or physical-I/O bound. Same-size unsampled
corruption may pass. `verify --deep` and qualification callers retain payload
hashes and complete reconstruction. Neither is a prerequisite for serving data.

The first suite exposed an outdated HTTP expectation that historical input damage
must prevent reading an already completed empty result. The updated test requires
the read to succeed and the explicit deep diagnostic to identify that damage.
The 10-million-Comments performance target remains **unqualified**; removed scans
are established by the call paths and tests, not a measured throughput claim.

Creation now trusts physical files from the exact completed base and shares one
bounded check inventory across source, changes, evidence and coordinated scalar
groups. A newly written file shared by source and change tables is inspected once.
Reuse requires the same object identity, native row count and compatible physical
schema history. Each table still checks its own metadata, declared counts and
references. Explicit routine verification starts without trusted files and deduplicates
physical checks within that diagnostic. File-size/stat checks and metadata traversal
can still repeat; this does not establish update latency independent of population.

Review exposed a sample-budget refusal for individually valid wide batches; the
shared allowance now covers at most three per-batch limits. A regression fixture
also encountered retained input row-group buffers exceeding a small batch allowance
during processing. Smaller input row groups isolate the sampling test, whose retry
passes; the original failure remains in the review logs. It does not establish a
general bound on DataFusion's backing-buffer memory.

The corrected full repository gate passed; see
[the gate log](reviews/routine-verification-final-check-retry.log) and
[independent review](reviews/routine-verification-consistency.md). Process tests
show creation inspection once, no inspection during ordinary read/resume, no
duplicate source/change file inspection, and no inherited-file footer inspection
during an update. Explicit deep corruption/reconstruction tests remain enabled.


This repository follows the user's local-first, Iceberg-only revision of the
[greenfield proposal](PLAN.md).
The revision selects Iceberg rather than the older document's Lance-first
comparison and keeps DocSpec lifecycle records in Iceberg. There is no migration
or compatibility layer for legacy DocSpec.

## Shared-file storage checkpoint

The maintained Iceberg append operation can create a fresh candidate table that
references unchanged Parquet files alongside replacement files. The native probe
checks unchanged bytes and modification time, retained old membership, exact new
membership including duplicates/nulls, preserved inherited ownership, and reads
without the original catalog. Unknown external objects, conflicting inherited
identities and missing inventory references refuse. Native statistics sidecars
participate in ownership and inventory checks; interpreting their contents is not
qualified by the reference-only test.

Inventories traverse the snapshots named by the exact native metadata and decode
each shared manifest once. They describe snapshot read dependencies, not a catalog
backup or full restore point: previous metadata-log files, catalog bookkeeping and
provider authority still require the R6 restore implementation. Delete-bearing
current snapshots explicitly refuse this candidate-sharing path until delete
semantics are qualified. The source-update checkpoint below adds affected-key
discovery and guarded selection. Shared retention remains unfinished; independent
scalar backfill is described below.

## Source-update checkpoint

`UpdateSpec` binds a selected base, typed replacement rows and optional deletion
keys. A key replaces all matching old rows; composite keys use null-safe equality.
Overlap refuses. The application prepares distinct keys once, shares unaffected
native files, and sends kept/removed rows from each affected file to bounded
writers. Added rows share their files with the selected source table. Stable
native field IDs are preserved, including nested values. No schema change is
accepted through this operation.

The common phase path retains admission, processing, validation and readback.
Every phase and final selection checks the captured base. Competing attempts of
the same operation reconcile its durable result. Changes bind the base manifest,
exact before/after metadata, key IDs, typed removed/added tables and row counts.
Creation checks the change-table shape and count arithmetic. Explicit deep
verification checks removed-row membership and exact multiset reconstruction.
Fixtures additionally compare the applied source values against request semantics.

See [update tests](../tests/updates.rs), the independent
[consistency review](reviews/updates-consistency.md) and
[resource review](reviews/updates-resources.md). The tests include failure while
paired writers are active and resume without the original input files. Source
updates now have actual process-termination cases at acknowledged handoffs, as
described below. The full Q1–Q8 matrix remains open.

Physical file reuse is asserted, but end-to-end update performance is unqualified.
Discovery still reads source files to find affected keys. Native pin creation,
validation and readback still hash/read full result inventories and retained
inputs. Write counters exclude metadata and verification I/O. File-count/history
scaling and complete-path performance measurements remain required; no speedup is
claimed for this checkpoint.

## Native query-reader checkpoint

Full comparisons now use [the shared native-reader adapter](../src/query.rs)
through maintained DataFusion streaming interfaces. The former Iceberg/DataFusion
provider ignored the configured execution context when opening its native scan.
The adapter reuses the existing serial reader, byte admission and batch-row limit,
and preserves native capacity refusal codes through DataFusion context wrappers.
The unused provider dependency is removed; DataFusion's prior default feature set
is now enabled directly rather than through dependency feature unification.

Targeted tests verify live-stream admission, competing-reader refusal, release on
drop/end/error, configured batch rows, duplicate/null values, retained selection,
filters and empty schemas. See the [consistency review](reviews/query-reader-consistency.md),
[resource review](reviews/query-reader-resources.md) and [gate output](reviews/query-reader-check.log).
This closes a reader-control gap. It establishes neither a throughput improvement
nor a whole-process memory ceiling. Query filters and column selection are applied
above the native stream. The later pinned-schema reader checkpoint qualifies a limited set of native
schema changes; public lifecycle schema evolution remains unfinished.

## Source occurrence checkpoint

`storage::read_occurrences` adds an exact native file path and zero-based physical
row position before relational processing. Consumers bind that tuple to the
verified immutable objects in their source pin. Complete coverage requires
successful consumption through the end of the stream. These locations do not
promise stable logical identity after rewriting or compaction.

The pinned native reader declares `_pos` but fails to read it; the original
[capability failure](reviews/native-position-probe.log) is retained. The adapter
uses the maintained native whole-file reader, visits every live file exactly
once, and checks every decoded row count. Partial, filtered, delete-bearing,
missing and repeated tasks refuse. Reserved names refuse. The later pinned-schema reader checkpoint qualifies
limited top-level schema differences while retaining occurrence correspondence.

An independent Parquet reader confirms file-relative correspondence across row
groups and batch sizes, including duplicate/null values and byte-identical files
at different paths. Tests cover malformed tasks, incorrect counts, empty input,
oversized batches and reader admission release. See the
[consistency review](reviews/occurrences-consistency.md),
[resource review](reviews/occurrences-resources.md) and
[check output](reviews/occurrences-check.log).

This supplies the source locations used by the backfill checkpoint below. Durable
logical occurrence identity and compaction are still unfinished. Native manifest
planning may continue briefly after cancellation;
wrapper permit tests do not establish upstream task quiescence or aggregate RSS.
No throughput improvement is claimed.

## Independent field-group checkpoint

`BackfillSpec` binds an exact selected source, group definition and scalar field
expressions. Logical field IDs map explicitly to the native IDs assigned by
Iceberg. The native table schema and mapping are independently checked. Expressions
must be immutable and row-local; nested computed outputs are not yet supported.

The engine looks up completed work before opening source payloads. Missing work
reads one verified source file through the native occurrence adapter and evaluates
maintained DataFusion expressions on Arrow batches. Each completion retains the
exact source object, definition, output schema, output objects and native Avro
file descriptors. Acknowledgments are bounded bundles; aggregate descriptor
assembly and final combined batches have explicit byte limits. The engine creates
one final group table from retained outputs. It does not create a cumulative group
snapshot or copy the entire source pin for each input file.

Validation checks every file/row location for complete, unique coverage. Null and
empty values remain successful outputs; failed files remain distinct from pending
files. Validation and independent readback are durable handoffs. Resumption checks
that retained objects are still present before adopting completed work. Fixture
reconstruction separately checks computed values. Malformed native group fixtures
exercise duplicates, gaps, unknown files, invalid positions and altered field maps.

Selection checks current eligibility, the exact source and its admission boundary,
and the expected target group. Backfill does not advance source admission. A newer
source blocks selection while preserving completed file work; a new request can
reuse exact unchanged source objects. Compatible sibling groups merge into the
latest selection and receive a fresh independent readback. A competing replacement
of the same group refuses its stale target. Original operation retries still return
their original recorded result.

The later coordinated-refresh checkpoint below permits source updates after group
selection. The full-rebuild checkpoint below adds source requalification after
invalidating an enriched selection; historical reads continue to work. Reuse currently depends on
the complete source schema, not only referenced columns. Physical source locations
do not supply logical identities across compaction. The current release format is
described below; no migration of older development outputs is supplied.

See [backfill tests](../tests/backfill.rs), the
[consistency review](reviews/backfill-consistency.md),
[resource review](reviews/backfill-resources.md) and
[gate output](reviews/backfill-check.log). A default-stack test failure is retained
in [the original log](reviews/backfill-check-failed-stack.log); placing the large
native preparation future on the heap fixes the overflow without raising stack
limits. Tests cover reopen/resume, concurrent attempts, independent groups, stale
targets, missing retained objects, file failures and combined-read capacity.

This is an R3 implementation slice, not completion of R3 or Q2. Complete release
verification still reads whole retained inputs and inventories. Native allocations,
arbitrary in-flight crash behavior and complete-path scaling remain unqualified; no
throughput improvement or whole-process memory ceiling is claimed.

## Process recovery checkpoint

The shared test harness terminates the actual CLI with `SIGKILL` after an
acknowledged handoff, removes external input files and resumes through a new CLI
process. Source builds and updates cover admission, processing, validation,
readback and selection. Scalar backfills cover completed file work, assembled
groups, validation, readback and selection. Tests verify values against independent
Rust reconstruction, retained source/change/group identities, historical reads,
and original-result reconciliation after a lost selection response.

Test-only work-entry observations check that resume executes exactly the missing
phases. They do not infer reuse merely from unchanged completion records. The
file-completion fixture explicitly proves all source files were acknowledged
before termination. Both handoff and resume waits are bounded; timeout terminates
and reaps the fixture worker. A shared harness replaces the build-only subprocess
code without adding a production scheduler or recovery store.

See [the semi-formal review](reviews/process-recovery-review.md) and
[gate output](reviews/process-recovery-check.log). These tests establish recovery
from worker loss at the named acknowledged boundaries. They do not establish
power-loss durability, arbitrary mid-write or catalog-commit failures, remote
recovery, or the full Q1–Q8 acceptance matrix.

## Coordinated scalar-refresh checkpoint

`update` now prepares its source changes and refreshes every group selected by its
exact base. The same scalar preparation helper serves standalone backfill and
coordinated updates. An unchanged immutable source file reuses its prior computation;
a rewritten file receives complete new scalar output. Removed source files supply
no rows to the new group. The old complete selection remains readable until one
guarded lifecycle commit selects the new source and all groups together.

Applied source changes remain in `ChangePin`; per-value derived changes and broader
history composition remain unfinished. Complete source processing, each group's
files/assembly/validation, and final readback remain separately recoverable. Planning
reports whether group preparation remains. Routine refresh can select its complete
captured source while newer work is admitted; strict backfill still refuses when
its source admission boundary advances. Both paths retain completed work on conflict.

`GroupDefinition` separates material scalar logic from the operation establishing
complete coverage. Each group retains that actual request and exact source binding;
reused files retain their original object identities. Release format 4 adds the
exact composition-parent manifest. Independent verification checks immediate parent
membership, recipes, input references, source boundary and inherited bindings/table
pins. It does not walk the entire history or reconstruct an inherited update's
historical applied-write proof; that R4 lineage work remains open. The verifier
retains one already-checked base manifest across groups sharing it, avoiding repeated
reads of the common update base. Aggregate release metadata remains bounded.

No-op detection uses the closed writers' actual added/removed row counts. When both
are zero, the exact source pin and prepared group tables remain unchanged. Tests
assert those identities and observe no scalar-file evaluation. This removes native
candidate append/pin work for that case; full source discovery and required release
verification remain, so no end-to-end speedup is claimed. The original failing
identity assertion is retained in [the no-op log](reviews/refresh-noop-failed.log).

An invalidated base source refuses before admission. Recomputing its scalar fields
does not requalify the original shaping query. The later full-rebuild checkpoint
adds that path; later related-refresh checkpoints add joins and summaries. Nested
computed values and complete cutover under continuous ingestion remain unfinished. Material-identical retries may supply
new input locators; release history preserves the original admitted request and
reuses completed readback.

See [refresh tests](../tests/refresh.rs), the
[consistency review](reviews/refresh-consistency.md),
[resource review](reviews/refresh-resources.md) and
[gate output](reviews/refresh-check.log). This is a bounded R3/R5 slice, not full
Q2 or Q5 qualification and not the large Comments performance gate.

## Full source-rebuild checkpoint

An optional exact `RunSpec.base` selects the group definitions to preserve during
a complete source rebuild. The existing plan/run/resume services prepare the new
source and every scalar group through the shared preparation path, verify them,
then select one complete release. No additional command, dependency, scheduler or
rebuild service is introduced. An unbased build still refuses to replace selected
groups; an explicit rebuild refuses missing source fields or incompatible expressions.

Full rebuilds accept the complete replacement input. The new release retains that
input and an exact composition parent; historical input evidence remains with old
releases. Independent verification checks that parent, exact group definitions,
fresh operation/source bindings, complete occurrence coverage, advancing source
boundary and nonregressing eligibility. A changed definition requires increased
eligibility. After invalidation, rebuilding recomputes the source and groups under
the new qualification before incremental updates or further backfills can continue.

Explicit rebuilds fence both the selected base and the current source admission
boundary. Later ingestion prevents a stale cutover. Operation identity includes
the base, while source computation reuse depends on input bytes, query, definition,
processor and eligibility. A newly based request can therefore reuse identical
source work and prepared scalar groups. Qualified completed work retains its
original provenance even if eligibility or selection changes before acknowledgment;
the current execution epoch still fences recording by obsolete actors. This does
not qualify restore-time storage fencing, which remains R6 work.

Tests compare full values, duplicate counts and null/empty distinctions against
independent Rust reconstruction. They cover changed shaping/definition, following
updates and backfills, malformed release claims, retries, stale admission, failed
groups and real process loss after source, partial group and release handoffs.
The existing shared fixture and scalar preparation helpers avoid parallel
implementations. This establishes reuse and recovery behavior, not throughput.
Broader schema evolution, continuous-ingestion catch-up, related-input dependencies,
destructive maintenance, provider qualification and the full performance gate remain
open. See [rebuild tests](../tests/rebuild.rs), the
[in-flight completion race](../tests/rebuild_completion.rs),
[consistency review](reviews/rebuild-consistency.md),
[resource review](reviews/rebuild-resources.md) and
[full gate output](reviews/rebuild-check.log).

The first regression run exposed transient `workspace_busy` failures during
fixture close/reopen; [its output is retained](reviews/rebuild-regressions-failed.log).
A deterministic duplicated-descriptor test reproduced an OS-lock lifetime gap.
Workspace ownership now explicitly unlocks before closing its descriptor. The
full gate passes with that fix. Descriptor inheritance is a plausible explanation
for the transient failures, not a traced cause of that particular run. See the
[lock review and failed regression](reviews/workspace-release.md).

## Accepted-history checkpoint

Successful selection now commits a `Succession` row alongside the result and
authority. Its predecessor is the actual selected version under the same guard,
including when an independent group merges with a sibling selected after its
request was captured. Admission order and composition parents do not determine
accepted order. Retrying a completed operation leaves the recorded link unchanged.

`prove_succession`, CLI `check-succession` and HTTP `POST /succession` inspect one
captured lifecycle snapshot. The traversal follows the observed head through the
target to the prior version, requiring exact manifest identities, matching native
commit revisions for each result/link pair, and strictly decreasing predecessor
revisions. The authority retains its exact selection revision across later
admissions and invalidations. Both proof and selection require the head link to
match that revision and its recorded source boundary and eligibility. A rewritten
head pair or an authority predeclaring a future commit therefore refuses. Both
endpoints must belong to that selected chain, even when equal.
Missing, malformed, backward, rebound or orphaned history refuses. Proofs report
selection counts, not elapsed time or completeness of external acquisition.

The proof reads no payloads and does not depend on optional change tables. It is
an ordering prerequisite for related-input refresh, not an availability check or
a complete change-history certificate. Existing experimental workspaces without
these records refuse; ordering is never inferred from operation names or source
admission numbers. Payload verification, retention and restore remain separate.

Traversal retains the existing immutable row cache and its memory reservation
through cooperative yields. A reviewer identified that reentering the single cache
for every link could replay the entire lifecycle after unrelated dataset activity.
The corrected path uses a retained handle without adding another cache or index.
A regression removes the old native directory after cache replacement and checks
both readable retained rows and reservation release. Serialized-byte and link
bounds limit history traversal; full cold replay still grows with retained history.

See [succession tests](../tests/succession.rs), the
[consistency review](reviews/succession-consistency.md),
[resource review](reviews/succession-resources.md), and
[gate output](reviews/succession-check.log). Related-generation declarations are
described below, followed by joins, guarded output selection and summaries.

The first full gate stopped when a recovery fixture inherited the production
32 GiB scratch profile while available disk approached that size. The
[failed output is retained](reviews/succession-disk-failed.log). The shared
process-kill harness now writes an explicit small-fixture resource profile and
passes it to both the interrupted worker and resume. Production resource limits
are unchanged; these fixtures do not qualify the production performance target.

## HTTP bulk-read checkpoint

Exact-version routes stream a native field group or the combined source/scalar
view as Arrow IPC. The shared group reader supplies both HTTP and catalog-free
CLI reads, removing the CLI's separate verification/reader setup. The catalog
resolver now checks that the returned dataset and both version identities match
the requested path and describe a verified result; another valid release cannot
satisfy a rebound catalog key. Response headers identify the captured version and
manifest digest. No live-head lookup changes a read midway through transmission.

The maintained Arrow stream writer emits the schema, successive batches and a
successful end marker only after source exhaustion. Each body poll requests at
most one source batch. There is no application producer queue or detached encoder.
The capped output sink reserves capacity before growth, and each outgoing
`Bytes` owner retains its reservation until its last clone drops. Cancellation
drops the native stream and encoder; the response retains local workspace ownership
while in flight. Engine-native cancellation and network buffering outside this
adapter remain subject to their existing qualification limits.

The codec rejects top-level and nested Arrow dictionary schemas. Review found
that the native writer can retain old dictionary buffers across batches, which
would require additional accounting beyond this implementation's fixed encoder
admission. The maintained schema traversal detects those types before streaming;
each actual batch must also match the declared schema. Ordinary native Iceberg
output remains supported. Arrow constructs temporary encoded data before the sink
checks its wire size. These reservations are admission controls, not an established
whole-process memory ceiling or hard bound on upstream allocations.

The response starts only after full retained-release verification. Streaming
removes whole-result transport buffering; it does not make verification or time
to first byte independent of population. Initial failures return JSON refusals.
After headers, source or encoding failures abort the body without a successful
end marker. Consumers must require successful HTTP completion; a parser accepting
a truncated Arrow prefix is insufficient. Empty results still carry their schema.

Tests exercise exact historical and computed-group values, duplicates/nulls,
empty schemas, catalog-free CLI reading, rebound identities, demand-driven source
polling, canceled responses, cloned-byte reservation custody and failed bodies.
The [initial fixture failure](reviews/http-read-first-failed.log) assumed a 64-bit
length without declaring that result type; the fixture now explicitly casts it.
See [HTTP tests](../tests/http_read.rs), [encoder tests](../src/http/ipc.rs), the
[consistency review](reviews/http-read-consistency.md),
[resource review](reviews/http-read-resources.md) and
[gate output](reviews/http-read-check.log). Tests use the Axum router/body and
native readers; real-network transport performance and the Comments gate remain open.

## Related-input generation checkpoint

Source manifests retain a producer-owned `SourceRelationship`. Omission inherits
a specified base; new unbased sources default to Independent. Rebuilding a coupled
source or changing a selected relationship requires the exact selected base.
Updates and backfills preserve the declaration. Independent release verification
checks that the declaration agrees with the request and inherited parent.
The greenfield manifest/processor format advances to 5; earlier experimental
outputs need rebuilding rather than a compatibility layer.

`seal_generation` commits exact accepted versions under one family/generation.
The first seal also fixes the family's member dataset set in the same commit;
later seals cannot silently drop a member. New membership requires a new family.
Identical retries reconcile the original before opening manifests or payloads,
including after source invalidation. Fresh sealing and capture require current
producer eligibility. Source and family locks are acquired in one sorted distinct
set; this is a local ownership guarantee, not a qualified multi-host transaction.

`capture_inputs` returns exact version references, family membership and required
seals. Every consumed member intersecting a seal must match it, even when an older
manifest declared itself independent or belonged to another family. A subset is
allowed; additional unrelated independent sources remain independent. Captured
coverage can become stale afterward and does not itself select a derived result.
The CLI and HTTP invoke these shared operations. Catalog-free `verify-inputs`
hashes the captured manifests and applies the same relationship rules; it does
not verify payloads, current eligibility, acquisition completeness or authorship
of user-supplied coverage metadata.

Backfill and updates create new version identities, even when source bytes match.
They cannot replace a member of a sealed generation. A based rebuild can associate
unchanged qualified source/scalar work with a new generation, followed by sealing
the final exact versions. Tests assert the same source table and scalar Parquet
objects survive that association change. No timing improvement is claimed.

Review caught a shrinking-family consistency gap and an unbuffered manifest read,
then resource custody and size-bound issues. The corrected reader admits a fixed
buffer, checks actual size, reads the declared bytes plus an overflow probe, and
hashes/parses those same bytes. The blocking worker retains both byte and metadata
reservations after caller cancellation. Metadata charges are cumulative across
the input vector and seals. Existing cold lifecycle replay still grows with
history; these controls do not establish a whole-process memory ceiling.

See [generation tests](../tests/input_generations.rs), the cancellation/lock cases
in [the input module](../src/engine/inputs.rs),
[consistency review](reviews/input-generations-consistency.md),
[resource review](reviews/input-generations-resources.md), and
[gate output](reviews/input-generations-check.log). This implements an R5/Q5
prerequisite. The following checkpoints add native joins, contributor relations,
captured/latest output guards and incremental discovery. Full Q5 publication remains
unfinished. Cleanup stays
disabled; retention must account for seals and captured dependencies before it
can retire their objects. No remote or Comments performance claim follows.


## Native join refresh checkpoint

`RefreshSpec` consumes exact left/right native source versions with explicit typed
equality keys, null matching, inner/left/full membership, projected fields and
partner cardinality. Processing uses the shared native occurrence reader and
DataFusion; a semi join checks declared cardinality before writing a potentially
multiplicative result. The full source result retains contributor positions, and a
separate native evidence table retains their exact multiplicities. Combined reads
hide these internal fields; source and evidence readers remain available through
Rust, CLI and HTTP. Format 6 adds the related binding and contributor relation.

Every expensive phase retains its result separately. Final selection takes the
sorted output, source and family locks; checks exact output base, definition,
eligibility, seals and equal/forward accepted input succession; then commits the
release, succession and observed input progress together. Captured mode permits
newer producer heads and reports lag. Latest additionally fences immediate heads
for that refresh operation. Later backfill preserves exact related bindings and
checks current dependencies under Captured semantics. It does not inherit a
permanent Latest promise. A no-op refresh advances the source boundary and fences
an older backfill even when its source table is reused.

Independent readback uses an iterative, bounded semantic dependency graph. Exact
identity conflicts and cycles refuse; shared dependencies are verified once per
request. Composition history retains its existing shallow checks. Verification
compares complete typed rows, including contributor positions, using signed grouped
counts; a second comparison checks the evidence relation. Cached readback checks
the dependency closure's object availability. Final selection retains that same
bounded graph while checking ancestor eligibility, so invalidating an indirect
source also fences new derived selection. Offline verification checks retained
semantics and relationship declarations, not present eligibility, catalog acceptance
or current heads.

The implementation reuses the existing phase, selection, writer, native reader,
backfill and HTTP stream services. The DataFusion runtime moved into the shared
Budget so catalog-free relational verification uses the same finite pools. Native
probes establish shared memory admission and normal spill-file accounting/custody.
They also reproduce a DataFusion 53.1 quota-overrun bug: the global disk charge is
updated before the per-file charge, so dropping a failed spill leaves a phantom
charge. Reopening the runtime restores capacity. Automatic in-process recovery and
a hard instantaneous scratch ceiling remain unqualified; no custom spill manager
was introduced to mask that dependency gap.

Review corrections include parenthesized composite null predicates, reserved
verification aliases, symmetric offline parent rules, early cardinality refusal,
transitive availability/eligibility and shared runtime ownership. Blocking object
checks now share one helper and retain their copied inventory's admission until
the worker exits, including after cancellation. A controlled queue/cancel test
checks both availability and hash-verification workers.

The initial test and later rebuild regressions hit default-stack overflows.
Boxing the optional related binding keeps it out of ordinary pins' inline layout;
the native [before](reviews/native-refresh-layout-before.log) and
[after](reviews/native-refresh-layout-after.log) probe measured `DatasetPin` shrinking
from 1,848 to 1,160 bytes and `Authority` from 3,872 to 2,496 bytes on this target.
JSON shape stays unchanged. Large preparation, verification and selection futures
also use heap storage at application boundaries. See the retained
[initial failure](reviews/native-refresh-first-failed.log),
[rebuild regression](reviews/native-refresh-regressions-failed.log),
[catalog-race regression](reviews/native-refresh-race-stack-failed.log),
[join fixtures](../tests/related_refresh.rs),
[consistency review](reviews/native-refresh-consistency.md),
[resource review](reviews/native-refresh-resources.md), and
[gate output](reviews/native-refresh-check.log). Fixtures include actual CLI
process termination after each acknowledged refresh phase and assertions that
resume runs only missing work. The direct Rust matching oracle checks projected
values and exact pairs independently of the generated SQL.

This full-join reference also qualifies the incremental checkpoint below.
The summary checkpoint below adds aggregation. Computed input groups, general
evidence-only changes,
logical identity across compaction, full maintenance/restore and remote publication
remain open. Deliberate many-to-many output can still exceed local storage; there is
no output-size bound. Verification scans full inputs/results and may execute the
join repeatedly across required phases. No timing gain or 10M acceptance result is
claimed. Cleanup remains disabled and must preserve these cross-dataset references.


## Incremental equality-join checkpoint

`RefreshMode::Incremental` keeps the same lifecycle services and adds one explicit
work choice. It requires an exact selected related base and unchanged join recipe,
producer roles, native source schemas and output qualification. The offline reader
checks the same provenance rules, including equality of the composition parent and
change base manifest. Unsupported changes require an explicit full refresh.

Changed-file discovery captures each old/new native inventory once and streams
keys from removed and added files. It materializes the union of those keys, expands
them across both old and new inputs, and prepares old output contributor tuples
once. The shared replacement writer then shares unaffected output files and emits
the actual removed/added rows while computing the scoped join once. Evidence uses
the same replacement writer and applied tuples. New source versions with identical
files retain exact output/evidence pins and empty changes while advancing coverage.

This deliberately treats rewritten files as changed occurrences. It has no durable
index or general incremental SQL compiler. Discovery and verification still scan
broadly; file sharing proves fewer rewrites in the fixtures, not delta-proportional
elapsed time. Counters cover direct changed-file extraction and replacement writer
work; they omit scoped relational scans, tuple discovery, cardinality checks,
metadata and independent verification. They are not total I/O measurements.

The shared change reader now verifies removed-row membership and the duplicate-aware
equation `after = before - removed + added`. It reads the prior source shallowly,
without recursively replaying historical deltas. Preparation checks retained base
manifests and old source bytes without reconstructing the old join. Final independent
verification still reconstructs the complete target join.

The new source-intent oracle exposed a pinned DataFusion 53.1 defect: dynamic join
filters use ordinary min/max and membership predicates for null-safe joins, which
can discard null matches during Parquet reading. The timing-dependent failure also
left stale right-only rows in a derived result; verification refused selection.
The shared query configuration disables only join dynamic-filter pushdown. Other
pruning remains enabled. Re-enabling this optimization requires an upstream fix
and qualification; its performance cost has not been measured. See the retained
[source oracle failure](reviews/incremental-refresh-source-oracle.log) and
[tuple diagnostic](reviews/incremental-refresh-empty-side-diagnostic.log).

[Incremental fixtures](../tests/related_refresh/incremental.rs) compare source-update
intent, joined values and contributor pairs against direct Rust reconstruction.
They exercise first/last partners, simultaneous producer changes, moved keys,
duplicates, partial nulls, empty inputs, exact no-op adoption and unchanged-file
bytes/modification times. The [computed-group fixture](reviews/incremental-refresh-computed-groups.log)
also checks that selected scalar groups preserve unchanged files and exact no-op
pins across incremental joins. Real killed workers resume processing/evidence/readback
handoffs; rebased work cannot reuse a prior base's delta. Rehashed forgeries test
balanced foreign removals, unsupported incremental provenance and rebound manifests.
Disk refusal preserves admission for a retry under a smaller scratch profile.

See the [consistency review](reviews/incremental-refresh-consistency.md),
[resource review](reviews/incremental-refresh-resources.md) and
[gate output](reviews/incremental-refresh-check.log). The full R1–R7 lifecycle,
10M Comments gate, maintenance/restore, provider publication and Dagster remain open.


## Grouped and global summary checkpoint

`RefreshTransform` distinguishes equality joins from aggregation while retaining one
refresh request, lifecycle and transport path. The manifest/processor format is now
8; earlier greenfield artifacts require rebuilding. Summary inputs name one exact
native source group, including a joined source. Group keys support Boolean, Int32,
Int64 and Utf8. Null keys group together. Fixed-state functions provide occurrence
count, non-null count, and signed Int32/Int64 sum/min/max.

DataFusion 53.1 SUM uses wrapping addition even for Decimal128. This implementation
casts signed operands to Decimal128(38,0) before summing and limits verified input
rows to `i64::MAX`. Every partial sum is therefore below decimal precision 38 in
magnitude. Global empty input has one zero-count/null-measure result; grouped empty
input has no results. Floats and variable-width min/max remain unqualified.

Incremental summaries reuse changed-file discovery and the existing replacement
writer. They replace every complete affected group, even if its values remain
equal, then replace contributor evidence using both sides of the applied change.
The evidence table stores group keys and exact input occurrences, never growing
arrays inside a row. For global summaries, file membership determines scope without
payload key extraction; unchanged input does not fabricate an empty-group replacement.
New coverage with unchanged files retains exact source/evidence pins. Selected
scalar groups reuse unchanged source-file computations.

Independent verification reconstructs complete typed values and the exact
contributor multiset from pinned inputs. A summary over a join retains its ancestor
join verification cost. The catalog-free fixture resolves summary contributors to
joined occurrences and then original input tuples; there is no general lineage
traversal API yet. Count over a join includes fanout, not distinct source comments.

Contributor replacement streams once, but its removal/addition key view can be read
again during the replacement semi join. These are summary-change rows. Input reads,
independent verification, metadata and other relational scans still exceed the
partial writer counters. No delta-proportional latency or complete-path performance
claim follows from file reuse. The temporary discovery inventory is released before
replacement to avoid retaining duplicate metadata reservations.

See [summary fixtures](../tests/related_refresh/aggregation.rs),
[consistency review](reviews/summary-consistency.md),
[resource review](reviews/summary-resources.md), and
[gate output](reviews/summary-check.log). The initial module-path failure and default
stack overflow are retained with the qualification logs. Join-specific preparation now lives outside the shared incremental dispatcher,
removing its stack cost from summaries. Transform futures use heap storage like
existing native refresh boundaries; tests keep the default stack.
The full lifecycle, maintenance/restore, real-provider publication, Dagster and
10M Comments gate remain open.

## Pinned-schema reader checkpoint

All shared native reads now select the current schema from the exact retained
metadata, including ordinary batches, occurrence reads and selected-file reads.
A native regression demonstrated that Iceberg 0.10.1's name-only transformation
can relabel equal-typed columns after a reorder without moving their values.
The adapter requests Iceberg's transient `_file` column, which forces its
field-ID-aware transformation, validates that column's ID and type, and removes
it before application processing. It uses the maintained reader and shares the
original value buffers; there is no custom decoder or durable schema index.

The adapter qualifies top-level rename, reorder, removal and nullable primitive
addition. Type, requiredness, default interpretation and nested structural
changes refuse. The native metadata-fork probe preserves original file bytes,
field IDs and old reads, then appends new rows with explicit null, zero and empty
values. Other probes cover same-name replacement with a new ID, all selected
fields absent, equal-typed reorder through DataFusion, occurrence correspondence,
selected-file reads, malformed virtual columns and transient batch accounting.

The transient native column participates in the existing byte check. Native
batch rows are limited to `i32::MAX`, matching its run-end representation. When
all selected fields are absent from a physical file, the maintained reader still
decodes all physical columns before producing the new values. The output check
does not bound that temporary decoding memory or establish column pruning.
No performance or whole-process memory result is claimed.

This is a reader prerequisite for R3. The following checkpoint adds ID-preserving
replacement candidates. The scalar binding checkpoint below adds ID-bound computed
dependencies. Public schema operations, durable absence semantics and guarded
schema cutover remain unfinished. Native
metadata changes alone do not establish that lifecycle behavior. See the
implementation reviews and raw qualification logs under [reviews](reviews/).

## Schema-preserving writer checkpoint

Replacement candidates and their removed/added change tables now retain the exact
native schema, including sparse and nested field IDs, schema history and the highest
allocated field ID. Dropping a field cannot make its ID available again. Candidates
receive new table identities and protected output directories; inherited snapshots,
references and statistics are cleared. Native metadata-log entries remain because
the maintained builder has no removal operation. They do not select candidate
results or add snapshots to its read dependencies.

The replacement writer consumes one checked file inventory. Discovery reads only
the requested key columns; affected files then use the same native adapter to read
complete values. Unchanged file descriptors and bytes are shared. These value-only
reads avoid occurrence-locator allocation and accept ordinary source fields named
like internal locator columns. The native all-requested-fields-absent fallback
described above still applies. Verification and hashing remain broader than the
changed rows, so this is not a claim of update-size-proportional latency.
The selected-file provider does not preserve the previous raw Parquet provider's
predicate/statistics pushdown. Column skipping is verified; the complete-path
performance tradeoff has not been measured. Additional provider machinery should
follow a measured need.

Candidate metadata encoding stops at the declared byte limit before creating a
metadata object. Admission spans preparation, durable writing and native catalog
registration; a canceled blocking worker retains its allowance until it exits.
These checks bound application admission and encoded output, not every allocation
inside native metadata cloning or parsing.

Fixtures compare exact values and change membership against independent Rust
expectations after rename/reorder, same-name replacement with a new ID, null keys,
empty results and no-op updates. They check stable nested IDs, allocation beyond
retired IDs, unchanged file bytes and modification times, key-only reads with a
corrupted unselected payload, reader cancellation and metadata capacity refusal.
The writer remains an R3 prerequisite; public schema evolution and its lifecycle
cutover are still open. See the [consistency review](reviews/schema-write-consistency.md),
[resource review](reviews/schema-write-resources.md) and
[qualification output](reviews/schema-write-check.log). The full check exposed a
paired-writer fixture reaching a later readback limit; its replacement uses an
oversized affected value under the same allowance. All earlier suites passed, and
the corrected updates suite, formatting, Clippy and doc tests passed afterward.

## Scalar input-binding checkpoint

Computed groups now retain the native field IDs selected by their original SQL
input names. Renaming or reordering a consumed source field preserves its meaning;
reusing the old name for a different ID does not redirect an inherited expression.
Freshly authored SQL resolves against the current names. Full source rebuilds
explicitly map prior IDs through the prior current names into the new schema;
missing names refuse. This correspondence does not yet preserve global source
IDs across full rebuilds.

Per-file reuse depends on exact source bytes, the expression and output definition,
resolved input IDs, and consumed native field types, requiredness and defaults.
Unrelated fields, root display names and ordinary documentation changes no longer
invalidate those computations. Expressions using DataFusion's `arrow_metadata`
also retain documentation as a material dependency. Nested schema details remain
conservative dependencies. Preparation keys additionally bind the exact source
metadata and resolved inputs, preventing different interpretations of the same SQL
from sharing a prepared group. Output-field presentation changes and equivalent SQL
rewrites do not yet share computation.

Independent verification reconstructs scalar values from the exact source and
compares them by physical occurrence with null-safe equality. It also proves each
binding through actual owning selections to the original authored backfill.
Rehashed intermediate records cannot switch input fields or invent a different
operation kind. Cached readback still requires the binding manifests and origin
schemas. Release format 9 records the binding; earlier experiment outputs have no
migration path.

One request-local cache shares exact ancestor manifests across groups, enforces a
combined serialized-byte limit, rejects conflicting references, and releases its
admission when the request ends. Native schema metadata still uses the existing
`open_pin` path and can be reread for each group/history step outside that manifest
allowance. This is not a bound on total ancestry I/O or process memory. The new value
check reads complete current source/group values and joins them; computation reuse
does not eliminate that verification cost. No end-to-end speed claim is made.

Fixtures establish actual native file-completion reuse after rename/reorder,
different results for newly authored same-name SQL, full rebuild correspondence,
metadata-dependent expressions, opposite Boolean errors, redirected history and
missing dependencies during cached resume. The full repository gate passed. A
subsequent test-only cache/admission probe was checked with formatting, all-target
Clippy and the library suite. See the [consistency review](reviews/scalar-binding-consistency.md),
[resource review](reviews/scalar-binding-resources.md),
[full gate](reviews/scalar-binding-check.log) and
[final library gate](reviews/scalar-binding-final-check.log).

The following checkpoint adds public root schema edits. Durable absence/default
interpretation, continuous-ingestion catch-up and the full Comments performance
gate remain open.

## Public schema-operation checkpoint

`SchemaSpec` selects existing source root IDs and their names in the desired order.
Omitted fields disappear from the new view and remain in retained old versions.
The operation refuses missing IDs, consumed-field removal, computed-name collisions,
reserved occurrence names and invalid writer-definition changes before admission.
New schema admission also refuses while unresolved source work remains beyond the
selected boundary. Completing that input or explicitly abandoning every pending
admission permits a fresh schema request.
It currently supports source datasets, including their selected scalar groups;
related join/summary outputs need additional contributor/schema mapping.

The existing run service handles admission, protected preparation, validation,
group catch-up, readback and selection. CLI `plan-schema`/`schema` and HTTP
`/schemas/plan`/`schemas/run` call those same services. The exact base manifest,
active writer definition and source admission boundary guard promotion. One native
lifecycle commit selects the new schema, result and writer definition. Old workers
refuse after cutover. Later input admission prevents stale cutover; that input and
completed schema phases remain retained for explicit recovery. This does not yet
implement continuous-ingestion catch-up or a bounded write fence.

Native metadata retains snapshots, field IDs, historical schemas and the allocation
high-water mark. A fresh candidate UUID/location isolates its metadata; source and
computed Parquet files keep their exact references, owners, bytes and modification
times. Retained SQL keeps its original input IDs; new Backfill and Update operations
use the selected names and writer definition. No separate schema registry, operation
journal or query framework was added.
The typed schema request and exact parent manifest describe this change; it does
not fabricate removed/added value rows for a presentation-only edit.

Independent verification reconstructs the permitted native metadata edit and uses
native equality to include private snapshot references and other native state.
Only the generated UUID/location and update timestamp may differ. The maintained
builder has no timestamp setter, so one bounded serialization roundtrip normalizes
that clock for comparison. Metadata comparison is admitted before allocating its
borrowed inventory maps; the blocking worker retains its reservation after caller
cancellation. This admission does not bound every allocation in native metadata
opening. Cached related readback also checks the schema input's original metadata,
even when that input has no computed groups.

The source writes are metadata-only. Pinning now preserves inherited digests;
creation uses routine checks and serialized readback. Explicit deep verification
retains complete value checks. Rename latency independent of population, total I/O
savings and whole-process memory bounds have not been measured. Native metadata
handles now share the maintained `Arc<TableMetadata>` before creating the one
candidate copy, avoiding redundant owned clones. A diagnostic debug-build probe
measured smaller schema-transition futures; it is not a process-memory result.

Full gates exposed stack overflows while parsing generated compound-key join SQL
in summary replacement and generated scalar comparison SQL in refresh. These
operations now use maintained DataFusion expressions with literal column names,
explicit source column order and the same null-safe comparisons. This removes
recursive parsing from file matching and scalar-value comparison, using one shared
qualified-column helper. The tests retain normal stack limits. Earlier unsuccessful
debugging attempts and both extracted failure stacks remain in the review evidence.

Fixtures cover exact old/new values, duplicates/nulls/empty sources, file sharing,
renamed computed inputs, hidden fields followed by new writes, unchanged allocation
history, CLI/HTTP retry identity, forged native properties/references/high-water,
definition and admission races (including earlier unresolved source input),
missing schema history and SIGKILL at durable handoffs. The full repository gate
passed with normal stack limits, including the final cutover guards, scalar-value
forgery cases and shared replacement paths. See the
[full gate](reviews/schema-operation-check.log),
[consistency review](reviews/schema-operation-consistency.md) and
[resource and recovery review](reviews/schema-operation-resources.md).

Format 10 adds schema requests and distinguishes expected from selected definitions.
Optional/default additions, durable absence interpretation, nested evolution,
global IDs across full rebuilds and the broader R3/R7 performance gates remain open.
# Retained whole-job implementation checkpoint (unqualified)

The native `managed-job` family now has source implementation for local file
custody, independently sealed SQL/component materializations, exports and typed
Arrow report completions, exact zero-counter acceptance, guarded selection and
historical reconciliation. The original complete prepare request, job and policy
bytes remain in native lifecycle custody. Material dependencies exclude caller
custody paths, policy and whole-job provenance; successor report-only changes can
resolve native material completions before opening caller files.

This is not a qualified runtime yet. The first type-check retained mechanical
digest/dispatch errors, now repaired. Experimental source05 passed three native
recovery/reuse/counter tests and the output-namespace schema-only case, including
the caller-alias invalidation negative. Earlier alias/dependency refusals remain
retained. Partial inspection now reports already sealed output/report facts and
the corresponding maintained partial `JobResult`; that follow-up still needs
focused proof and the complete repository gate. This initial family refuses raw native snapshot
selectors without owner custody, nonempty table operations, retained Substrait
artifacts and unsupported prerequisite profiles. Congress producer-interpretation
adoption, population prerequisites, remote custody and publisher intent remain
separate unfinished work. Ordinary `JobSpec::run` retains its bounded semantics.

//! Owner-side object qualification and legacy unavailability checks.
// Rust guideline compliant 2026-02-21

use super::*;
use crate::catalog::SnapshotRows;
use crate::engine::backfill::{
    FileCompletion, PreparedCompletion, ValidationCompletion,
    origins::{self, ScalarOrigins},
};
use std::path::Component;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct UnavailableObject {
    pub object: ObjectRef,
    pub intent: Id,
    pub revision: i64,
}

pub(super) fn binding_key(key: &str) -> String {
    format!(
        "reference-binding/{}",
        blake3::hash(key.as_bytes()).to_hex()
    )
}

pub(in crate::engine) fn unavailable_key(path: &str) -> String {
    format!(
        "object-unavailable/{}",
        blake3::hash(path.as_bytes()).to_hex()
    )
}

pub(in crate::engine) fn available(
    rows: &SnapshotRows,
    view: &View,
    object: &ObjectRef,
) -> Result<()> {
    if let Some((revision, _, unavailable)) =
        rows.get_record::<UnavailableObject>(&unavailable_key(&object.path))?
    {
        if revision <= 0
            || revision > view.revision
            || unavailable.revision != revision
            || unavailable.object.path != object.path
            || unavailable.object.owner != object.owner
        {
            return Err(invalid());
        }
        return Err(Error::refusal(
            "object_unavailable",
            "owner has reserved this object for removal",
        ));
    }
    Ok(())
}

impl Engine {
    /// Resolves an exact managed object from retained creation evidence only.
    pub(in crate::engine) async fn qualified_object(
        &self,
        owner: &Id,
        path: &str,
        digest: &str,
    ) -> Result<ObjectRef> {
        let lifecycle = &self.inner.lifecycle;
        let limit = lifecycle.budget.limits.max_metadata_bytes;
        inputs::metadata_size(&(owner, path, digest), limit)?;
        let _memory = lifecycle.budget.reserve(limit.saturating_mul(4))?;
        let view = lifecycle.open(owner).await?;
        let rows = lifecycle.rows(&view).await?;
        let mut found: Option<ObjectRef> = None;
        {
            let mut observe = |object: &ObjectRef| {
                if object.path == path {
                    if object.owner != *owner
                        || object.digest != digest
                        || found.as_ref().is_some_and(|previous| previous != object)
                    {
                        return Err(invalid());
                    }
                    if found.is_none() {
                        found = Some(object.clone());
                    }
                }
                Ok(())
            };
            visit_creation(&rows, &view, limit, &mut observe).await?;
        }
        if found.is_none() {
            visit_original_creation(&rows, &view, &lifecycle.budget, None, |object| {
                if object.path == path {
                    if object.owner != *owner
                        || object.digest != digest
                        || found.as_ref().is_some_and(|previous| previous != object)
                    {
                        return Err(invalid());
                    }
                    if found.is_none() {
                        found = Some(object.clone());
                    }
                }
                Ok(found.is_some())
            })
            .await?;
        }
        if found.is_none() && rows.contains_key("succession-checkpoint") {
            let mut observe = |object: &ObjectRef| {
                if object.path == path {
                    if object.owner != *owner
                        || object.digest != digest
                        || found.as_ref().is_some_and(|previous| previous != object)
                    {
                        return Err(invalid());
                    }
                    if found.is_none() {
                        found = Some(object.clone());
                    }
                }
                Ok(())
            };
            visit_checkpointed_ancestors(&rows, limit, &mut observe)?;
        }
        let object = found.ok_or_else(unqualified)?;
        super::inventory::validate_object(&object)?;
        self.check_object_owner(&rows, owner, &object)?;
        available(&rows, &view, &object)?;
        Ok(object)
    }

    pub(in crate::engine) fn check_object_owner(
        &self,
        rows: &SnapshotRows,
        owner: &Id,
        object: &ObjectRef,
    ) -> Result<()> {
        if object.owner != *owner
            || object.digest.len() != 64
            || !object.digest.bytes().all(|byte| byte.is_ascii_hexdigit())
        {
            return Err(invalid());
        }
        self.inner.objects.validate_retained_path(&object.path)?;
        let prefix = self.inner.retained.child(owner.as_str())?;
        let relative = prefix.relative(&object.path).ok_or_else(invalid)?;
        let mut components = Path::new(relative).components();
        let Some(Component::Normal(attempt)) = components.next() else {
            return Err(invalid());
        };
        let attempt = Id::new(attempt.to_str().ok_or_else(invalid)?)?;
        let remainder = components.collect::<Vec<_>>();
        if remainder.is_empty()
            || remainder
                .iter()
                .any(|part| !matches!(part, Component::Normal(_)))
        {
            return Err(invalid());
        }
        let (_, _, reservation) = rows
            .get_record::<Protection>(&format!("protection/{attempt}"))?
            .ok_or_else(invalid)?;
        if reservation.id != attempt || reservation.consumer != *owner {
            return Err(invalid());
        }
        let retained_prefix = prefix.child(attempt.as_str())?.protection_prefix()?;
        if reservation.paths.len() == 1 && reservation.paths[0] == retained_prefix {
            return Ok(());
        }
        if self.inner.retained.is_local() {
            return Err(invalid());
        }
        let operation = Id::new(
            reservation
                .purpose
                .strip_suffix("/export")
                .ok_or_else(invalid)?,
        )?;
        let completed = crate::engine::export::remote::completed_stage(
            rows,
            &operation,
            Some(&self.inner.lifecycle.budget),
        )?
        .ok_or_else(invalid)?;
        if completed.attempt != attempt
            || completed.remote != *object
            || reservation.paths != [completed.host_prefix, retained_prefix]
        {
            return Err(invalid());
        }
        Ok(())
    }
}

pub(super) async fn confirm_creation(
    rows: &SnapshotRows,
    view: &View,
    objects: &[ObjectRef],
    budget: &Budget,
) -> Result<()> {
    let limit = budget.limits.max_metadata_bytes;
    let expected: BTreeMap<_, _> = objects
        .iter()
        .map(|object| (object.path.as_str(), object))
        .collect();
    let mut missing: BTreeSet<_> = expected.keys().copied().collect();
    visit_creation(rows, view, limit, |object: &ObjectRef| -> Result<()> {
        if let Some(expected) = expected.get(object.path.as_str()) {
            if **expected != *object {
                return Err(invalid());
            }
            missing.remove(object.path.as_str());
        }
        Ok(())
    })
    .await?;
    if !missing.is_empty() {
        visit_original_creation(rows, view, budget, Some(&expected), |object| {
            if let Some(expected) = expected.get(object.path.as_str()) {
                if **expected != *object {
                    return Err(invalid());
                }
                missing.remove(object.path.as_str());
            }
            Ok(missing.is_empty())
        })
        .await?;
    }
    if !missing.is_empty() && rows.contains_key("succession-checkpoint") {
        visit_checkpointed_ancestors(rows, limit, |object: &ObjectRef| -> Result<()> {
            if let Some(expected) = expected.get(object.path.as_str()) {
                if **expected != *object {
                    return Err(invalid());
                }
                missing.remove(object.path.as_str());
            }
            Ok(())
        })?;
    }
    if !missing.is_empty() {
        return Err(unqualified());
    }
    Ok(())
}

async fn visit_original_creation(
    rows: &SnapshotRows,
    view: &View,
    budget: &Budget,
    preferred: Option<&BTreeMap<&str, &ObjectRef>>,
    mut observe: impl FnMut(&ObjectRef) -> Result<bool>,
) -> Result<()> {
    let limit = budget.limits.max_metadata_bytes;
    let _identities = budget.reserve(limit)?;
    let mut anchors: BTreeMap<String, ObjectRef> = BTreeMap::new();
    let mut identity_bytes = 0usize;
    for (key, revision, json) in rows.prefix("") {
        tokio::task::consume_budget().await;
        if !(key.starts_with("backfill-prepared/")
            || key.starts_with("backfill-validation/")
            || key.starts_with("result/")
            || key.starts_with("readback/")
            || key.starts_with("backfill-readback/")
            || key.starts_with("dependency-qualification/"))
        {
            continue;
        }
        if json.len() > limit {
            return Err(capacity());
        }
        if revision <= 0 || revision > view.revision {
            return Err(invalid());
        }
        let retained = if key.starts_with("dependency-qualification/") {
            let qualification: DependencyQualification = serde_json::from_str(json)?;
            crate::engine::corrections::validate_qualification(&qualification)?;
            if key != crate::engine::corrections::qualification_key(&qualification)?
                || crate::catalog::lifecycle_ident(&qualification.origins.owner).to_string()
                    != view.identifier().to_string()
            {
                return Err(invalid());
            }
            vec![qualification.origins]
        } else if key.starts_with("backfill-prepared/") {
            let phase: PreparedCompletion = serde_json::from_str(json)?;
            phase.origins.into_iter().collect::<Vec<_>>()
        } else if key.starts_with("backfill-validation/") {
            let phase: ValidationCompletion = serde_json::from_str(json)?;
            phase.origins.into_iter().collect::<Vec<_>>()
        } else {
            let release: ReleasePin = serde_json::from_str(json)?;
            release
                .dataset
                .computed
                .into_values()
                .flat_map(|group| {
                    group
                        .origins
                        .into_iter()
                        .chain(group.qualification.map(|proof| proof.origins))
                })
                .collect::<Vec<_>>()
        };
        for anchor in retained {
            if &crate::catalog::lifecycle_ident(&anchor.owner) != view.identifier() {
                continue;
            }
            super::inventory::validate_object(&anchor)?;
            if let Some(previous) = anchors.get(&anchor.path) {
                if previous != &anchor {
                    return Err(invalid());
                }
                continue;
            }
            match available(rows, view, &anchor) {
                Ok(()) => (),
                Err(error) if error.code() == "object_unavailable" => continue,
                Err(error) => return Err(error),
            }
            identity_bytes = identity_bytes.saturating_add(
                anchor
                    .path
                    .len()
                    .saturating_mul(2)
                    .saturating_add(anchor.owner.as_str().len())
                    .saturating_add(anchor.digest.len())
                    .saturating_add(256),
            );
            if identity_bytes > limit {
                return Err(capacity());
            }
            anchors.insert(anchor.path.clone(), anchor);
        }
    }
    let mut metadata_bytes = 0usize;
    for preferred_pass in [true, false] {
        for anchor in anchors.values().filter(|anchor| {
            preferred.is_some_and(|objects| objects.contains_key(anchor.path.as_str()))
                == preferred_pass
        }) {
            tokio::task::consume_budget().await;
            let size = usize::try_from(anchor.bytes).map_err(|_| capacity())?;
            if size > limit {
                return Err(capacity());
            }
            let memory = Arc::new(budget.reserve(size.saturating_mul(8).saturating_add(4096))?);
            let originals: ScalarOrigins =
                origins::read(anchor, budget, &mut metadata_bytes, &memory).await?;
            for file in &originals.files {
                let completion = &file.completion;
                if let Some(execution) = &completion.execution
                    && execution.declaration.owner == anchor.owner
                    && observe(&execution.declaration)?
                {
                    return Ok(());
                }
                if completion.descriptor.owner == anchor.owner && observe(&completion.descriptor)? {
                    return Ok(());
                }
                for output in &completion.outputs {
                    if output.owner == anchor.owner && observe(output)? {
                        return Ok(());
                    }
                }
            }
        }
    }
    Ok(())
}

async fn visit_creation(
    rows: &SnapshotRows,
    view: &View,
    limit: usize,
    mut observe: impl FnMut(&ObjectRef) -> Result<()>,
) -> Result<()> {
    for (key, revision, json) in rows.prefix("") {
        tokio::task::consume_budget().await;
        if json.len() > limit {
            return Err(capacity());
        }
        if revision <= 0 || revision > view.revision {
            return Err(invalid());
        }
        if key.starts_with("prepared-changes/") {
            let prepared: crate::engine::changes::PreparedChanges = serde_json::from_str(json)?;
            crate::engine::changes::check_prepared(&prepared, key, &prepared.before.dataset)?;
            if crate::catalog::lifecycle_ident(&prepared.before.dataset) != *view.identifier() {
                return Err(invalid());
            }
            observe(&prepared.descriptor)?;
        } else if key.starts_with("change-certificate/") {
            let certificate: ChangeCertificate = serde_json::from_str(json)?;
            crate::engine::changes::check_certificate(rows, revision, key, &certificate)?;
            if crate::catalog::lifecycle_ident(&certificate.after.dataset) != *view.identifier() {
                return Err(invalid());
            }
            observe(&certificate.descriptor)?;
        } else if key.starts_with("restore-materialized/") {
            let created: crate::restore::RestoreMaterialized = serde_json::from_str(json)?;
            observe(&created.reference.manifest)?;
            observe(&created.catalog)?;
            for object in &created.backups {
                observe(object)?;
            }
        } else if key.starts_with("export-host-closed/") {
            let created_key = key.replacen("export-host-closed/", "export-host-file/", 1);
            let (created_revision, _, file): (_, _, crate::engine::export::host::HostFile) =
                rows.get_record(&created_key)?.ok_or_else(invalid)?;
            crate::engine::export::host::validate(
                &file,
                &created_key,
                created_revision,
                rows,
                None,
            )?;
            let output: crate::engine::export::ExportMaterialized = serde_json::from_str(json)?;
            let (_, _, operation): (_, _, crate::engine::export::ExportOperation) = rows
                .get_record(&format!("export-operation/{}", file.operation))?
                .ok_or_else(invalid)?;
            crate::engine::export::check_materialized(&output, &operation)?;
            if output.object.path != file.path || revision <= created_revision {
                return Err(invalid());
            }
            observe(&output.object)?;
            for child in output.child_tables.values() {
                observe(&child.object)?;
            }
        } else if let Some(suffix) = key.strip_prefix("export-staged/") {
            crate::engine::export::remote::validate_record(key, json, rows, None)?;
            let (operation, _) = suffix.split_once('/').ok_or_else(invalid)?;
            if let Some(stage) =
                crate::engine::export::remote::completed_stage(rows, &Id::new(operation)?, None)?
            {
                if rows.revision(key) != Some(stage.stage_revision) {
                    return Err(invalid());
                }
                observe(&stage.object)?;
                for child_obj in &stage.child_objects {
                    observe(child_obj)?;
                }
            }
        } else if let Some(id) = key.strip_prefix("export-materialized/") {
            let output: crate::engine::export::ExportMaterialized = serde_json::from_str(json)?;
            if output.object.path.starts_with("s3://") {
                let operation: crate::engine::export::ExportOperation = rows
                    .get_record(&format!("export-operation/{id}"))?
                    .ok_or_else(invalid)?
                    .2;
                let validation: crate::export::ExportValidation = rows
                    .get_record(&format!("export-validation/{id}"))?
                    .ok_or_else(invalid)?
                    .2;
                crate::engine::export::remote::check_completed(
                    &operation,
                    &output,
                    &validation,
                    rows,
                    None,
                )?;
            }
            observe(&output.object)?;
            for child in output.child_tables.values() {
                observe(&child.object)?;
            }
        } else if key.starts_with("compaction-prepared/") || key.starts_with("representation/") {
            let result: CompactionResult = serde_json::from_str(json)?;
            observe(&result.source.metadata)?;
            if let Some(logical) = &result.source.logical_metadata {
                observe(logical)?;
            }
            for object in &result.source.objects {
                observe(object)?;
            }
            observe(&result.replacement.metadata)?;
            if let Some(logical) = &result.replacement.logical_metadata {
                observe(logical)?;
            }
            for object in &result.replacement.objects {
                observe(object)?;
            }
        } else if key.starts_with("phase/backfill/") {
            let phase: FileCompletion = serde_json::from_str(json)?;
            if let Some(execution) = &phase.execution {
                observe(&execution.declaration)?;
            }
            observe(&phase.descriptor)?;
            for object in &phase.outputs {
                observe(object)?;
            }
        } else if key.starts_with("phase/") {
            let phase: PhaseResult = serde_json::from_str(json)?;
            for object in &phase.outputs {
                observe(object)?;
            }
            if let Some(table) = &phase.table {
                for object in &table.objects {
                    observe(object)?;
                }
            }
        } else if key.starts_with("backfill-prepared/") {
            let phase: PreparedCompletion = serde_json::from_str(json)?;
            if let Some(origins) = &phase.origins {
                observe(origins)?;
            }
            for object in &phase.table.objects {
                observe(object)?;
            }
        } else if key.starts_with("result/")
            || key.starts_with("readback/")
            || key.starts_with("backfill-readback/")
        {
            let release: ReleasePin = serde_json::from_str(json)?;
            observe(&release.manifest)?;
            for object in release_objects(&release) {
                observe(&object)?;
            }
            observe_dataset_pin(&release.dataset, &mut observe)?;
        } else if key == "succession-checkpoint" {
            let checkpoint: crate::engine::history::SuccessionCheckpoint =
                serde_json::from_str(json)?;
            observe(&checkpoint.archive)?;
            observe(&checkpoint.head.manifest)?;
        }
    }
    Ok(())
}

fn observe_dataset_pin(
    dataset: &DatasetPin,
    observe: &mut impl FnMut(&ObjectRef) -> Result<()>,
) -> Result<()> {
    if let Some(parent) = &dataset.parent_manifest {
        observe(parent)?;
    }
    for input in dataset.inputs.values() {
        observe(input)?;
    }
    for pin in dataset.groups.values() {
        observe(&pin.metadata)?;
        if let Some(logical) = &pin.logical_metadata {
            observe(logical)?;
        }
        for object in &pin.objects {
            observe(object)?;
        }
    }
    for group in dataset.computed.values() {
        observe(&group.source_metadata)?;
        observe(&group.base_manifest)?;
        if let Some(origins) = &group.origins {
            observe(origins)?;
        }
    }
    if let Some(evidence) = &dataset.evidence {
        observe(&evidence.source.metadata)?;
        observe(&evidence.table.metadata)?;
        if let Some(logical) = &evidence.table.logical_metadata {
            observe(logical)?;
        }
        for object in &evidence.table.objects {
            observe(object)?;
        }
    }
    if let Some(related) = &dataset.related {
        for version in related.coverage.inputs.values() {
            observe(&version.manifest)?;
        }
        observe(&related.evidence.metadata)?;
        if let Some(logical) = &related.evidence.logical_metadata {
            observe(logical)?;
        }
        for object in &related.evidence.objects {
            observe(object)?;
        }
        for source in related.input_sources.values() {
            observe(&source.metadata)?;
            if let Some(logical) = &source.logical_metadata {
                observe(logical)?;
            }
            for object in &source.objects {
                observe(object)?;
            }
        }
    }
    Ok(())
}

fn visit_checkpointed_ancestors(
    rows: &SnapshotRows,
    limit: usize,
    mut observe: impl FnMut(&ObjectRef) -> Result<()>,
) -> Result<()> {
    let mut queue = Vec::new();
    let mut visited = BTreeSet::new();
    for (key, _, json) in rows.prefix("result/") {
        if json.len() > limit {
            return Err(capacity());
        }
        if key.starts_with("result/")
            && let Ok(release) = serde_json::from_str::<ReleasePin>(json)
        {
            if let Some(parent) = release.dataset.parent_manifest {
                queue.push(parent);
            }
            for group in release.dataset.computed.values() {
                queue.push(group.base_manifest.clone());
            }
        }
    }
    if let Some((_, _, cp)) =
        rows.get_record::<crate::engine::history::SuccessionCheckpoint>("succession-checkpoint")?
    {
        queue.push(cp.head.manifest);
    }
    while let Some(manifest) = queue.pop() {
        if !visited.insert(manifest.path.clone()) {
            continue;
        }
        observe(&manifest)?;
        let Ok(bytes) = std::fs::read(&manifest.path) else {
            continue;
        };
        if bytes.len() > limit {
            return Err(capacity());
        }
        let Ok(dataset) = serde_json::from_slice::<DatasetPin>(&bytes) else {
            continue;
        };
        observe_dataset_pin(&dataset, &mut observe)?;
        if let Some(parent) = dataset.parent_manifest {
            queue.push(parent);
        }
        for group in dataset.computed.into_values() {
            queue.push(group.base_manifest);
        }
    }
    Ok(())
}

fn unqualified() -> Error {
    Error::refusal(
        "unqualified_owner_reference",
        "object lacks retained typed creation evidence at its owner",
    )
}

fn capacity() -> Error {
    Error::refusal(
        "metadata_capacity",
        "owner references exceed the metadata allowance",
    )
}

fn invalid() -> Error {
    Error::refusal(
        "invalid_owner_protection",
        "owner, immutable object identity or committed protection differs",
    )
}

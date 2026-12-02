//! Read-only compatibility checks for legacy retirement and availability markers.
// Rust guideline compliant 2026-02-21

use super::*;
use crate::catalog::SnapshotRows;
use serde::de::DeserializeOwned;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RetiredRecord {
    pub dataset: Id,
    pub table_uuid: String,
    pub record: RetainedGeneration,
    pub retirement: Id,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetiredAvailability {
    dataset: Id,
    operation: Id,
    retirement: Id,
}

pub(in crate::engine) fn completion_key(key: &str) -> bool {
    key.starts_with("job-phase/")
        || key.starts_with("job-member/")
        || key.starts_with("job-snapshot-member/")
        || key.starts_with("job-snapshot-plan/")
        || key.starts_with("job-producer-static/")
        || key.starts_with("job-material/")
        || key.starts_with("job-input/")
        || key.starts_with("job-input-material/")
        || named_key(key, "prepared-changes/")
        || key.starts_with("restore-reuse/")
        || key.starts_with("phase/backfill/")
        || (key.starts_with("phase/")
            && [
                "/admission",
                "/processing",
                "/validation",
                "/evidence",
                "/receipts",
            ]
            .iter()
            .any(|suffix| key.ends_with(suffix)))
        || key.starts_with("backfill-prepared/")
        || key.starts_with("backfill-validation/")
        || key.starts_with("dependency-qualification/")
        || key.starts_with("groups/")
}

fn named_key(key: &str, prefix: &str) -> bool {
    key.strip_prefix(prefix)
        .is_some_and(|id| Id::new(id).is_ok())
}

pub(super) fn availability_pointer_key(operation: &Id) -> String {
    format!("availability-retired/{operation}")
}

pub(super) fn marker_key(phase: &RetainedGeneration) -> String {
    format!(
        "retired/{}/{}",
        blake3::hash(phase.key.as_bytes()).to_hex(),
        phase.revision
    )
}

pub(in crate::engine) fn record_retired(
    rows: &SnapshotRows,
    view: &View,
    key: &str,
    revision: i64,
    budget: &crate::budget::Budget,
) -> Result<bool> {
    let marker = marker_key(&RetainedGeneration {
        key: key.into(),
        revision,
    });
    if !rows.contains_key(&marker) {
        return Ok(false);
    }
    let _marker_memory = rows.reserve_decoded(budget, &[&marker])?;
    let Some((retired_revision, marker)) = retirement_marker(rows, view, key, revision)? else {
        return Ok(false);
    };
    let receipt_key = format!("retirement/{}", marker.retirement);
    let _receipt_memory = rows.reserve_decoded(budget, &[&receipt_key])?;
    let (_, _, receipt) = rows
        .get_record::<Retirement>(&receipt_key)?
        .ok_or_else(invalid_retirement)?;
    validate_receipt(&receipt, view, &receipt_key, retired_revision)?;
    if receipt.plan.records.binary_search(&marker.record).is_err() {
        return Err(invalid_retirement());
    }
    Ok(true)
}

fn validate_receipt(receipt: &Retirement, view: &View, key: &str, revision: i64) -> Result<()> {
    let plan = &receipt.plan;
    if key != format!("retirement/{}", plan.retirement)
        || receipt.revision != revision
        || revision > view.revision
        || plan.revision <= 0
        || plan.revision >= revision
        || plan.table_uuid != view.table.metadata().uuid().to_string()
        || &crate::catalog::lifecycle_ident(&plan.dataset) != view.identifier()
        || plan.reason.trim().is_empty()
        || plan.records.is_empty()
        || plan
            .records
            .windows(2)
            .any(|pair| pair[0].key >= pair[1].key)
        || plan
            .records
            .iter()
            .any(|phase| phase.revision <= 0 || phase.revision > plan.revision)
    {
        return Err(invalid_retirement());
    }
    Ok(())
}

fn retirement_marker(
    rows: &SnapshotRows,
    view: &View,
    key: &str,
    revision: i64,
) -> Result<Option<(i64, RetiredRecord)>> {
    let phase = RetainedGeneration {
        key: key.into(),
        revision,
    };
    let Some((retired_revision, _, marker)) =
        rows.get_record::<RetiredRecord>(&marker_key(&phase))?
    else {
        return Ok(None);
    };
    if marker.record != phase
        || marker.table_uuid != view.table.metadata().uuid().to_string()
        || &crate::catalog::lifecycle_ident(&marker.dataset) != view.identifier()
        || revision <= 0
        || retired_revision <= revision
        || retired_revision > view.revision
        || rows.revision(&format!("retirement/{}", marker.retirement)) != Some(retired_revision)
    {
        return Err(invalid_retirement());
    }
    Ok(Some((retired_revision, marker)))
}

pub(in crate::engine) fn invalid_retirement() -> Error {
    Error::refusal(
        "invalid_retirement",
        "retirement identity or native generation is inconsistent",
    )
}

impl Engine {
    pub(in crate::engine) async fn active_completion<T: DeserializeOwned>(
        &self,
        view: &View,
        key: &str,
    ) -> Result<Option<T>> {
        Ok(self
            .completion_with_reason(view, key)
            .await?
            .0
            .map(|(_, value)| value))
    }

    pub(in crate::engine) async fn completion_with_reason<T: DeserializeOwned>(
        &self,
        view: &View,
        key: &str,
    ) -> Result<(Option<(i64, T)>, Option<PlanPhaseReason>)> {
        if !completion_key(key) {
            return Err(invalid_retirement());
        }
        let rows = self.inner.lifecycle.rows(view).await?;
        let Some(revision) = rows.revision(key) else {
            return Ok((None, Some(PlanPhaseReason::NoRetainedCompletion)));
        };
        if record_retired(&rows, view, key, revision, &self.inner.lifecycle.budget)? {
            return Ok((None, Some(PlanPhaseReason::RecoveryRetired)));
        }
        Ok((
            rows.get_record::<T>(key)?
                .map(|(revision, _, value)| (revision, value)),
            None,
        ))
    }

    pub(in crate::engine) async fn check_operation_available(
        &self,
        view: &View,
        operation: &Id,
    ) -> Result<()> {
        let rows = self.inner.lifecycle.rows(view).await?;
        let pointer_key = availability_pointer_key(operation);
        if let Some((pointer_revision, _, pointer)) =
            rows.get_record::<RetiredAvailability>(&pointer_key)?
        {
            if pointer.operation != *operation
                || &crate::catalog::lifecycle_ident(&pointer.dataset) != view.identifier()
                || pointer_revision <= 0
                || pointer_revision > view.revision
            {
                return Err(invalid_retirement());
            }
            return Err(Error::refusal(
                "availability_retired",
                "this operation's standalone result and readback availability was explicitly retired",
            ));
        }
        Ok(())
    }

    pub(in crate::engine) async fn check_generation_available(
        &self,
        view: &View,
        generation: &Id,
    ) -> Result<()> {
        let lifecycle = &self.inner.lifecycle;
        let rows = lifecycle.rows(view).await?;
        let key = format!("generation/{generation}");
        if let Some(revision) = rows.revision(&key)
            && record_retired(&rows, view, &key, revision, &lifecycle.budget)?
        {
            return Err(Error::refusal(
                "generation_retired",
                "this generation seal is unavailable for new input capture or sealing",
            ));
        }
        Ok(())
    }

    pub(in crate::engine) fn check_export_recovery(
        &self,
        rows: &SnapshotRows,
        view: &View,
        operation: &Id,
    ) -> Result<()> {
        let key = format!("export-operation/{operation}");
        if let Some(revision) = rows.revision(&key)
            && record_retired(rows, view, &key, revision, &self.inner.lifecycle.budget)?
        {
            return Err(Error::refusal(
                "export_retired",
                "export recovery was explicitly ended; use a new operation identity",
            ));
        }
        Ok(())
    }

    pub(in crate::engine) fn retirement_catalog(&self) -> Result<()> {
        if !self.maintenance_catalog() {
            return Err(Error::refusal(
                "retention_catalog_unqualified",
                "retirement requires an owned catalog and maintenance authority",
            ));
        }
        Ok(())
    }
}

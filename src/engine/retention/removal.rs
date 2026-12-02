//! Read-only removal planning backed by catalog-wide mark-and-sweep root inspection.
// Rust guideline compliant 2026-02-21

use super::*;
use crate::catalog::SnapshotRows;
use iceberg::NamespaceIdent;

fn invalid() -> Error {
    Error::refusal(
        "invalid_removal",
        "removal identities or candidate paths disagree",
    )
}

impl Engine {
    fn removal_catalog(&self) -> Result<()> {
        self.retirement_catalog()?;
        if matches!(&self.inner.objects, storage::Objects::Local) && !cfg!(unix) {
            return Err(Error::refusal(
                "removal_platform",
                "local removal identity checks require Unix",
            ));
        }
        Ok(())
    }

    /// Previews explicit owned files without hashing or deleting payloads.
    ///
    /// # Errors
    /// Refuses unsupported catalogs, unqualified identities, conflicting paths,
    /// unknown retention roots, or exhausted metadata capacity.
    pub async fn plan_removal(
        &self,
        dataset: &Id,
        removal: &Id,
        objects: &[ObjectRef],
        reason: &str,
    ) -> Result<RemovalPlan> {
        let memory = self.request_memory(&(dataset, removal, objects, reason))?;
        let dataset = dataset.clone();
        let removal = removal.clone();
        let objects = objects.to_vec();
        let reason = reason.to_owned();
        self.admit_work(memory, move |engine| async move {
            engine
                .removal_plan_admitted(dataset, removal, objects, reason)
                .await
        })
        .await
    }

    async fn removal_plan_admitted(
        &self,
        dataset: Id,
        removal: Id,
        mut objects: Vec<ObjectRef>,
        reason: String,
    ) -> Result<RemovalPlan> {
        self.removal_catalog()?;
        if reason.trim().is_empty() || objects.is_empty() {
            return Err(Error::refusal(
                "invalid_removal",
                "removal needs exact candidates and a reason",
            ));
        }
        objects.sort_by(|a, b| a.path.cmp(&b.path));
        if objects
            .windows(2)
            .any(|pair| pair[0].path == pair[1].path && pair[0] != pair[1])
        {
            return Err(invalid());
        }
        objects.dedup();
        let lifecycle = &self.inner.lifecycle;
        let view = lifecycle.open(&dataset).await?;
        let rows = lifecycle.rows(&view).await?;
        let limit = lifecycle.budget.limits.max_metadata_bytes;
        {
            let _proof_memory = lifecycle.budget.reserve(limit.saturating_mul(8))?;
            self.qualify_removal_objects(&view, &rows, &dataset, &objects)
                .await?;
        }
        drop(rows);
        let _memory = lifecycle.budget.reserve(limit.saturating_mul(4))?;
        let inspection = self.inspect_retention_admitted(&objects).await?;
        drop(objects);
        let registrations = self
            .removal_registrations(&inspection.objects, &inspection.boundaries)
            .await?;
        let plan = RemovalPlan {
            scope: RemovalScope::Objects,
            dataset,
            removal,
            reason,
            table_uuid: view.table.metadata().uuid().to_string(),
            inspection,
            registrations,
        };
        inputs::metadata_size(&plan, lifecycle.budget.limits.max_metadata_bytes)?;
        Ok(plan)
    }

    async fn qualify_removal_objects(
        &self,
        view: &View,
        rows: &SnapshotRows,
        owner: &Id,
        objects: &[ObjectRef],
    ) -> Result<()> {
        for object in objects {
            super::inventory::validate_object(object)?;
            self.check_object_owner(rows, owner, object)?;
            super::owners::available(rows, view, object)?;
        }
        super::owners::confirm_creation(rows, view, objects, &self.inner.lifecycle.budget).await
    }

    async fn removal_registrations(
        &self,
        objects: &[ObjectProtection],
        boundaries: &[RetentionBoundary],
    ) -> Result<Vec<RemovalRegistration>> {
        if objects.is_empty() {
            return Ok(Vec::new());
        }
        let lifecycle = &self.inner.lifecycle;
        let limit = lifecycle.budget.limits.max_metadata_bytes;
        let _memory = lifecycle.budget.reserve(limit.saturating_mul(5))?;
        let paths = objects
            .iter()
            .map(|entry| entry.object.path.as_str())
            .collect::<BTreeSet<_>>();
        let mut result = Vec::new();
        let mut charged = 0usize;
        for boundary in boundaries {
            let namespace = boundary
                .table
                .strip_suffix(".lifecycle")
                .ok_or_else(invalid)?;
            let namespace = NamespaceIdent::new(namespace.into());
            let tables = lifecycle.catalog.list_tables(&namespace).await?;
            let mut owner_rows = None;
            for ident in tables {
                tokio::task::consume_budget().await;
                if ident.name() == "lifecycle" {
                    continue;
                }
                charged = charged
                    .saturating_add(ident.to_string().len())
                    .saturating_add(256);
                if charged > limit {
                    return Err(Error::refusal(
                        "metadata_capacity",
                        "native registration inventory exceeds allowance",
                    ));
                }
                let table = lifecycle.catalog.load_table(&ident).await?;
                let files = self
                    .inner
                    .objects
                    .snapshot_files(&table, &lifecycle.budget)
                    .await?;
                if !files.paths.iter().any(|path| paths.contains(path.as_str())) {
                    continue;
                }
                let suffix = ident.name().strip_prefix("data_").ok_or_else(invalid)?;
                if suffix.len() != 32 || uuid::Uuid::parse_str(suffix).is_err() {
                    return Err(invalid());
                }
                let location = table.metadata().location();
                let owner = self.retained_owner(location)?;
                let owner_ident = crate::catalog::lifecycle_ident(&owner);
                if owner_ident.namespace() != ident.namespace()
                    || !table
                        .metadata_location_result()?
                        .starts_with(&format!("{}/metadata/", location.trim_end_matches('/')))
                    || !table.metadata().default_partition_spec().is_unpartitioned()
                    || !table.metadata().default_sort_order().is_unsorted()
                    || table.metadata().encryption_keys_iter().next().is_some()
                {
                    return Err(invalid());
                }
                if owner_rows.is_none() {
                    let owner_view = lifecycle.open(&owner).await?;
                    if owner_view.table.metadata_location_result()? != boundary.metadata {
                        return Err(Error::refusal(
                            "stale_removal",
                            "owner changed during native inventory; capture a fresh plan",
                        ));
                    }
                    owner_rows = Some(lifecycle.rows(&owner_view).await?);
                }
                let rows = owner_rows.as_ref().ok_or_else(invalid)?;
                self.check_object_owner(
                    rows,
                    &owner,
                    &ObjectRef {
                        owner: owner.clone(),
                        path: table.metadata_location_result()?.into(),
                        digest: "0".repeat(64),
                        bytes: 0,
                    },
                )?;
                let registration = RemovalRegistration {
                    namespace: namespace.to_string(),
                    name: ident.name().into(),
                    table_uuid: table.metadata().uuid().to_string(),
                    metadata: table.metadata_location_result()?.into(),
                };
                charged = charged
                    .saturating_add(inputs::metadata_size(&registration, limit)?)
                    .saturating_add(128);
                if charged > limit {
                    return Err(Error::refusal(
                        "metadata_capacity",
                        "native registration inventory exceeds allowance",
                    ));
                }
                result.push(registration);
            }
        }
        result.sort();
        Ok(result)
    }
}

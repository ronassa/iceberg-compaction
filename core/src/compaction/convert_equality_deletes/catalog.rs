/*
 * Copyright 2025 iceberg-compaction
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

//! Prevent Iceberg transaction retries from rebasing physical row positions.

use std::collections::HashMap;

use iceberg::spec::{FormatVersion, SnapshotReference, SnapshotRetention};
use iceberg::table::Table;
use iceberg::{
    Catalog, ErrorKind, Namespace, NamespaceIdent, TableCommit, TableCreation, TableIdent,
};

pub(super) fn check_uuid(table: &Table, expected: uuid::Uuid) -> iceberg::Result<()> {
    if table.metadata().uuid() != expected {
        return Err(iceberg::Error::new(
            ErrorKind::PreconditionFailed,
            format!(
                "Table {} was replaced during equality delete conversion",
                table.identifier()
            ),
        ));
    }
    Ok(())
}

/// The pinned rewrite action always emits a default branch reference. Its
/// public API exposes only the referenced snapshot, so probe the metadata
/// builder: setting the same reference at the same head must be a no-op.
pub(super) fn check_reference(table: &Table, branch: &str, head: i64) -> iceberg::Result<()> {
    let reference = SnapshotReference::new(head, SnapshotRetention::branch(None, None, None));
    let probe = table
        .metadata()
        .clone()
        .into_builder(None)
        .set_ref(branch, reference)?
        .build()?;
    if !probe.changes.is_empty() {
        return Err(iceberg::Error::new(
            ErrorKind::FeatureUnsupported,
            format!(
                "Cannot safely convert equality deletes on {} reference '{branch}': the Iceberg rewrite would overwrite a tag or custom branch retention",
                table.identifier()
            ),
        ));
    }
    Ok(())
}

/// Iceberg refreshes the table inside every commit attempt. Check that refresh
/// against the scan, then let the catalog atomically check the same branch head
/// via the rewrite's `RefSnapshotIdMatch` requirement.
#[derive(Debug)]
pub(super) struct ConversionCatalog<'a> {
    pub inner: &'a dyn Catalog,
    pub branch: &'a str,
    pub snapshot_id: i64,
    pub table_uuid: uuid::Uuid,
}

#[async_trait::async_trait]
impl Catalog for ConversionCatalog<'_> {
    async fn load_table(&self, ident: &TableIdent) -> iceberg::Result<Table> {
        let table = self.inner.load_table(ident).await?;
        let metadata = table.metadata();
        check_uuid(&table, self.table_uuid)?;
        let head = metadata
            .snapshot_for_ref(self.branch)
            .map(|s| s.snapshot_id());
        if metadata.format_version() != FormatVersion::V2 || head != Some(self.snapshot_id) {
            // Only the outer retry can rescan the new files.
            return Err(iceberg::Error::new(
                ErrorKind::CatalogCommitConflicts,
                format!(
                    "Equality delete conversion for {ident} on branch '{}' planned at snapshot {} cannot commit at {head:?}",
                    self.branch, self.snapshot_id
                ),
            ));
        }
        check_reference(&table, self.branch, self.snapshot_id)?;
        Ok(table)
    }

    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
        self.inner.update_table(commit).await
    }

    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
        self.inner.get_namespace(namespace).await
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(namespace).await
    }

    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(namespace).await
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }

    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<Table> {
        self.inner.create_table(namespace, creation).await
    }

    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(table).await
    }

    async fn purge_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.purge_table(table).await
    }

    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(table).await
    }

    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(src, dest).await
    }

    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<Table> {
        self.inner.register_table(table, metadata_location).await
    }
}

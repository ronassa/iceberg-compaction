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

//! Convert v2 equality deletes before the managed workflow selects data files.

use std::collections::HashSet;
use std::sync::{Arc, OnceLock};

use backon::{ExponentialBuilder, Retryable};
use datafusion::arrow::array::{Array, Int64Array};
use futures::{StreamExt, TryStreamExt, stream};
use iceberg::ErrorKind;
use iceberg::arrow::ArrowReader;
use iceberg::scan::FileScanTask;
use iceberg::spec::{
    DataContentType, DataFile, DataFileFormat, FormatVersion, ManifestContentType, PartitionKey,
};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::position_delete_file_writer::{
    POSITION_DELETE_SCHEMA, PositionDeleteFileWriterBuilder, PositionDeleteInput,
};
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use uuid::Uuid;

use self::catalog::ConversionCatalog;
use self::keys::EqualityKeys;
use super::{Compaction, resolve_files_by_path};
use crate::config::CompactionExecutionConfig;
use crate::file_selection::FileSelector;
use crate::{CompactionError, Result};

mod catalog;
mod keys;

impl Compaction {
    pub(super) async fn convert_equality_deletes(
        &self,
        execution: &CompactionExecutionConfig,
    ) -> Result<Option<Table>> {
        let retry = &self.commit_retry_config;
        let backoff = ExponentialBuilder::default()
            .with_min_delay(retry.retry_initial_delay)
            .with_max_delay(retry.retry_max_delay)
            .with_max_times(retry.max_retries as usize);
        let table_uuid = OnceLock::new();
        (|| self.convert_once(execution, &table_uuid))
            .retry(backoff)
            .when(|e| matches!(e, CompactionError::Iceberg(e) if e.kind() == ErrorKind::CatalogCommitConflicts))
            .await
    }

    async fn convert_once(
        &self,
        execution: &CompactionExecutionConfig,
        table_uuid: &OnceLock<Uuid>,
    ) -> Result<Option<Table>> {
        let table = self.catalog.load_table(&self.table_ident).await?;
        let table_uuid = *table_uuid.get_or_init(|| table.metadata().uuid());
        catalog::check_uuid(&table, table_uuid)?;
        if table.metadata().format_version() != FormatVersion::V2 {
            return Ok(None);
        }
        let Some(snapshot) = table.metadata().snapshot_for_ref(&self.to_branch) else {
            return Ok(None);
        };
        let snapshot_id = snapshot.snapshot_id();
        catalog::check_reference(&table, &self.to_branch, snapshot_id)?;
        // Iceberg attaches applicable deletes by partition, spec and data sequence.
        // This must be the complete scan, before even the file sequence bound.
        let tasks = conversion_tasks(FileSelector::scan_data_files(&table, snapshot_id).await?);
        if tasks.is_empty() {
            return Ok(None);
        }

        let paths: HashSet<_> = tasks
            .iter()
            .flat_map(|task| &task.deletes)
            .map(|delete| delete.file_path.as_str())
            .collect();
        let removed =
            resolve_files_by_path(snapshot, &table, ManifestContentType::Deletes, &paths).await?;
        if removed.len() != paths.len() {
            return Err(CompactionError::Execution(format!(
                "Could only resolve {} of {} delete files at snapshot {snapshot_id} for {}",
                removed.len(),
                paths.len(),
                self.table_ident
            )));
        }

        let batch_size = execution.max_record_batch_rows.max(1);
        let writers = position_writer_builder(&table, execution)?;
        let mut added = Vec::new();
        // Drop decoded keys after the group and position bitmaps after each file.
        for group in FileSelector::group_by_equality_deletes(tasks) {
            let keys = EqualityKeys::load(&table, &group[0], batch_size).await?;
            for task in group {
                let reader = table.reader_builder().with_batch_size(batch_size).build();
                added.extend(write_positions(reader, task, &keys, &writers, batch_size).await?);
            }
        }

        // No delete is retired until every scan and write has succeeded.
        let txn = Transaction::new(&table);
        let txn = txn
            .rewrite_files()
            .set_target_branch(self.to_branch.to_string())
            .set_check_file_existence(true)
            .set_inherit_parent_snapshot_properties(true)
            .set_enable_delete_filter_manager(false)
            .add_data_files(added)
            .delete_files(removed.into_values())
            .apply(txn)?;
        let catalog = ConversionCatalog {
            inner: self.catalog.as_ref(),
            branch: &self.to_branch,
            snapshot_id,
            table_uuid,
        };
        Ok(Some(txn.commit(&catalog).await?))
    }
}

/// If one target cannot be covered, exclude that equality delete everywhere.
/// Repeated live paths can have different data sequences, but a position delete
/// would affect every occurrence of the path.
fn conversion_tasks(mut tasks: Vec<FileScanTask>) -> Vec<FileScanTask> {
    let mut seen = HashSet::new();
    let duplicates: HashSet<_> = tasks
        .iter()
        .map(|task| task.data_file_path.as_str())
        .filter(|path| !seen.insert(*path))
        .collect();
    let mut skipped = HashSet::new();
    for task in &tasks {
        let complete = task.start == 0
            && task.length == task.file_size_in_bytes
            && task.predicate.is_none()
            && task.record_count.is_some()
            && task.data_file_format == DataFileFormat::Parquet
            && task.data_sequence_number.is_some_and(|seq| seq >= 0)
            && !duplicates.contains(task.data_file_path.as_str());
        for delete in &task.deletes {
            if delete.file_type == DataContentType::EqualityDeletes
                && (!complete
                    || delete.file_format != DataFileFormat::Parquet
                    || delete.equality_ids.as_ref().is_none_or(Vec::is_empty))
            {
                skipped.insert(delete.file_path.clone());
            }
        }
    }

    tasks.retain_mut(|task| {
        task.deletes.retain(|delete| match delete.file_type {
            DataContentType::EqualityDeletes => !skipped.contains(&delete.file_path),
            // A shared position file may still be needed by an untouched data file.
            DataContentType::PositionDeletes => {
                delete.file_format == DataFileFormat::Parquet
                    && delete.referenced_data_file.as_deref() == Some(&task.data_file_path)
            }
            DataContentType::Data => false,
        });
        task.deletes
            .iter()
            .any(|d| d.file_type == DataContentType::EqualityDeletes)
    });
    tasks
}

fn position_writer_builder(
    table: &Table,
    execution: &CompactionExecutionConfig,
) -> Result<impl IcebergWriterBuilder<Vec<PositionDeleteInput>>> {
    Ok(PositionDeleteFileWriterBuilder::new(
        RollingFileWriterBuilder::new(
            ParquetWriterBuilder::new(
                execution.write_parquet_properties.clone(),
                Arc::new(POSITION_DELETE_SCHEMA.clone()),
            ),
            // Ratio selection requires a single delete file per data file.
            usize::MAX,
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata())?,
            DefaultFileNameGenerator::new(
                "pos-delete".to_owned(),
                Some(Uuid::now_v7().to_string()),
                DataFileFormat::Parquet,
            ),
        ),
    ))
}

/// Apply file-scoped positions in the reader and equality keys after projection.
/// Gaps between surviving ordinals give their sorted, deduplicated union.
async fn write_positions(
    reader: ArrowReader,
    mut task: FileScanTask,
    keys: &EqualityKeys,
    writers: &impl IcebergWriterBuilder<Vec<PositionDeleteInput>>,
    batch_size: usize,
) -> Result<Vec<DataFile>> {
    let path: Arc<str> = Arc::from(task.data_file_path.as_str());
    let invalid = |reason: &str| CompactionError::DeleteStatistics {
        data_file_path: path.to_string(),
        reason: reason.to_owned(),
    };
    let rows = task
        .record_count
        .and_then(|n| i64::try_from(n).ok())
        .ok_or_else(|| invalid("invalid physical record count"))?;
    let spec = task
        .partition_spec
        .as_deref()
        .ok_or_else(|| invalid("missing partition spec"))?;
    let partition = task
        .partition
        .clone()
        .ok_or_else(|| invalid("missing partition"))?;
    let key = PartitionKey::new(spec.clone(), task.schema.clone(), partition);
    let mut writer = writers.build(Some(key)).await?;

    task.deletes
        .retain(|d| d.file_type == DataContentType::PositionDeletes);
    task.project_field_ids.clone_from(&keys.projection);
    let mut batches = reader.read(stream::iter([Ok(task)]).boxed())?.stream();
    let mut next = 0;
    let mut pending = Vec::new();
    let mut write_gap = async |gap: std::ops::Range<i64>| -> iceberg::Result<()> {
        for deleted in gap {
            pending.push(PositionDeleteInput::new(path.clone(), deleted));
            if pending.len() == batch_size {
                writer.write(std::mem::take(&mut pending)).await?;
            }
        }
        Ok(())
    };

    while let Some(batch) = batches.try_next().await? {
        let positions = batch
            .columns()
            .first()
            .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
            .filter(|array| array.null_count() == 0)
            .ok_or_else(|| invalid("expected non-null physical positions"))?;
        for (&pos, deleted) in positions.values().iter().zip(keys.matches(&batch)?) {
            if pos < next || pos >= rows {
                return Err(invalid("unordered or out-of-range physical position"));
            }
            if deleted {
                continue;
            }
            if pos > next {
                write_gap(next..pos).await?;
            }
            next = pos + 1;
        }
    }
    write_gap(next..rows).await?;
    writer.write(pending).await?;
    Ok(writer.close().await?)
}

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

//! Match equality deletes against logical Iceberg columns after schema evolution.

use std::collections::HashSet;

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::error::DataFusionError;
use futures::{StreamExt, TryStreamExt, stream};
use iceberg::arrow::type_to_arrow_type;
use iceberg::metadata_columns::RESERVED_FIELD_ID_POS;
use iceberg::scan::FileScanTask;
use iceberg::spec::DataContentType;
use iceberg::table::Table;
use itertools::Itertools;

use crate::{CompactionError, Result};

/// One index per distinct equality projection. Arrow's row encoding includes
/// the null marker for each field, including nulls inside composite keys.
struct KeyIndex {
    columns: Vec<usize>,
    converter: RowConverter,
    keys: HashSet<Box<[u8]>>,
}

pub(super) struct EqualityKeys {
    pub projection: Vec<i32>,
    indexes: Vec<KeyIndex>,
}

impl EqualityKeys {
    /// Only files with exactly the same applicable deletes may share an index.
    pub async fn load(table: &Table, task: &FileScanTask, batch_size: usize) -> Result<Self> {
        let mut projection = vec![RESERVED_FIELD_ID_POS];
        let mut indexes = Vec::new();
        let deletes = task
            .deletes
            .iter()
            .filter(|d| d.file_type == DataContentType::EqualityDeletes)
            .map(|d| d.to_file_scan_task(task))
            .into_group_map_by(|d| d.project_field_ids.clone());

        for (ids, files) in deletes {
            let mut columns = Vec::new();
            let mut fields = Vec::new();
            for id in ids {
                let field = task.schema.field_by_id(id).ok_or_else(|| {
                    CompactionError::Execution(format!(
                        "Missing equality field {id} for {}",
                        task.data_file_path
                    ))
                })?;
                fields.push(SortField::new(type_to_arrow_type(&field.field_type)?));
                let column = projection.iter().position(|&f| f == id).unwrap_or_else(|| {
                    projection.push(id);
                    projection.len() - 1
                });
                columns.push(column);
            }
            let converter = RowConverter::new(fields).map_err(DataFusionError::from)?;
            let mut keys = HashSet::new();
            let mut batches = table
                .reader_builder()
                .with_batch_size(batch_size)
                .build()
                .read(stream::iter(files.into_iter().map(Ok)).boxed())?
                .stream();
            while let Some(batch) = batches.try_next().await? {
                let rows = converter
                    .convert_columns(batch.columns())
                    .map_err(DataFusionError::from)?;
                keys.extend(rows.iter().map(|row| Box::<[u8]>::from(row.data())));
            }
            indexes.push(KeyIndex {
                columns,
                converter,
                keys,
            });
        }
        Ok(Self {
            projection,
            indexes,
        })
    }

    pub fn matches(&self, batch: &RecordBatch) -> Result<Vec<bool>> {
        let mut deleted = vec![false; batch.num_rows()];
        for index in &self.indexes {
            let columns = index
                .columns
                .iter()
                .map(|&i| batch.column(i).clone())
                .collect_vec();
            let rows = index
                .converter
                .convert_columns(&columns)
                .map_err(DataFusionError::from)?;
            for (hit, row) in deleted.iter_mut().zip(rows.iter()) {
                *hit |= index.keys.contains(row.data());
            }
        }
        Ok(deleted)
    }
}

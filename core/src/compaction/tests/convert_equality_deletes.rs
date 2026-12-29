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

//! Snapshot and row-level checks for managed v2 delete conversion.

use iceberg::spec::{DataContentType, Operation};

use super::skip_conflicts::{
    InterceptingCatalog, UpdateBehavior, create_env, fast_retry_config, latest, live_files_at,
    rolling_writer_builder, scan_rows_at, write_data_file, write_equality_delete_file,
    write_position_delete_file,
};
use super::*;
use crate::compaction::Compaction;
use crate::config::{
    AutoCompactionConfig, CompactionConfig, DeleteSelection, FilesWithDeletesConfig,
};

fn conversion(env: &TestEnv, planning: CompactionPlanningConfig) -> Compaction {
    let config = CompactionConfig::new(
        planning,
        CompactionExecutionConfigBuilder::default()
            .max_record_batch_rows(3)
            .build()
            .unwrap(),
    );
    CompactionBuilder::new(env.catalog.clone(), env.table_ident.clone())
        .with_config(Arc::new(config))
        .with_retry_config(fast_retry_config(2))
        .build()
}

fn convert_only(env: &TestEnv) -> Compaction {
    conversion(
        env,
        CompactionPlanningConfig::FilesWithDeletes(FilesWithDeletesConfig {
            convert_equality_deletes: true,
            min_delete_file_count_threshold: 1,
            max_file_sequence_number: Some(0),
            ..Default::default()
        }),
    )
}

async fn positions(table: &Table, snapshot_id: i64) -> HashMap<String, Vec<i64>> {
    let mut result = HashMap::new();
    for file in live_files_at(table, snapshot_id).await {
        if file.content_type() == DataContentType::Data {
            continue;
        }
        assert_eq!(file.content_type(), DataContentType::PositionDeletes);
        let path = file.referenced_data_file().unwrap();
        let bytes = table
            .file_io()
            .new_input(file.file_path())
            .unwrap()
            .read()
            .await
            .unwrap();
        let mut deleted = Vec::new();
        for batch in ParquetRecordBatchReaderBuilder::try_new(bytes)
            .unwrap()
            .build()
            .unwrap()
        {
            let batch = batch.unwrap();
            let paths = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert!(paths.iter().all(|p| p == Some(path.as_str())));
            let pos = batch
                .column(1)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            deleted.extend(pos.iter().map(Option::unwrap));
        }
        assert_eq!(file.record_count(), deleted.len() as u64);
        assert_eq!(result.insert(path, deleted), None);
    }
    result
}

#[tokio::test]
async fn auto_rewrites_only_the_file_above_twenty_percent() {
    let env = create_test_env().await;
    let wh = &env.warehouse_location;
    let rows = |start, stride| {
        (0..100)
            .map(|i| {
                let hit = i % stride == 0 && i < 90;
                (start + i, if hit { "hit" } else { "keep" })
            })
            .collect_vec()
    };
    let sparse = write_data_file(&env.table, wh, &rows(0, 100)).await;
    let dense = write_data_file(&env.table, wh, &rows(100, 3)).await;
    let data = append_and_commit(&env.table, env.catalog.as_ref(), vec![
        sparse.clone(),
        dense.clone(),
    ])
    .await;
    let eq = write_equality_delete_file(&data, wh, &["hit", "hit"]).await;
    let pos = write_position_delete_file(&data, wh, "", &[(&sparse, 0), (&sparse, 99)]).await;
    let before = append_and_commit(&data, env.catalog.as_ref(), vec![eq, pos]).await;
    let initial_id = before.metadata().current_snapshot_id().unwrap();

    let mut auto = AutoCompactionConfig {
        small_file_threshold_bytes: 0,
        delete_selection: Some(DeleteSelection::DeletedRowRatioPercent(20)),
        ..Default::default()
    };
    let disabled = conversion(&env, CompactionPlanningConfig::Auto(auto.clone()));
    assert!(disabled.compact().await.unwrap().is_none());
    auto.convert_equality_deletes = true;
    let invalid = conversion(
        &env,
        CompactionPlanningConfig::Auto(AutoCompactionConfig {
            delete_selection: Some(DeleteSelection::DeletedRowRatioPercent(101)),
            ..auto.clone()
        }),
    );
    assert!(matches!(
        invalid.compact().await,
        Err(CompactionError::Config(_))
    ));
    let compaction = conversion(&env, CompactionPlanningConfig::Auto(auto));
    assert!(compaction.plan_compaction().await.unwrap().is_empty());
    assert_eq!(
        latest(&env).await.metadata().current_snapshot_id(),
        Some(initial_id)
    );

    let result = compaction.compact().await.unwrap().unwrap();
    assert_eq!(result.stats.input_data_file_count, 1);
    assert_eq!(result.stats.input_position_delete_file_count, 1);
    assert_eq!(result.stats.input_equality_delete_file_count, 0);
    assert_eq!(result.data_files.len(), 1);
    assert_eq!(result.data_files[0].record_count(), 70);

    let after = result.table.unwrap();
    let head = after.metadata().current_snapshot().unwrap();
    let middle_id = head.parent_snapshot_id().unwrap();
    let middle = after.metadata().snapshot_by_id(middle_id).unwrap();
    assert_eq!(middle.parent_snapshot_id(), Some(initial_id));
    assert_eq!(middle.summary().operation, Operation::Replace);
    assert_eq!(
        positions(&after, middle_id).await,
        HashMap::from([
            (sparse.file_path().to_owned(), vec![0, 99]),
            (
                dense.file_path().to_owned(),
                (0..90).step_by(3).collect_vec()
            )
        ])
    );
    let expected = scan_rows_at(&before, initial_id).await;
    assert_eq!(expected.len(), 168);
    assert_eq!(scan_rows_at(&after, middle_id).await, expected);
    assert_eq!(scan_rows_at(&after, head.snapshot_id()).await, expected);
    assert!(compaction.compact().await.unwrap().is_none());
}

#[tokio::test]
async fn conversion_covers_the_branch_before_filters_and_respects_data_sequences() {
    let env = create_env(FormatVersion::V2, true, &[]).await;
    let wh = &env.warehouse_location;
    let branch = "ingest";
    let older = write_data_file(&env.table, wh, &[(1, "x"), (2, "x")]).await;
    let other = write_data_file(&env.table, wh, &[(3, "y")]).await;
    let fresh = write_data_file(&env.table, wh, &[(4, "x")]).await;
    let data = append_to_branch(&env.table, env.catalog.as_ref(), branch, vec![
        older.clone(),
        other,
    ])
    .await;
    let eq = write_equality_delete_file(&data, wh, &["x"]).await;
    let table = append_to_branch(&data, env.catalog.as_ref(), branch, vec![eq, fresh]).await;
    let main = append_and_commit(&table, env.catalog.as_ref(), vec![older.clone()]).await;
    let mut compaction = convert_only(&env);
    compaction.to_branch = branch.into();
    let result = compaction.compact().await.unwrap().unwrap();
    assert_eq!(result.stats.input_data_file_count, 0);
    assert!(result.data_files.is_empty());
    let after = result.table.unwrap();
    assert_eq!(
        after.metadata().current_snapshot_id(),
        main.metadata().current_snapshot_id()
    );
    let id = after
        .metadata()
        .snapshot_for_ref(branch)
        .unwrap()
        .snapshot_id();
    assert_eq!(
        positions(&after, id).await,
        HashMap::from([(older.file_path().to_owned(), vec![0, 1])])
    );
    assert_eq!(scan_rows_at(&after, id).await, vec!["3|y", "4|x"]);
    let files = live_files_at(&after, id).await;
    let pos = files
        .iter()
        .find(|f| f.content_type() == DataContentType::PositionDeletes)
        .unwrap();
    assert_eq!(pos.partition(), older.partition());
    assert_eq!(pos.partition_spec_id(), older.partition_spec_id());
}

#[tokio::test]
async fn composite_keys_match_nulls_only_in_the_same_fields() {
    let mut env = create_test_env().await;
    let schema = Schema::builder()
        .with_fields(vec![
            NestedField::optional(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::optional(2, "name", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap();
    env.table_ident = TableIdent::new(env.table_ident.namespace.clone(), "nullable".into());
    env.table = env
        .catalog
        .create_table(
            &env.table_ident.namespace,
            TableCreation::builder()
                .name(env.table_ident.name().into())
                .schema(schema)
                .build(),
        )
        .await
        .unwrap();
    let schema = env.table.metadata().current_schema().clone();
    let batch = |ids: Vec<Option<i32>>, names: Vec<Option<&str>>| {
        RecordBatch::try_new(Arc::new(schema_to_arrow_schema(&schema).unwrap()), vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(StringArray::from(names)),
        ])
        .unwrap()
    };
    let builder = || rolling_writer_builder(&env.table, &env.warehouse_location, schema.clone());
    let mut writer = DataFileWriterBuilder::new(builder())
        .build(None)
        .await
        .unwrap();
    writer
        .write(batch(
            vec![Some(1), Some(1), None, None, Some(2), None],
            vec![None, Some("x"), Some("x"), Some("y"), None, None],
        ))
        .await
        .unwrap();
    let files = writer.close().await.unwrap();
    let path = files[0].file_path().to_owned();
    let table = append_and_commit(&env.table, env.catalog.as_ref(), files).await;

    let mut deletes = EqualityDeleteFileWriterBuilder::new(
        builder(),
        EqualityDeleteWriterConfig::new(vec![1, 2], schema.clone()).unwrap(),
    )
    .build(None)
    .await
    .unwrap();
    deletes
        .write(batch(vec![Some(1), None, None], vec![
            None,
            Some("x"),
            None,
        ]))
        .await
        .unwrap();
    append_and_commit(&table, env.catalog.as_ref(), deletes.close().await.unwrap()).await;
    let after = convert_only(&env)
        .compact()
        .await
        .unwrap()
        .unwrap()
        .table
        .unwrap();
    let id = after.metadata().current_snapshot_id().unwrap();
    assert_eq!(
        positions(&after, id).await,
        HashMap::from([(path, vec![0, 2, 5])])
    );
    assert_eq!(scan_rows_at(&after, id).await, vec!["1|x", "2|", "|y"]);
}

#[tokio::test]
async fn partial_coverage_keeps_the_whole_equality_file_live() {
    let env = create_test_env().await;
    let wh = &env.warehouse_location;
    let repeated = write_data_file(&env.table, wh, &[(1, "a")]).await;
    let unique = write_data_file(&env.table, wh, &[(2, "a"), (3, "b")]).await;
    let data = append_and_commit(&env.table, env.catalog.as_ref(), vec![
        repeated.clone(),
        unique.clone(),
    ])
    .await;
    let shared = write_equality_delete_file(&data, wh, &["a"]).await;
    let covered = write_equality_delete_file(&data, wh, &["b"]).await;
    let table = append_and_commit(&data, env.catalog.as_ref(), vec![shared.clone(), covered]).await;
    // An append retry reuses the same path after the delete. A position delete
    // for the older occurrence would incorrectly delete the newer one too.
    let tx = Transaction::new(&table);
    let before = tx
        .fast_append()
        .set_check_duplicate(false)
        .add_data_files([repeated])
        .apply(tx)
        .unwrap()
        .commit(env.catalog.as_ref())
        .await
        .unwrap();
    let after = convert_only(&env)
        .compact()
        .await
        .unwrap()
        .unwrap()
        .table
        .unwrap();
    let id = after.metadata().current_snapshot_id().unwrap();
    let files = live_files_at(&after, id).await;
    let equality = files
        .iter()
        .filter(|f| f.content_type() == DataContentType::EqualityDeletes)
        .map(DataFile::file_path)
        .collect_vec();
    assert_eq!(equality, vec![shared.file_path()]);
    let pos = files
        .iter()
        .filter(|f| f.content_type() == DataContentType::PositionDeletes)
        .exactly_one()
        .unwrap();
    assert_eq!(
        pos.referenced_data_file().as_deref(),
        Some(unique.file_path())
    );
    assert_eq!(pos.record_count(), 1);
    assert_eq!(
        scan_rows_at(&before, before.metadata().current_snapshot_id().unwrap()).await,
        vec!["1|a"]
    );
    assert_eq!(scan_rows_at(&after, id).await, vec!["1|a"]);
}

#[tokio::test]
async fn concurrent_rewrite_replans_positions_against_the_replacement_file() {
    let env = create_test_env().await;
    let wh = &env.warehouse_location;
    let original = write_data_file(&env.table, wh, &[(1, "a"), (2, "b")]).await;
    let replacement = write_data_file(&env.table, wh, &[(2, "b"), (1, "a")]).await;
    let new_path = replacement.file_path().to_owned();
    let data = append_and_commit(&env.table, env.catalog.as_ref(), vec![original.clone()]).await;
    let seq = data
        .metadata()
        .current_snapshot()
        .unwrap()
        .sequence_number();
    let eq = write_equality_delete_file(&data, wh, &["a"]).await;
    let before = append_and_commit(&data, env.catalog.as_ref(), vec![eq]).await;
    // Change the path and row order after conversion has scanned, keeping
    // the original data sequence so the equality delete still applies.
    let inner = env.catalog.clone();
    let hook = Box::pin(async move {
        let tx = Transaction::new(&before);
        tx.rewrite_files()
            .delete_files([original])
            .add_data_files([replacement])
            .set_new_data_file_sequence_number(seq)
            .apply(tx)
            .unwrap()
            .commit(inner.as_ref())
            .await
            .unwrap();
    });
    let catalog =
        InterceptingCatalog::new(env.catalog.clone(), UpdateBehavior::Delegate, Some(hook));
    let mut compaction = convert_only(&env);
    compaction.catalog = catalog.clone();
    let after = compaction.compact().await.unwrap().unwrap().table.unwrap();
    assert_eq!(catalog.update_calls(), 2);
    let id = after.metadata().current_snapshot_id().unwrap();
    assert_eq!(
        positions(&after, id).await,
        HashMap::from([(new_path, vec![1])])
    );
    assert_eq!(scan_rows_at(&after, id).await, vec!["2|b"]);
}

#[tokio::test]
async fn shared_positions_survive_and_unmatched_keys_produce_no_file() {
    let env = create_test_env().await;
    let wh = &env.warehouse_location;
    let hit = write_data_file(&env.table, wh, &[(1, "a"), (2, "b"), (3, "z")]).await;
    // The delete key is inside this file's bounds, but no row matches.
    let miss = write_data_file(&env.table, wh, &[(4, "a"), (5, "z")]).await;
    let data = append_and_commit(&env.table, env.catalog.as_ref(), vec![
        hit.clone(),
        miss.clone(),
    ])
    .await;
    let shared = write_position_delete_file(&data, wh, "", &[(&hit, 0), (&miss, 0)]).await;
    let eq = write_equality_delete_file(&data, wh, &["b"]).await;
    append_and_commit(&data, env.catalog.as_ref(), vec![shared.clone(), eq]).await;

    let after = convert_only(&env)
        .compact()
        .await
        .unwrap()
        .unwrap()
        .table
        .unwrap();
    let id = after.metadata().current_snapshot_id().unwrap();
    let files = live_files_at(&after, id).await;
    assert_eq!(files.len(), 4);
    assert!(files.iter().any(|f| f.file_path() == shared.file_path()));
    let single = files
        .iter()
        .filter(|f| f.referenced_data_file().is_some())
        .exactly_one()
        .unwrap();
    assert_eq!(
        single.referenced_data_file().as_deref(),
        Some(hit.file_path())
    );
    assert_eq!(single.record_count(), 1);
    assert_eq!(scan_rows_at(&after, id).await, vec!["3|z", "5|z"]);
}

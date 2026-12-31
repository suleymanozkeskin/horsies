//! Fenced synchronous task published values (`perennial_task_run_published_values`),
//! the change-notice emission for durable waiters (`perennial_run_change_notices`)
//! and the notice `run_change` that a caller wait listens for.
//!
//! Each publish runs in a single synchronous `READ COMMITTED` transaction with
//! three distinct SQL statements:
//! 1. **Statement 1 (Fence + Upsert):** Locks the running attempt's row in
//!    `perennial_attempt_queue` `FOR NO KEY UPDATE` under
//!    `(task_run_id, retention_class_id, worker_id, claim_generation, attempt)`
//!    in `state IN (3, 5)`, then upserts into the exact leaf partition of
//!    `perennial_task_run_published_values`, incrementing `publish_count` on every
//!    write. Because change-waiter registration locks `perennial_attempt_queue`
//!    `FOR SHARE` and `FOR NO KEY UPDATE` conflicts with `FOR SHARE`, publish
//!    and registration strictly serialize.
//! 2. **Statement 2 (Change-notice probe):** Executes as a separate SQL
//!    statement after Statement 1 so PostgreSQL `READ COMMITTED` takes a fresh
//!    snapshot guaranteed to observe any waiter row committed before Statement 1
//!    acquired `FOR NO KEY UPDATE`, inserting into `perennial_run_change_notices`
//!    with `target_kind = 1, fact_kind = 3, value_name_id` (`ON CONFLICT DO NOTHING`).
//! 3. **Statement 3 (Caller notice):** `perennial_owe_run_change` owes the notice
//!    `run_change` with the task run id, at every publish and whether or not a
//!    waiter exists. The commit rings it through the [`NoticeDrain`] of the call.
//!
//! Read helpers query the exact leaf partition naming `(task_run_id, retention_class_id)`
//! and handle missing leaves (`42P01`) cleanly.

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::claims::{
    is_undefined_table, load_retention_classes_on, registered_class, retention_leaf_name,
};
use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    checkout_batch, column, execute_in, first_row, query_in, query_unnamed_in, read_on,
    read_unnamed_on, roll_back, StatementLog,
};
use crate::broker::enqueue_task::NoticeDrain;
use crate::broker::error::BrokerError;
use crate::broker::value_tree_root::{codec_root_of_task_run_on, CodecRootRead};
use perennial_core_db::db::row_decode::RowDecodeError;
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, PooledConnection, TypedStatement, WorkDeadline,
};
use perennial_core_model::core::lifecycle::AttemptFence;
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, encode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec,
    ValueCodecError, ValueErased,
};

mod named;
#[cfg(test)]
mod named_tests;
mod workflow_run;

pub(crate) use workflow_run::{
    publishing_step_joins, stored_role, PUBLISHED_STEP_VALUE, PUBLISHED_WORK_WITHOUT_END,
};

pub use named::{
    list_task_published_values, list_workflow_published_values_in, NamedPublishedValue,
    StoredPublishedForm, TaskPublishedValueList,
};
pub use workflow_run::{
    read_workflow_published_snapshot, read_workflow_published_value,
    ReadWorkflowPublishedValueOutcome, RunPublishedValue, WorkflowPublishedSnapshot,
    WorkflowPublishedSnapshotOutcome, WorkflowPublishedValue,
};

static PUBLISHED_CHECKOUT_TAG: TypedStatement =
    TypedStatement::new("published_values_checkout", "SELECT 1", &[]);

static RESOLVE_TASK_VALUE_NAME_ID: TypedStatement = TypedStatement::new(
    "published_values_resolve_task_name_id",
    "SELECT value_name_id \
     FROM perennial.perennial_value_names \
     WHERE owner_kind = 1 \
       AND task_name_id = $1 \
       AND name = $2",
    &[ParameterType::Int4, ParameterType::Text],
);

static OWE_RUN_CHANGE: TypedStatement = TypedStatement::new(
    "published_values_owe_run_change",
    "SELECT perennial.perennial_owe_run_change($1)",
    &[ParameterType::Uuid],
);

static INSERT_PUBLISHED_CHANGE_NOTICE: TypedStatement = TypedStatement::new(
    "published_values_emit_change_notice",
    "INSERT INTO perennial.perennial_run_change_notices ( \
         target_id, noticed_at, value_name_id, target_kind, fact_kind \
     ) \
     SELECT DISTINCT w.target_id, $3, $2, 1::smallint, 3::smallint \
     FROM perennial.perennial_run_change_waiters w \
     WHERE w.target_id = $1 \
       AND w.target_kind = 1 \
       AND w.fact_kind = 3 \
       AND w.value_name_id = $2 \
     ON CONFLICT (target_id, fact_kind, value_name_id) DO NOTHING",
    &[
        ParameterType::Uuid,
        ParameterType::Int4,
        ParameterType::Timestamptz,
    ],
);

/// Request to publish a named value for a running task attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishTaskValueRequest {
    pub fence: AttemptFence,
    pub retention_class_id: i16,
    /// Registered `perennial_value_names.value_name_id` (`> 0`) for this task.
    pub value_name_id: i32,
    /// Plain canonical value bytes prior to [`ValueCodec`] framing.
    pub value: Vec<u8>,
    /// Codec root passed to [`ValueCodec`]: the codec root of the task run's
    /// tree ([`perennial_core_model::core::value_codec::value_tree_root`]). The attempt
    /// carries it, so the publish reads no statement for it.
    pub codec_root: CodecRoot,
    /// Optional cluster `stored_value_limit_bytes` cap (clamped to `STORED_VALUE_MAXIMUM`).
    pub stored_value_limit: Option<usize>,
}

/// Outcome of publishing one task value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishTaskValueOutcome {
    /// Value upserted synchronously and 2nd-statement notice probe completed.
    Published {
        published_at: DateTime<Utc>,
        publish_count: i32,
        change_notice_emitted: bool,
    },
    /// Attempt fence did not match an active (`state IN (3, 5)`) queue entry.
    AttemptNotRunning,
    /// Target `perennial_task_run_published_values` leaf table does not exist (`42P01`).
    MissingLeaf { leaf_name: String },
}

/// Decoded payload of a published task value row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishedValueData {
    Decoded(Vec<u8>),
    Erased(ValueErased),
}

/// One row read from `perennial_task_run_published_values`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskPublishedValue {
    pub task_run_id: Uuid,
    pub value_name_id: i32,
    pub publish_count: i32,
    pub attempt: i16,
    pub claim_generation: i64,
    pub published_at: DateTime<Utc>,
    pub value: PublishedValueData,
}

/// Outcome of reading one named published value for a task run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadPublishedValueOutcome {
    Found(TaskPublishedValue),
    NotPublishedYet,
    MissingLeaf { leaf_name: String },
}

/// Errors produced by task published value operations.
#[derive(Debug, thiserror::Error)]
pub enum PublishedValueError {
    #[error("value_name_id must be positive, got {value_name_id}")]
    InvalidValueNameId { value_name_id: i32 },
    #[error("published value codec error: {0}")]
    Codec(#[from] ValueCodecError),
    #[error(transparent)]
    Broker(#[from] BrokerError),
}

impl From<ContractBreach> for PublishedValueError {
    fn from(breach: ContractBreach) -> Self {
        Self::Broker(breach.into())
    }
}

/// Resolves a task's registered `value_name_id` from `perennial_value_names`
/// (`owner_kind = 1`).
pub async fn resolve_task_value_name_id(
    pool: &CorePool,
    log: StatementLog,
    task_name_id: i32,
    name: &str,
) -> Result<Option<i32>, BrokerError> {
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &RESOLVE_TASK_VALUE_NAME_ID, deadline).await?;
    let stmt = RESOLVE_TASK_VALUE_NAME_ID
        .bind()
        .value(&task_name_id)
        .value(&name)
        .finish();
    let rows = read_on(&mut conn, log, &stmt, deadline).await?;
    let Some(row) = first_row(rows) else {
        return Ok(None);
    };
    let id: i32 = column(&row, &RESOLVE_TASK_VALUE_NAME_ID, "value_name_id")?;
    Ok(Some(id))
}

/// Publishes one named value for a running task attempt under `FOR NO KEY UPDATE`
/// fence serialization and emits any owed `perennial_run_change_notices` row in a
/// separate second SQL statement within the same synchronous transaction; owes
/// `run_change` in a third statement and drains it after the commit.
pub async fn publish_task_value(
    pool: &CorePool,
    log: StatementLog,
    drain: NoticeDrain<'_>,
    request: &PublishTaskValueRequest,
    codec: Option<&dyn ValueCodec>,
) -> Result<PublishTaskValueOutcome, PublishedValueError> {
    if request.value_name_id <= 0 {
        return Err(PublishedValueError::InvalidValueNameId {
            value_name_id: request.value_name_id,
        });
    }

    let deadline = pool.worker_parent_work_deadline();
    let mut conn = checkout_batch(pool, &PUBLISHED_CHECKOUT_TAG, deadline).await?;
    let ctx = CodecContext::new(CodecRole::PublishedValue, request.codec_root);
    let stored = encode_stored_bytes(codec, &request.value, &ctx, request.stored_value_limit)?;
    let leaf_name = resolve_leaf_on(
        &mut conn,
        log,
        "perennial_task_run_published_values",
        request.fence.task_run_id,
        request.retention_class_id,
        deadline,
    )
    .await?;

    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .map_err(BrokerError::from)?;

    // Statement 1: FOR NO KEY UPDATE fence on perennial_attempt_queue + leaf upsert.
    let upsert_sql = format!(
        "WITH fence AS ( \
             SELECT 1 \
             FROM perennial.perennial_attempt_queue \
             WHERE task_run_id = $1 \
               AND retention_class_id = $2 \
               AND worker_id = $3 \
               AND claim_generation = $4 \
               AND attempt = $5 \
               AND state IN (3, 5) \
             FOR NO KEY UPDATE \
         ), \
         upserted AS ( \
             INSERT INTO perennial.{leaf_name} AS pv ( \
                 task_run_id, published_at, claim_generation, value_name_id, \
                 publish_count, attempt, retention_class_id, value \
             ) \
             SELECT \
                 $1, perennial.perennial_now(), $4, $6, 1, $5, $2, $7 \
             FROM fence \
             ON CONFLICT (task_run_id, value_name_id, retention_class_id) \
             DO UPDATE SET \
                 published_at = EXCLUDED.published_at, \
                 claim_generation = EXCLUDED.claim_generation, \
                 publish_count = pv.publish_count + 1, \
                 attempt = EXCLUDED.attempt, \
                 value = EXCLUDED.value \
             RETURNING published_at, publish_count \
         ) \
         SELECT published_at, publish_count FROM upserted"
    );

    let rows = match query_unnamed_in(
        &mut tx,
        log,
        "published_values_upsert_leaf",
        &upsert_sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Int8,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Bytea,
        ],
        &[
            &request.fence.task_run_id,
            &request.retention_class_id,
            &request.fence.worker_id,
            &request.fence.claim_generation,
            &request.fence.attempt,
            &request.value_name_id,
            &stored.as_slice(),
        ],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => {
            let _ = tx.rollback(deadline).await;
            return Ok(PublishTaskValueOutcome::MissingLeaf { leaf_name });
        }
        Err(failure) => return Err(BrokerError::from(failure).into()),
    };

    let Some(row) = rows.first() else {
        roll_back(tx, deadline).await?;
        return Ok(PublishTaskValueOutcome::AttemptNotRunning);
    };

    let published_at: DateTime<Utc> =
        decode_col(row, "published_values_upsert_leaf", "published_at")?;
    let publish_count: i32 = decode_col(row, "published_values_upsert_leaf", "publish_count")?;

    // Statement 2: Separate statement in READ COMMITTED takes a fresh snapshot
    // after FOR NO KEY UPDATE completed, guaranteeing visibility of any waiter
    // row registered concurrently under FOR SHARE.
    let notice_stmt = INSERT_PUBLISHED_CHANGE_NOTICE
        .bind()
        .value(&request.fence.task_run_id)
        .value(&request.value_name_id)
        .value(&published_at)
        .finish();
    let inserted_notices = execute_in(&mut tx, log, &notice_stmt, deadline)
        .await
        .map_err(BrokerError::from)?;

    let owe = OWE_RUN_CHANGE
        .bind()
        .value(&request.fence.task_run_id)
        .finish();
    query_in(&mut tx, log, &owe, deadline)
        .await
        .map_err(BrokerError::from)?;

    tx.commit(deadline).await.map_err(BrokerError::from)?;
    drain.after_commit();

    Ok(PublishTaskValueOutcome::Published {
        published_at,
        publish_count,
        change_notice_emitted: inserted_notices > 0,
    })
}

/// Reads one named published value for `(task_run_id, retention_class_id, value_name_id)`
/// directly from its leaf partition.
pub async fn read_published_value(
    pool: &CorePool,
    log: StatementLog,
    task_run_id: Uuid,
    retention_class_id: i16,
    value_name_id: i32,
    codec: Option<&dyn ValueCodec>,
    codec_root: Option<CodecRoot>,
) -> Result<ReadPublishedValueOutcome, PublishedValueError> {
    if value_name_id <= 0 {
        return Err(PublishedValueError::InvalidValueNameId { value_name_id });
    }

    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &PUBLISHED_CHECKOUT_TAG, deadline).await?;
    let leaf_name = resolve_leaf_on(
        &mut conn,
        log,
        "perennial_task_run_published_values",
        task_run_id,
        retention_class_id,
        deadline,
    )
    .await?;

    let sql = format!(
        "SELECT \
             task_run_id, published_at, claim_generation, value_name_id, \
             publish_count, attempt, value \
         FROM perennial.{leaf_name} \
         WHERE task_run_id = $1 \
           AND value_name_id = $2 \
           AND retention_class_id = $3"
    );

    let rows = match read_unnamed_on(
        &mut conn,
        log,
        "published_values_read_one_leaf",
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Int4,
            ParameterType::Int2,
        ],
        &[&task_run_id, &value_name_id, &retention_class_id],
        deadline,
    )
    .await
    {
        Ok(rows) => rows,
        Err(failure) if is_undefined_table(&failure) => {
            return Ok(ReadPublishedValueOutcome::MissingLeaf { leaf_name });
        }
        Err(failure) => return Err(BrokerError::from(failure).into()),
    };

    let Some(row) = rows.first() else {
        return Ok(ReadPublishedValueOutcome::NotPublishedYet);
    };
    let root = match codec_root_of_task_run_on(
        &mut conn,
        log,
        task_run_id,
        retention_class_id,
        codec_root,
        deadline,
    )
    .await?
    {
        CodecRootRead::Root(root) => root,
        CodecRootRead::LeafMissing { leaf_name } => {
            return Ok(ReadPublishedValueOutcome::MissingLeaf { leaf_name });
        }
    };
    let parsed = decode_published_row(row, "published_values_read_one_leaf", codec, root)?;
    Ok(ReadPublishedValueOutcome::Found(parsed))
}

fn decode_published_row(
    row: &perennial_core_db::db::Row,
    statement: &'static str,
    codec: Option<&dyn ValueCodec>,
    root: CodecRoot,
) -> Result<TaskPublishedValue, PublishedValueError> {
    let task_run_id: Uuid = decode_col(row, statement, "task_run_id")?;
    let published_at: DateTime<Utc> = decode_col(row, statement, "published_at")?;
    let claim_generation: i64 = decode_col(row, statement, "claim_generation")?;
    let value_name_id: i32 = decode_col(row, statement, "value_name_id")?;
    let publish_count: i32 = decode_col(row, statement, "publish_count")?;
    let attempt: i16 = decode_col(row, statement, "attempt")?;
    let stored: &[u8] = decode_col(row, statement, "value")?;

    let ctx = CodecContext::new(CodecRole::PublishedValue, root);
    let value = match decode_stored_bytes(codec, stored, &ctx) {
        Ok(plain) => PublishedValueData::Decoded(plain),
        Err(ValueCodecError::Erased(erased)) => PublishedValueData::Erased(erased),
        Err(err) => return Err(PublishedValueError::Codec(err)),
    };

    Ok(TaskPublishedValue {
        task_run_id,
        value_name_id,
        publish_count,
        attempt,
        claim_generation,
        published_at,
        value,
    })
}

async fn resolve_leaf_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    table: &str,
    task_run_id: Uuid,
    retention_class_id: i16,
    deadline: WorkDeadline,
) -> Result<String, BrokerError> {
    let class_meta = load_retention_classes_on(conn, log, &[retention_class_id], deadline).await?;
    let meta = registered_class(
        &class_meta,
        retention_class_id,
        format_args!("task run {task_run_id}"),
    )?;
    retention_leaf_name(table, task_run_id, retention_class_id, meta)
}

fn decode_col<'a, T>(
    row: &'a perennial_core_db::db::Row,
    statement: &'static str,
    column: &'static str,
) -> Result<T, BrokerError>
where
    T: tokio_postgres::types::FromSql<'a>,
{
    row.try_get(column).map_err(|cause| {
        BrokerError::RowDecode(RowDecodeError::Column {
            statement,
            column,
            cause,
        })
    })
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use chrono::Duration as ChronoDuration;
    use tokio::sync::oneshot;

    use super::*;
    use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
    use crate::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
    use crate::history::identity::uuid7::mint_task_id_at;
    use crate::test_support::sql;
    use crate::test_support::task_send_fixture::TaskSendFixture;

    pub(super) struct XorCodec {
        pub(super) key: u8,
        pub(super) erased_root: Option<CodecRoot>,
    }

    impl ValueCodec for XorCodec {
        fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
            data.iter().map(|b| b ^ self.key).collect()
        }

        fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
            if self.erased_root == Some(context.root) {
                return None;
            }
            Some(data.iter().map(|b| b ^ self.key).collect())
        }
    }

    pub(super) async fn register_value_name(
        fx: &TaskSendFixture,
        task_name: &str,
        value_name: &str,
    ) -> i32 {
        let task_name_id = fx.ids.task_names[task_name];
        let next_id: i32 = sql::query_scalar(
            "SELECT coalesce(max(value_name_id), 0) + 1 FROM perennial.perennial_value_names",
        )
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        sql::query(
            "INSERT INTO perennial.perennial_value_names (value_name_id, workflow_id, task_name_id, owner_kind, name) \
             VALUES ($1, NULL, $2, 1, $3)",
        )
        .bind(next_id)
        .bind(task_name_id)
        .bind(value_name)
        .execute(&fx.pool)
        .await
        .unwrap();
        next_id
    }

    pub(super) async fn send_and_begin(fx: &TaskSendFixture, tag: &str) -> (Uuid, AttemptFence) {
        let cfg = PrepareSendConfig::default();
        let item = TaskSendItem::new("plain_task", fx.period_14d_class, tag.as_bytes().to_vec());
        let ans = send_task(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &prepare_task_send(&item, &cfg).unwrap(),
            SendMode::Fresh,
        )
        .await
        .unwrap();
        let task_run_id = match ans.item {
            SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
            other => panic!("expected Sent, got {other:?}"),
        };

        let worker_id = fx.ids.worker_id;
        let gen: i64 = sql::query_scalar(
            "UPDATE perennial.perennial_attempt_queue \
             SET state = 3, \
                 worker_id = $2, \
                 claim_generation = nextval('perennial.perennial_claim_generation'), \
                 claimed_at = perennial.perennial_now(), \
                 begun_at = perennial.perennial_now(), \
                 lease_until = perennial.perennial_now() + interval '60 seconds', \
                 claims = 1 \
             WHERE task_run_id = $1 AND state = 1 \
             RETURNING claim_generation",
        )
        .bind(task_run_id)
        .bind(worker_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();

        let fence = AttemptFence::new(task_run_id, gen, worker_id, 1).unwrap();
        (task_run_id, fence)
    }

    #[tokio::test]
    async fn publish_upsert_increments_count_supports_codec_and_persists_after_end() {
        let fx = TaskSendFixture::new().await;
        let progress_id = register_value_name(&fx, "plain_task", "progress").await;
        let stage_id = register_value_name(&fx, "plain_task", "stage").await;
        assert_eq!(
            resolve_task_value_name_id(
                &fx.core,
                StatementLog::Off,
                fx.ids.task_names["plain_task"],
                "progress"
            )
            .await
            .unwrap(),
            Some(progress_id)
        );
        assert_eq!(
            resolve_task_value_name_id(
                &fx.core,
                StatementLog::Off,
                fx.ids.task_names["plain_task"],
                "nonexistent"
            )
            .await
            .unwrap(),
            None
        );

        let (task_run_id, fence) = send_and_begin(&fx, "pub-upsert").await;
        let codec = XorCodec {
            key: 0x3C,
            erased_root: None,
        };

        // Before first publish -> NotPublishedYet.
        let before = read_published_value(
            &fx.core,
            StatementLog::Off,
            task_run_id,
            fx.period_14d_class,
            progress_id,
            Some(&codec),
            None,
        )
        .await
        .unwrap();
        assert_eq!(before, ReadPublishedValueOutcome::NotPublishedYet);

        // First publish -> publish_count = 1, no waiters -> change_notice_emitted = false.
        let p1 = publish_task_value(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &PublishTaskValueRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                value_name_id: progress_id,
                value: br#"{"pct":30}"#.to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
                stored_value_limit: None,
            },
            Some(&codec),
        )
        .await
        .unwrap();
        assert!(matches!(
            p1,
            PublishTaskValueOutcome::Published {
                publish_count: 1,
                change_notice_emitted: false,
                ..
            }
        ));

        // Second publish on same name -> publish_count = 2.
        let p2 = publish_task_value(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &PublishTaskValueRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                value_name_id: progress_id,
                value: br#"{"pct":100}"#.to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
                stored_value_limit: None,
            },
            Some(&codec),
        )
        .await
        .unwrap();
        assert!(matches!(
            p2,
            PublishTaskValueOutcome::Published {
                publish_count: 2,
                change_notice_emitted: false,
                ..
            }
        ));

        // Publish second named slot.
        let p_stage = publish_task_value(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &PublishTaskValueRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                value_name_id: stage_id,
                value: br#""charging""#.to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
                stored_value_limit: None,
            },
            Some(&codec),
        )
        .await
        .unwrap();
        assert!(matches!(
            p_stage,
            PublishTaskValueOutcome::Published {
                publish_count: 1,
                ..
            }
        ));

        // End task run via perennial_end_task_run.
        let end_status: String = sql::query_scalar(
            "SELECT write_status FROM perennial.perennial_end_task_run( \
                 p_task_run_id => $1, \
                 p_retention_class_id => $2, \
                 p_ended_by => 1::smallint, \
                 p_outcome => 1::smallint, \
                 p_worker_id => $3, \
                 p_claim_generation => $4, \
                 p_attempt => 1::smallint, \
                 p_ended_how => 19::smallint, \
                 p_result => '\\x007b7d'::bytea \
             )",
        )
        .bind(task_run_id)
        .bind(fx.period_14d_class)
        .bind(fence.worker_id)
        .bind(fence.claim_generation)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(end_status, "APPLIED");

        // Publish after end is rejected by the fence.
        let after_end = publish_task_value(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &PublishTaskValueRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                value_name_id: progress_id,
                value: br#"{"pct":101}"#.to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
                stored_value_limit: None,
            },
            Some(&codec),
        )
        .await
        .unwrap();
        assert_eq!(after_end, PublishTaskValueOutcome::AttemptNotRunning);

        // Published values remain readable after task run ends.
        let read_stage = read_published_value(
            &fx.core,
            StatementLog::Off,
            task_run_id,
            fx.period_14d_class,
            stage_id,
            Some(&codec),
            None,
        )
        .await
        .unwrap();
        match read_stage {
            ReadPublishedValueOutcome::Found(found) => {
                assert_eq!((found.value_name_id, found.publish_count), (stage_id, 1));
                assert_eq!(
                    found.value,
                    PublishedValueData::Decoded(br#""charging""#.to_vec())
                );
            }
            other => panic!("expected Found, got {other:?}"),
        }

        // Erased codec reports PublishedValueData::Erased cleanly.
        let erased = XorCodec {
            key: 0x3C,
            erased_root: Some(CodecRoot::task_run(task_run_id)),
        };
        let read_erased = read_published_value(
            &fx.core,
            StatementLog::Off,
            task_run_id,
            fx.period_14d_class,
            progress_id,
            Some(&erased),
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            read_erased,
            ReadPublishedValueOutcome::Found(TaskPublishedValue {
                value: PublishedValueData::Erased(_),
                ..
            })
        ));
    }

    #[tokio::test]
    async fn for_no_key_update_serializes_with_for_share_waiter_registration_and_emits_notice() {
        let fx = TaskSendFixture::new().await;
        let progress_id = register_value_name(&fx, "plain_task", "progress").await;
        let (task_run_id, fence) = send_and_begin(&fx, "pub-race").await;
        let waiter_run_id = fx.mint_id_at_db_now().await;

        // Session A simulates a ChangeOf.published_value waiter registration:
        // holds FOR SHARE on perennial_attempt_queue, inserts waiter row, then commits.
        let (locked_tx, locked_rx) = oneshot::channel::<()>();
        let url_a = fx.pool.url().to_owned();
        let retention_class = fx.period_14d_class;
        let session_a = tokio::spawn(async move {
            let mut client = crate::test_support::connect(&url_a).await;
            let tx = client.transaction().await.unwrap();
            let _ = tx
                .query_one(
                    "SELECT task_run_id FROM perennial.perennial_attempt_queue WHERE task_run_id = $1 FOR SHARE",
                    &[&task_run_id],
                )
                .await
                .unwrap();
            let _ = locked_tx.send(());

            // Hold FOR SHARE briefly so Session B blocks on FOR NO KEY UPDATE.
            tokio::time::sleep(Duration::from_millis(150)).await;

            tx.execute(
                "INSERT INTO perennial.perennial_run_change_waiters ( \
                     target_id, waiter_run_id, waiter_step_seq, value_name_id, \
                     seen_publish_count, waiter_retention_class_id, \
                     target_kind, fact_kind \
                 ) VALUES ($1, $2, 1, $3, 0, $4, 1, 3)",
                &[&task_run_id, &waiter_run_id, &progress_id, &retention_class],
            )
            .await
            .unwrap();
            tx.commit().await.unwrap();
        });

        locked_rx.await.unwrap();

        // Session B publishes concurrently: Statement 1 blocks on FOR NO KEY UPDATE
        // until Session A commits, and Statement 2 takes a fresh READ COMMITTED
        // snapshot that sees Session A's newly committed waiter row!
        let outcome = publish_task_value(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &PublishTaskValueRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                value_name_id: progress_id,
                value: br#"{"pct":50}"#.to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
                stored_value_limit: None,
            },
            None,
        )
        .await
        .unwrap();

        session_a.await.unwrap();

        assert!(matches!(
            outcome,
            PublishTaskValueOutcome::Published {
                publish_count: 1,
                change_notice_emitted: true,
                ..
            }
        ));

        let notices: i64 = sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_run_change_notices \
             WHERE target_id = $1 AND target_kind = 1 AND fact_kind = 3 AND value_name_id = $2",
        )
        .bind(task_run_id)
        .bind(progress_id)
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        assert_eq!(notices, 1);

        // Second publish with the same notice already queued succeeds cleanly (ON CONFLICT DO NOTHING).
        let second = publish_task_value(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &PublishTaskValueRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                value_name_id: progress_id,
                value: br#"{"pct":75}"#.to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
                stored_value_limit: None,
            },
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            second,
            PublishTaskValueOutcome::Published {
                publish_count: 2,
                change_notice_emitted: false,
                ..
            }
        ));
    }

    #[tokio::test]
    async fn missing_leaf_returns_missing_leaf_on_write_and_reads() {
        let fx = TaskSendFixture::new().await;
        let far_past = Utc::now() - ChronoDuration::days(400);
        let uncovered_id = mint_task_id_at(far_past.timestamp_millis()).unwrap();
        let fence = AttemptFence::new(uncovered_id, 1, fx.ids.worker_id, 1).unwrap();

        let pub_res = publish_task_value(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &PublishTaskValueRequest {
                fence,
                retention_class_id: fx.period_14d_class,
                value_name_id: 1,
                value: b"1".to_vec(),
                codec_root: CodecRoot::task_run(fence.task_run_id),
                stored_value_limit: None,
            },
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            pub_res,
            PublishTaskValueOutcome::MissingLeaf { .. }
        ));

        let read_one = read_published_value(
            &fx.core,
            StatementLog::Off,
            uncovered_id,
            fx.period_14d_class,
            1,
            None,
            None,
        )
        .await
        .unwrap();
        assert!(matches!(
            read_one,
            ReadPublishedValueOutcome::MissingLeaf { .. }
        ));

        let listed = list_task_published_values(
            &fx.core,
            StatementLog::Off,
            uncovered_id,
            fx.period_14d_class,
            1_024,
        )
        .await
        .unwrap();
        assert!(matches!(listed, TaskPublishedValueList::MissingLeaf { .. }));
    }
    async fn owed_run_changes(fx: &TaskSendFixture, task_run_id: Uuid) -> i64 {
        sql::query_scalar(
            "SELECT count(*) FROM perennial.perennial_notice_outbox \
             WHERE channel = 'run_change' AND payload = $1",
        )
        .bind(task_run_id.to_string())
        .fetch_one(&fx.pool)
        .await
        .unwrap()
    }

    fn publish_request(
        fence: AttemptFence,
        fx: &TaskSendFixture,
        value_name_id: i32,
    ) -> PublishTaskValueRequest {
        PublishTaskValueRequest {
            fence,
            retention_class_id: fx.period_14d_class,
            value_name_id,
            value: br#"{"pct":1}"#.to_vec(),
            codec_root: CodecRoot::task_run(fence.task_run_id),
            stored_value_limit: None,
        }
    }

    #[tokio::test]
    async fn each_publish_of_a_task_value_owes_run_change_with_no_waiter_anywhere() {
        let fx = TaskSendFixture::new().await;
        let progress_id = register_value_name(&fx, "plain_task", "progress").await;
        let (task_run_id, fence) = send_and_begin(&fx, "pub-owes").await;
        assert_eq!(owed_run_changes(&fx, task_run_id).await, 0);
        let request = publish_request(fence, &fx, progress_id);
        for expected in 1..=2_i64 {
            let outcome = publish_task_value(
                &fx.core,
                StatementLog::Off,
                NoticeDrain::LeaveInOutbox,
                &request,
                None,
            )
            .await
            .unwrap();
            assert!(matches!(
                outcome,
                PublishTaskValueOutcome::Published {
                    change_notice_emitted: false,
                    ..
                }
            ));
            assert_eq!(owed_run_changes(&fx, task_run_id).await, expected);
        }
    }

    #[tokio::test]
    async fn a_task_published_value_wait_wakes_on_the_run_change_notice_of_a_publish() {
        use crate::broker::process_listener::ProcessListener;
        use crate::broker::task_waits::{
            wait_task_run_published, TaskPublishedWaitOutcome, TaskWaitOptions,
        };
        use perennial_core_db::db::ConnectPurpose;
        use perennial_core_model::core::config::socket::DEFAULT_SOCKET_SETTINGS;

        let fx = TaskSendFixture::new().await;
        let progress_id = register_value_name(&fx, "plain_task", "progress").await;
        let (task_run_id, fence) = send_and_begin(&fx, "pub-wakes").await;
        let listener = ProcessListener::on_session_url(
            fx.pool.url(),
            DEFAULT_SOCKET_SETTINGS,
            ConnectPurpose::Writes,
        );
        let core = std::sync::Arc::new(crate::broker::pools::session_core_pool_for_test_url(
            fx.pool.url(),
            2,
        ));
        let class = fx.period_14d_class;
        let started = tokio::time::Instant::now();
        let waiter = tokio::spawn(async move {
            // A repoll slice far past the test: only the notice can wake the wait in time.
            let options = TaskWaitOptions::default()
                .with_timeout(Some(Duration::from_secs(60)))
                .with_repoll_slice(Duration::from_secs(120));
            wait_task_run_published(
                &core,
                Some(&listener),
                StatementLog::Off,
                task_run_id,
                class,
                progress_id,
                0,
                &options,
                None,
            )
            .await
        });
        perennial_core_db::db_test_support::listening::until_the_wait_listens(fx.pool.url()).await;
        assert!(!waiter.is_finished(), "nothing is published yet");
        publish_task_value(
            &fx.core,
            StatementLog::Off,
            NoticeDrain::LeaveInOutbox,
            &publish_request(fence, &fx, progress_id),
            None,
        )
        .await
        .unwrap();
        let _sent: (i32, i32) = sql::query_as(
            "SELECT notices_sent, gap_rows_taken FROM perennial.perennial_send_owed_notices(1000)",
        )
        .fetch_one(&fx.pool)
        .await
        .unwrap();
        let outcome = tokio::time::timeout(Duration::from_secs(20), waiter)
            .await
            .expect("the run_change notice wakes the wait long before its slice")
            .unwrap()
            .unwrap();
        assert!(
            matches!(
                outcome,
                TaskPublishedWaitOutcome::Published(ref value) if value.publish_count == 1
            ),
            "got {outcome:?}"
        );
        assert!(started.elapsed() < Duration::from_secs(30));
    }

    /// Proves that `decode_published_row` borrows `value` as `&[u8]` directly
    /// from the `tokio_postgres::Row` wire buffer without an intermediate
    /// `Vec<u8>` copy before `ValueCodec::decode`.
    #[tokio::test]
    async fn decode_published_row_borrows_stored_bytes_directly_from_row() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct PointerCodec {
            last_input_ptr: AtomicUsize,
            last_input_len: AtomicUsize,
        }

        impl ValueCodec for PointerCodec {
            fn encode(&self, data: &[u8], _ctx: &CodecContext) -> Vec<u8> {
                data.to_vec()
            }

            fn decode(&self, data: &[u8], _ctx: &CodecContext) -> Option<Vec<u8>> {
                self.last_input_ptr
                    .store(data.as_ptr() as usize, Ordering::SeqCst);
                self.last_input_len.store(data.len(), Ordering::SeqCst);
                Some(data.to_vec())
            }
        }

        let fx = TaskSendFixture::new().await;
        let codec = PointerCodec {
            last_input_ptr: AtomicUsize::new(0),
            last_input_len: AtomicUsize::new(0),
        };
        let mut stored = Vec::with_capacity(64 * 1024 + 1);
        stored.push(perennial_core_model::core::value_codec::CODEC_HEADER_CUSTOM);
        stored.extend_from_slice(&vec![b'p'; 64 * 1024]);

        let stmt = perennial_core_db::db::TypedStatement::new(
            "test_published_row_borrow",
            "SELECT $1::uuid AS task_run_id, \
                    now() AS published_at, \
                    1::bigint AS claim_generation, \
                    1::integer AS value_name_id, \
                    1::integer AS publish_count, \
                    1::smallint AS attempt, \
                    $2::bytea AS value",
            &[ParameterType::Uuid, ParameterType::Bytea],
        );
        let task_run_id = Uuid::new_v4();
        let deadline = fx.core.worker_parent_work_deadline();
        let mut conn = fx
            .core
            .checkout_before(perennial_core_db::db::CheckoutClass::Batch, deadline)
            .await
            .expect("checkout");
        let rows = conn
            .query(
                &stmt.bind().value(&task_run_id).value(&stored).finish(),
                deadline,
            )
            .await
            .expect("query synthetic published row");
        let row = &rows[0];
        let row_bytes: &[u8] = row.get("value");
        let expected_ptr = row_bytes.as_ptr() as usize + 1;

        let decoded = decode_published_row(
            row,
            "test_published_row_borrow",
            Some(&codec),
            CodecRoot::task_run(task_run_id),
        )
        .expect("decode published row");
        assert_eq!(codec.last_input_ptr.load(Ordering::SeqCst), expected_ptr);
        assert_eq!(codec.last_input_len.load(Ordering::SeqCst), 64 * 1024);
        assert!(matches!(
            decoded.value,
            PublishedValueData::Decoded(ref bytes) if bytes.len() == 64 * 1024
        ));
    }
}

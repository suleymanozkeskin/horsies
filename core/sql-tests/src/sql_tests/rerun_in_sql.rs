//! Database and SQL contract tests for 0.9.0 task reruns (`origin = 3`):
//! - baseline CHECK constraints on `perennial_task_runs`, `perennial_operator_commands`
//!   (`kind = 10`), `perennial_caller_commands` (`kind = 4`), and `perennial_app_outbox`
//!   (`kind = 4`);
//! - direct reruns of plain (`origin = 1`), rerun-of-rerun (`origin = 3`),
//!   workflow step (`origin = 4`), step hook (`origin = 5`), and run hook
//!   (`origin = 6`) source runs;
//! - `ValueCodec` re-framing and `ValueErased` refusal vs explicit override;
//! - retention-drop (`42P01` and `purged_at IS NOT NULL`) refusal;
//! - inline unkeyed caller-transaction rerun (atomic rollback + limited `state = 7`
//!   with zero limit-key lock contention);
//! - held keyed caller-transaction rerun (`Once` finite and `Once.forever`) and
//!   separate app-database outbox rerun relayed by `worker::relay` and observed
//!   via `call_answer_perennial` / `call_answer_outbox`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use chrono::Utc;
use tokio_postgres::error::SqlState;
use uuid::Uuid;

use super::harness::BaselineDatabase;
use perennial_core_db::db::{IsolationLevel, TypedStatement};
use perennial_core_model::core::config::app_databases::AppDatabaseName;
use perennial_core_model::core::defaults::LOCK_NS_LIMIT_KEY;
use perennial_core_model::core::lifecycle::AttemptQueueState;
use perennial_core_model::core::task::{SendOnce, TaskRunOrigin};
use perennial_core_model::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, ValueCodec, CODEC_HEADER_CUSTOM,
};
use perennial_core_store::broker::core_rows::{checkout_batch, roll_back, StatementLog};
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendLimitDisposition, SendMode,
};
use perennial_core_store::broker::history_reads::{read_task_run_detail, read_task_run_input};
use perennial_core_store::broker::outbox::{
    call_answer_outbox, call_answer_perennial, ensure_app_outbox_schema,
    outbox_rerun_prepared_in_tx, AppOutbox, AppliedCommandOutcome, CallAnswerOutcome,
    CallRefusedAtApply, CallerCommandKind, DeferredCallStorage, TaskRerunCommandPayload,
};
use perennial_core_store::broker::partition_maintenance::{
    close_eligible_ranges, drop_expired_ranges, ensure_partition_coverage,
};
use perennial_core_store::broker::pools::core_pool_for_test_url;
use perennial_core_store::broker::run_limits::run_arrival_pass;
use perennial_core_store::history::commands::{CloseOptions, CoverageOptions, DropOptions};
use perennial_core_store::history::ddl::runtime_names::period_leaf_name;
use perennial_core_store::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendItem, TaskSendTrace,
};
use perennial_core_store::history::identity::uuid7::{
    mint_engine_v8_id, mint_task_id, mint_task_id_at,
};
use perennial_core_store::history::periods::aligned_range_for_date;
use perennial_core_store::history::reads::{
    DecodedValue, TaskAbsenceReason, TaskReadOutcome, TaskRunLifecycleState,
};
use perennial_core_store::history::rerun::{
    outbox_rerun_task_in_tx, prepare_task_rerun_on_pool, rerun_task, rerun_task_in_caller_tx,
    to_rerun_command_payload, CallerRerunOutcome, OutboxRerunOutcome, PrepareTaskRerunOutcome,
    TaskRerunAnswer, TaskRerunRefusal, TaskRerunRequest, OPERATOR_COMMAND_TASK_RERUN,
};
use perennial_core_store::test_support::sql;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::test_support::TestDatabase;
use perennial_core_worker::worker::relay::{relay_app_outbox, relay_same_db_commands};

struct ErasableXorCodec {
    key_byte: u8,
    erased: AtomicBool,
}

impl ErasableXorCodec {
    fn new(key_byte: u8) -> Self {
        Self {
            key_byte,
            erased: AtomicBool::new(false),
        }
    }
}

impl ValueCodec for ErasableXorCodec {
    fn encode(&self, plain: &[u8], ctx: &CodecContext) -> Vec<u8> {
        let salt = self.key_byte ^ ctx.root.uuid().as_bytes()[15];
        plain.iter().map(|b| b ^ salt).collect()
    }

    fn decode(&self, encoded: &[u8], ctx: &CodecContext) -> Option<Vec<u8>> {
        if self.erased.load(Ordering::SeqCst) {
            return None;
        }
        let salt = self.key_byte ^ ctx.root.uuid().as_bytes()[15];
        Some(encoded.iter().map(|b| b ^ salt).collect())
    }
}

async fn seed_error_code(fx: &TaskSendFixture, id: i32, code: &str) {
    sql::query(
        "INSERT INTO perennial.perennial_error_codes (error_code_id, code) \
         VALUES ($1, $2) ON CONFLICT (code) DO NOTHING",
    )
    .bind(id)
    .bind(code)
    .execute(&fx.pool)
    .await
    .unwrap();
}

async fn send_and_fail_plain_task_in_class(
    fx: &TaskSendFixture,
    task_name: &str,
    retention_class_id: i16,
    plain_input: &[u8],
    once: Option<SendOnce>,
    declared_limit: Option<DeclaredRunLimitBinding>,
    cfg: &PrepareSendConfig<'_>,
) -> Uuid {
    seed_error_code(fx, 9101, "CUSTOM_FAIL").await;
    let mut item = TaskSendItem::new(task_name, retention_class_id, plain_input.to_vec());
    item.priority = 37;
    item.max_attempts = 2;
    item.once = once;
    item.declared_run_limit = declared_limit;
    item.trace = Some(TaskSendTrace {
        trace_id: Uuid::new_v4(),
        trace_carrier: "{\"traceparent\":\"00-source-span\"}".to_owned(),
    });
    let prepared = prepare_task_send(&item, cfg).unwrap();
    let task_run_id = match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .unwrap()
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    let claim_gen: i64 = sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 3, \
             worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), \
             begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', \
             claims = 1 \
         WHERE task_run_id = $1 \
         RETURNING claim_generation",
    )
    .bind(task_run_id)
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();

    let status: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 2::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => 19::smallint, p_error_code => 'CUSTOM_FAIL', \
             p_error_message => 'boom' \
         )",
    )
    .bind(task_run_id)
    .bind(retention_class_id)
    .bind(fx.ids.worker_id)
    .bind(claim_gen)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(status, "APPLIED");
    task_run_id
}

async fn send_and_fail_plain_task(
    fx: &TaskSendFixture,
    task_name: &str,
    plain_input: &[u8],
    once: Option<SendOnce>,
    declared_limit: Option<DeclaredRunLimitBinding>,
    cfg: &PrepareSendConfig<'_>,
) -> Uuid {
    send_and_fail_plain_task_in_class(
        fx,
        task_name,
        fx.period_14d_class,
        plain_input,
        once,
        declared_limit,
        cfg,
    )
    .await
}

async fn send_and_complete_plain_task(fx: &TaskSendFixture, task_name: &str) -> Uuid {
    let cfg = PrepareSendConfig::default();
    let item = TaskSendItem::new(task_name, fx.period_14d_class, b"{\"ok\":1}".to_vec());
    let prepared = prepare_task_send(&item, &cfg).unwrap();
    let task_run_id = match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .unwrap()
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    let claim_gen: i64 = sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 3, \
             worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), \
             begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', \
             claims = 1 \
         WHERE task_run_id = $1 \
         RETURNING claim_generation",
    )
    .bind(task_run_id)
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();

    let status: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 1::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => 19::smallint, p_result => $5 \
         )",
    )
    .bind(task_run_id)
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(claim_gen)
    .bind(&b"\x00\"done\""[..])
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(status, "APPLIED");
    task_run_id
}

async fn setup_workflow_class_and_seed_origin_task(
    fx: &TaskSendFixture,
    wf_class_id: i16,
    origin: TaskRunOrigin,
    plain_input: &[u8],
) -> (Uuid, Uuid) {
    seed_error_code(fx, 9102, "STEP_ERR").await;
    sql::query(
        "INSERT INTO perennial.perennial_retention_classes \
             (retention_class_id, family, kind, period_days, leaf_days) \
         VALUES ($1, 2, 1, 14, 1) \
         ON CONFLICT (retention_class_id) DO NOTHING",
    )
    .bind(wf_class_id)
    .execute(&fx.pool)
    .await
    .unwrap();

    let db_now: chrono::DateTime<Utc> = sql::query_scalar("SELECT perennial.perennial_now()")
        .fetch_one(&fx.pool)
        .await
        .unwrap();
    let _ = ensure_partition_coverage(&fx.core, StatementLog::Off, &CoverageOptions::default())
        .await
        .unwrap();

    let (plain_task_id, options_id, route_id): (i32, i32, i32) = sql::query_as(
        "SELECT t.task_name_id, t.options_id, r.route_id \
         FROM perennial.perennial_task_names t \
         JOIN perennial.perennial_claim_routes r \
           ON r.kind = 1 AND r.queue_id = t.queue_id AND r.execution_mode = t.execution_mode \
         WHERE t.name = 'plain_task'",
    )
    .fetch_one(&fx.pool)
    .await
    .unwrap();

    let ts_ms = db_now.timestamp_millis();
    let wf_run_id = mint_task_id_at(ts_ms).unwrap();
    let origin_code = origin.to_db_code();
    let task_run_id = mint_engine_v8_id(
        ts_ms,
        b"perennial:sql_test_wf_task",
        &[wf_run_id.as_bytes(), &origin_code.to_be_bytes()],
    );
    let step_seq: Option<i32> = matches!(
        origin,
        TaskRunOrigin::WorkflowStep | TaskRunOrigin::StepHook
    )
    .then_some(1);
    let hook_index: Option<i16> =
        matches!(origin, TaskRunOrigin::StepHook | TaskRunOrigin::RunHook).then_some(1);

    // The owning workflow run: a root of its own tree, so its id is the codec root of its tasks.
    sql::query(
        "INSERT INTO perennial.perennial_workflow_runs \
             (id, root_workflow_run_id, request_digest, started_at, due_at, workflow_version_id, \
              open_steps, failed_steps, next_ended_rank, state, state_change_seq, \
              form, depth, wake_up_state, wake_up_crash_count, wake_up_suspect_count, \
              wake_up_placement, build_stage, origin, retention_class_id, input, \
              run_trace_id, run_span_id) \
         VALUES ($1, $1, $1, $2, $2, 1, 0, 0, 1, 1, 1, 1, 0, 1, 0, 0, 1, 2, 1, $3, '\\x00'::bytea, \
                 perennial.perennial_mint_trace_id(), perennial.perennial_mint_span_id())",
    )
    .bind(wf_run_id)
    .bind(db_now)
    .bind(wf_class_id)
    .execute(&fx.pool)
    .await
    .unwrap();

    let encoded_input = encode_stored_bytes(
        None,
        plain_input,
        &CodecContext::new(
            CodecRole::Input,
            perennial_core_model::core::value_codec::CodecRoot::workflow_run(wf_run_id),
        ),
        None,
    )
    .unwrap();

    sql::query(
        "INSERT INTO perennial.perennial_task_runs ( \
             id, workflow_run_id, sent_at, due_at, task_name_id, route_id, options_id, \
             step_seq, priority, max_attempts, retention_class_id, origin, hook_index, \
             invocation, input \
         ) VALUES ( \
             $1, $2, $3, $3, $4, $5, $6, \
             $7, 45, 2, $8, $9, $10, 1, $11 \
         )",
    )
    .bind(task_run_id)
    .bind(wf_run_id)
    .bind(db_now)
    .bind(plain_task_id)
    .bind(route_id)
    .bind(options_id)
    .bind(step_seq)
    .bind(wf_class_id)
    .bind(origin_code)
    .bind(hook_index)
    .bind(&encoded_input)
    .execute(&fx.pool)
    .await
    .unwrap();

    let err_code_id: i32 = sql::query_scalar(
        "SELECT error_code_id FROM perennial.perennial_error_codes WHERE code = 'STEP_ERR'",
    )
    .fetch_one(&fx.pool)
    .await
    .unwrap();

    sql::query(
        "INSERT INTO perennial.perennial_task_run_ends ( \
             task_run_id, xact_id, ended_at, claimed_at, began_at, claim_generation, \
             worker_id, error_code_id, task_name_id, final_attempt, claims, ended_how, \
             outcome, ended_by, retention_class_id, origin, error_message \
         ) VALUES ( \
             $1, pg_current_xact_id()::text::bigint, $2, $2, $2, 1, \
             $3, $4, $5, 1, 1, 19, 2, 1, $6, $7, 'workflow task failed' \
         )",
    )
    .bind(task_run_id)
    .bind(db_now)
    .bind(fx.ids.worker_id)
    .bind(err_code_id)
    .bind(plain_task_id)
    .bind(wf_class_id)
    .bind(origin_code)
    .execute(&fx.pool)
    .await
    .unwrap();

    // The end of a step task run keeps its values in the outcome row of its step.
    if origin == TaskRunOrigin::WorkflowStep {
        sql::query(
            "INSERT INTO perennial.perennial_workflow_run_step_outcomes ( \
                 workflow_run_id, recorded_at, step_seq, error_code_id, outcome_kind, \
                 retention_class_id, envelope \
             ) VALUES ($1, $2, 1, $3, 2, $4, '\\x006e756c6c'::bytea)",
        )
        .bind(wf_run_id)
        .bind(db_now)
        .bind(err_code_id)
        .bind(wf_class_id)
        .execute(&fx.pool)
        .await
        .unwrap();
    }

    (wf_run_id, task_run_id)
}

#[tokio::test]
async fn rerun_schema_check_constraints_enforce_operator_and_caller_command_rules() {
    let database = BaselineDatabase::create(&[]).await;
    let session = database.session().await;
    let client = session.client();

    let cmd_id = mint_task_id().unwrap();
    let subj_id = mint_task_id().unwrap();
    let issuer_id = mint_task_id().unwrap();

    // kind = 10 requires answer = 3 AND answer_detail IS NOT NULL.
    let err = client
        .execute(
            "INSERT INTO perennial.perennial_operator_commands \
                 (command_id, subject_id, applied_at, kind, answer, answer_detail, operator_reason) \
             VALUES ($1, $2, perennial.perennial_now(), 10, 3, NULL, 'missing detail')",
            &[&cmd_id, &subj_id],
        )
        .await
        .expect_err("kind = 10 without answer_detail must fail CHECK");
    assert_eq!(err.code(), Some(&SqlState::CHECK_VIOLATION));

    // kind = 10 forbids issued_by_run_id IS NOT NULL.
    let err = client
        .execute(
            "INSERT INTO perennial.perennial_operator_commands \
                 (command_id, subject_id, issued_by_run_id, applied_at, kind, answer, answer_detail, operator_reason) \
             VALUES ($1, $2, $3, perennial.perennial_now(), 10, 3, '\\x01'::bytea, 'from run')",
            &[&cmd_id, &subj_id, &issuer_id],
        )
        .await
        .expect_err("kind = 10 with issued_by_run_id must fail CHECK");
    assert_eq!(err.code(), Some(&SqlState::CHECK_VIOLATION));

    // Valid kind = 10 row succeeds.
    client
        .execute(
            "INSERT INTO perennial.perennial_operator_commands \
                 (command_id, subject_id, applied_at, kind, answer, answer_detail, operator_reason) \
             VALUES ($1, $2, perennial.perennial_now(), 10, 3, '\\x01'::bytea, 'valid operator rerun')",
            &[&cmd_id, &subj_id],
        )
        .await
        .expect("valid kind = 10 operator command must succeed");
}

#[tokio::test]
async fn direct_rerun_covers_plain_chain_workflow_step_and_hook_origins_with_codec() {
    let fx = TaskSendFixture::new().await;
    let codec = ErasableXorCodec::new(0x3C);
    let cfg = PrepareSendConfig::default().with_codec(&codec);

    // 1. Plain task (origin = 1) -> rerun (origin = 3) -> rerun-of-rerun preserving root.
    let src_plain =
        send_and_fail_plain_task(&fx, "plain_task", b"{\"invoice\":42}", None, None, &cfg).await;

    let cmd1 = mint_task_id().unwrap();
    let mut req1 = TaskRerunRequest::new(src_plain, fx.period_14d_class, "retry invoice 42");
    req1.command_id = Some(cmd1);
    let caller_trace_id = Uuid::new_v4();
    req1.trace = Some(TaskSendTrace {
        trace_id: caller_trace_id,
        trace_carrier: "{\"traceparent\":\"00-rerun-span\"}".to_owned(),
    });

    let answer1 = rerun_task(
        &fx.core,
        StatementLog::Off,
        None,
        &req1,
        &cfg,
        SendMode::Fresh,
    )
    .await
    .unwrap();
    let rerun1_id = match answer1 {
        TaskRerunAnswer::Enqueued {
            new_task_run_id,
            source_task_run_id,
            rerun_root_task_run_id,
            ..
        } => {
            assert_eq!(source_task_run_id, src_plain);
            assert_eq!(rerun_root_task_run_id, src_plain);
            new_task_run_id
        }
        other => panic!("expected Enqueued, got {other:?}"),
    };

    // Verify stored row provenance, codec re-framing under new id, and operator command row.
    let TaskReadOutcome::Found(detail1) = read_task_run_detail(
        &fx.core,
        StatementLog::Off,
        rerun1_id,
        Some(fx.period_14d_class),
        Some(&codec),
        None,
    )
    .await
    .unwrap() else {
        panic!("expected rerun1 detail");
    };
    assert_eq!(detail1.run.origin, TaskRunOrigin::Rerun);
    assert_eq!(detail1.run.rerun_of_task_run_id, Some(src_plain));
    assert_eq!(detail1.run.rerun_root_task_run_id, Some(src_plain));
    assert_eq!(detail1.run.trace_id, Some(caller_trace_id));
    assert!(matches!(detail1.state, TaskRunLifecycleState::Live(_)));

    let TaskReadOutcome::Found(in1) = read_task_run_input(
        &fx.core,
        StatementLog::Off,
        rerun1_id,
        Some(fx.period_14d_class),
        Some(&codec),
        None,
    )
    .await
    .unwrap() else {
        panic!("expected rerun1 input");
    };
    assert_eq!(
        in1.input,
        DecodedValue::Decoded(b"{\"invoice\":42}".to_vec())
    );

    let raw_rerun_input: Vec<u8> = sql::query_scalar(
        "SELECT input FROM perennial.perennial_task_runs WHERE id = $1 AND retention_class_id = $2",
    )
    .bind(rerun1_id)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(raw_rerun_input[0], CODEC_HEADER_CUSTOM);

    let op_kind: i16 = sql::query_scalar(
        "SELECT kind FROM perennial.perennial_operator_commands WHERE command_id = $1",
    )
    .bind(cmd1)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(op_kind, OPERATOR_COMMAND_TASK_RERUN);

    // Repeat with same command_id returns AlreadyApplied without writing another run.
    let repeat1 = rerun_task(
        &fx.core,
        StatementLog::Off,
        None,
        &req1,
        &cfg,
        SendMode::Repeat,
    )
    .await
    .unwrap();
    assert_eq!(
        repeat1,
        TaskRerunAnswer::AlreadyApplied {
            command_id: cmd1,
            new_task_run_id: rerun1_id,
            source_task_run_id: src_plain,
            rerun_root_task_run_id: src_plain,
            replayed: false,
        }
    );

    // Fail rerun1 and rerun it -> rerun2 must point to rerun1 AND preserve root = src_plain.
    let gen1: i64 = sql::query_scalar(
        "UPDATE perennial.perennial_attempt_queue \
         SET state = 3, worker_id = $2, claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
         WHERE task_run_id = $1 RETURNING claim_generation",
    )
    .bind(rerun1_id)
    .bind(fx.ids.worker_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    let _: String = sql::query_scalar(
        "SELECT write_status FROM perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 1::smallint, p_outcome => 2::smallint, \
             p_worker_id => $3, p_claim_generation => $4, p_attempt => 1::smallint, \
             p_ended_how => 19::smallint, p_error_code => 'CUSTOM_FAIL' \
         )",
    )
    .bind(rerun1_id)
    .bind(fx.period_14d_class)
    .bind(fx.ids.worker_id)
    .bind(gen1)
    .fetch_one(&fx.pool)
    .await
    .unwrap();

    let req2 = TaskRerunRequest::new(rerun1_id, fx.period_14d_class, "second retry");
    let answer2 = rerun_task(
        &fx.core,
        StatementLog::Off,
        None,
        &req2,
        &cfg,
        SendMode::Fresh,
    )
    .await
    .unwrap();
    match answer2 {
        TaskRerunAnswer::Enqueued {
            source_task_run_id,
            rerun_root_task_run_id,
            new_task_run_id,
            ..
        } => {
            assert_eq!(source_task_run_id, rerun1_id);
            assert_eq!(rerun_root_task_run_id, src_plain);
            let TaskReadOutcome::Found(detail2) = read_task_run_detail(
                &fx.core,
                StatementLog::Off,
                new_task_run_id,
                Some(fx.period_14d_class),
                Some(&codec),
                None,
            )
            .await
            .unwrap() else {
                panic!("expected detail2");
            };
            // Caller passed no trace -> never copied from rerun1.
            assert_eq!(detail2.run.trace_id, None);
            assert_eq!(detail2.run.trace_carrier, None);
        }
        other => panic!("expected Enqueued for rerun2, got {other:?}"),
    }

    // 2. Erased source input refused when reusing, succeeds when caller supplies input_override.
    codec.erased.store(true, Ordering::SeqCst);
    let erased_req = TaskRerunRequest::new(src_plain, fx.period_14d_class, "reuse erased");
    let erased_ans = rerun_task(
        &fx.core,
        StatementLog::Off,
        None,
        &erased_req,
        &cfg,
        SendMode::Fresh,
    )
    .await
    .unwrap();
    assert!(matches!(
        erased_ans,
        TaskRerunAnswer::Refused(TaskRerunRefusal::SourceInputErased {
            source_task_run_id,
            ..
        }) if source_task_run_id == src_plain
    ));

    let mut override_req = TaskRerunRequest::new(src_plain, fx.period_14d_class, "override erased");
    override_req.input_override = Some(b"{\"invoice\":42,\"fixed\":true}".to_vec());
    let plain_cfg = PrepareSendConfig::default();
    let override_ans = rerun_task(
        &fx.core,
        StatementLog::Off,
        None,
        &override_req,
        &plain_cfg,
        SendMode::Fresh,
    )
    .await
    .unwrap();
    assert!(matches!(override_ans, TaskRerunAnswer::Enqueued { .. }));

    // 3. Seeded workflow step (origin = 4), step hook (origin = 5), and run hook (origin = 6)
    //    live in Family 2 (engine UUIDv8) and produce standalone origin = 3 Family 1 reruns!
    let wf_class_id: i16 = 21;
    for origin in [
        TaskRunOrigin::WorkflowStep,
        TaskRunOrigin::StepHook,
        TaskRunOrigin::RunHook,
    ] {
        let (_wf_id, wf_task_id) = setup_workflow_class_and_seed_origin_task(
            &fx,
            wf_class_id,
            origin,
            b"{\"from_wf\":true}",
        )
        .await;
        let mut wf_req = TaskRerunRequest::new(wf_task_id, fx.period_14d_class, "rerun wf task");
        if matches!(origin, TaskRunOrigin::StepHook | TaskRunOrigin::RunHook) {
            wf_req.input_override = Some(b"{\"hook_override\":1}".to_vec());
        }
        let wf_ans = rerun_task(
            &fx.core,
            StatementLog::Off,
            None,
            &wf_req,
            &plain_cfg,
            SendMode::Fresh,
        )
        .await
        .unwrap();
        let TaskRerunAnswer::Enqueued {
            new_task_run_id,
            source_task_run_id,
            rerun_root_task_run_id,
            ..
        } = wf_ans
        else {
            panic!("expected Enqueued for origin {origin:?}, got {wf_ans:?}");
        };
        assert_eq!(source_task_run_id, wf_task_id);
        assert_eq!(rerun_root_task_run_id, wf_task_id);

        let TaskReadOutcome::Found(d) = read_task_run_detail(
            &fx.core,
            StatementLog::Off,
            new_task_run_id,
            Some(fx.period_14d_class),
            None,
            None,
        )
        .await
        .unwrap() else {
            panic!("expected rerun detail");
        };
        assert_eq!(d.run.origin, TaskRunOrigin::Rerun);
        assert_eq!(d.run.workflow_run_id, None);
        assert_eq!(d.run.step_seq, None);
        assert_eq!(d.run.hook_index, None);
        assert_eq!(d.run.rerun_of_task_run_id, Some(wf_task_id));
    }
}

#[tokio::test]
async fn direct_rerun_refuses_completed_live_dropped_and_purged_sources() {
    let fx = TaskSendFixture::new().await;
    let cfg = PrepareSendConfig::default();

    // Completed source -> SourceCompleted
    let completed_id = send_and_complete_plain_task(&fx, "plain_task").await;
    let ans = rerun_task(
        &fx.core,
        StatementLog::Off,
        None,
        &TaskRerunRequest::new(completed_id, fx.period_14d_class, "nope"),
        &cfg,
        SendMode::Fresh,
    )
    .await
    .unwrap();
    assert_eq!(
        ans,
        TaskRerunAnswer::Refused(TaskRerunRefusal::SourceCompleted {
            source_task_run_id: completed_id,
        })
    );

    // Live source -> SourceNotEnded
    let live_item = TaskSendItem::new("plain_task", fx.period_14d_class, b"{}".to_vec());
    let live_prep = prepare_task_send(&live_item, &cfg).unwrap();
    let live_id = match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &live_prep,
        SendMode::Fresh,
    )
    .await
    .unwrap()
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };
    let live_ans = rerun_task(
        &fx.core,
        StatementLog::Off,
        None,
        &TaskRerunRequest::new(live_id, fx.period_14d_class, "still live"),
        &cfg,
        SendMode::Fresh,
    )
    .await
    .unwrap();
    assert!(matches!(
        live_ans,
        TaskRerunAnswer::Refused(TaskRerunRefusal::SourceNotEnded {
            source_task_run_id,
            ..
        }) if source_task_run_id == live_id
    ));

    // Dropped leaf (42P01 + state = 4) and pinned-leaf purge (`purged_at IS NOT NULL`)
    // -> SourceAbsent { reason: RunDroppedByRetention }.
    let failed_for_drop =
        send_and_fail_plain_task(&fx, "plain_task", b"{\"drop\":1}", None, None, &cfg).await;
    let purged_id = send_and_fail_plain_task_in_class(
        &fx,
        "plain_task",
        fx.period_30d_class,
        b"{\"purge\":1}",
        None,
        None,
        &cfg,
    )
    .await;
    // Also mark live_id ended so the range can close cleanly!
    sql::query(
        "SELECT perennial.perennial_end_task_run( \
             p_task_run_id => $1, p_retention_class_id => $2, \
             p_ended_by => 3::smallint, p_outcome => 3::smallint, \
             p_error_code => 'CUSTOM_FAIL' \
         )",
    )
    .bind(live_id)
    .bind(fx.period_14d_class)
    .execute(&fx.pool)
    .await
    .unwrap();

    // Step 1: advance past 1d/7d range upper bounds and close eligible ranges.
    fx.advance_clock(Duration::from_secs(8 * 86_400)).await;
    let _ = close_eligible_ranges(&fx.core, StatementLog::Off, &CloseOptions::default())
        .await
        .unwrap();
    // Step 2: advance past 14d retention (keeping 30d closed) and drop period_14d leaf.
    fx.advance_clock(Duration::from_secs(15 * 86_400)).await;
    let _ = drop_expired_ranges(&fx.core, StatementLog::Off, &DropOptions::default())
        .await
        .unwrap();

    let dropped_ans = rerun_task(
        &fx.core,
        StatementLog::Off,
        None,
        &TaskRerunRequest::new(failed_for_drop, fx.period_14d_class, "after drop"),
        &cfg,
        SendMode::Fresh,
    )
    .await
    .unwrap();
    assert_eq!(
        dropped_ans,
        TaskRerunAnswer::Refused(TaskRerunRefusal::SourceAbsent {
            source_task_run_id: failed_for_drop,
            reason: TaskAbsenceReason::RunDroppedByRetention,
        })
    );

    // Also verify pinned-leaf purge (`purged_at IS NOT NULL`) on period_30d refuses with RunDroppedByRetention.
    let lower_id: Uuid = sql::query_scalar(
        "SELECT lower_id FROM perennial.perennial_partition_ranges \
         WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
    )
    .bind(fx.period_30d_class)
    .bind(purged_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    let lower_date = perennial_core_store::history::periods::uuid_utc_date(lower_id).unwrap();
    let runs_leaf =
        period_leaf_name("perennial_task_runs", fx.period_30d_class, lower_date).unwrap();
    let ends_leaf =
        period_leaf_name("perennial_task_run_ends", fx.period_30d_class, lower_date).unwrap();

    // Simulate pinned-leaf purge: delete row from leaves and stamp purged_at on closed range.
    sql::query(&format!(
        "DELETE FROM perennial.{} WHERE task_run_id = $1 AND retention_class_id = $2",
        ends_leaf.as_str()
    ))
    .bind(purged_id)
    .bind(fx.period_30d_class)
    .execute(&fx.pool)
    .await
    .unwrap();
    sql::query(&format!(
        "DELETE FROM perennial.{} WHERE id = $1 AND retention_class_id = $2",
        runs_leaf.as_str()
    ))
    .bind(purged_id)
    .bind(fx.period_30d_class)
    .execute(&fx.pool)
    .await
    .unwrap();
    sql::query(
        "UPDATE perennial.perennial_partition_ranges \
         SET purged_at = perennial.perennial_now() \
         WHERE retention_class_id = $1 AND lower_id <= $2 AND upper_id > $2",
    )
    .bind(fx.period_30d_class)
    .bind(purged_id)
    .execute(&fx.pool)
    .await
    .unwrap();

    let purged_ans = rerun_task(
        &fx.core,
        StatementLog::Off,
        None,
        &TaskRerunRequest::new(purged_id, fx.period_30d_class, "after purge"),
        &cfg,
        SendMode::Fresh,
    )
    .await
    .unwrap();
    assert_eq!(
        purged_ans,
        TaskRerunAnswer::Refused(TaskRerunRefusal::SourceAbsent {
            source_task_run_id: purged_id,
            reason: TaskAbsenceReason::RunDroppedByRetention,
        })
    );
}

#[tokio::test]
async fn inline_caller_tx_rerun_rolls_back_and_limited_inline_rerun_takes_no_limit_lock() {
    let fx = TaskSendFixture::new().await;
    let cfg = PrepareSendConfig::default();
    let app_db = AppDatabaseName::parse("main").unwrap();

    // 1. Unkeyed inline rerun rolls back cleanly when caller tx rolls back.
    let src_plain =
        send_and_fail_plain_task(&fx, "plain_task", b"{\"tx\":1}", None, None, &cfg).await;
    let deadline = fx.core.caller_work_deadline();
    let tag = TypedStatement::new("test_rerun_tx", "SELECT 1", &[]);

    let mut conn = checkout_batch(&fx.core, &tag, deadline).await.unwrap();
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .unwrap();
    let req_rb = TaskRerunRequest::new(src_plain, fx.period_14d_class, "will rollback");
    let rb_out = rerun_task_in_caller_tx(
        &fx.core,
        &mut tx,
        StatementLog::Off,
        app_db.clone(),
        &req_rb,
        &cfg,
        SendMode::Fresh,
        deadline,
    )
    .await
    .unwrap();
    let rb_run_id = match rb_out {
        CallerRerunOutcome::Written { call, .. } => {
            assert_eq!(call.storage, DeferredCallStorage::SameDbInline);
            assert_eq!(call.verb.kind(), CallerCommandKind::TaskRerun);
            call.run_entries[0].id()
        }
        other => panic!("expected Written, got {other:?}"),
    };
    roll_back(tx, deadline).await.unwrap();

    let exists_after_rb: bool = sql::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM perennial.perennial_task_runs WHERE id = $1 AND retention_class_id = $2)",
    )
    .bind(rb_run_id)
    .bind(fx.period_14d_class)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert!(
        !exists_after_rb,
        "rolled-back inline rerun must not persist"
    );

    // 2. Unkeyed LIMITED inline rerun inserts state = 7 with NO limit-key lock held!
    let declared_limit = DeclaredRunLimitBinding::whole("wait_whole");
    let src_limited = send_and_fail_plain_task(
        &fx,
        "wait_whole_task",
        b"{\"lim\":1}",
        None,
        Some(declared_limit.clone()),
        &cfg,
    )
    .await;

    // Hold the exclusive limit-key advisory lock on a separate connection so any
    // attempt by the inline caller tx to lock LOCK_NS_LIMIT_KEY would block!
    let mut lock_conn = checkout_batch(&fx.core, &tag, deadline).await.unwrap();
    let mut lock_tx = lock_conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .unwrap();
    let lock_stmt = TypedStatement::new(
        "test_hold_limit_lock",
        "SELECT pg_advisory_xact_lock($1, perennial.perennial_run_limit_lock_key($2, $3))",
        &[
            perennial_core_db::db::ParameterType::Int4,
            perennial_core_db::db::ParameterType::Int4,
            perennial_core_db::db::ParameterType::Uuid,
        ],
    );
    let wait_limit_id = fx.ids.run_limits["wait_whole"];
    let _ = lock_tx
        .query(
            &lock_stmt
                .bind()
                .value(&LOCK_NS_LIMIT_KEY)
                .value(&wait_limit_id)
                .value(&declared_limit.limit_key_digest)
                .finish(),
            deadline,
        )
        .await
        .unwrap();

    let req_lim = TaskRerunRequest::new(src_limited, fx.period_14d_class, "limited inline");

    let mut caller_conn = checkout_batch(&fx.core, &tag, deadline).await.unwrap();
    let mut caller_tx = caller_conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .unwrap();
    let lim_out = tokio::time::timeout(
        Duration::from_secs(3),
        rerun_task_in_caller_tx(
            &fx.core,
            &mut caller_tx,
            StatementLog::Off,
            app_db.clone(),
            &req_lim,
            &cfg,
            SendMode::Fresh,
            deadline,
        ),
    )
    .await
    .expect("inline limited rerun must NOT block on LOCK_NS_LIMIT_KEY")
    .unwrap();

    let (lim_run_id, lim_call) = match lim_out {
        CallerRerunOutcome::Written { outcome, call, .. } => match outcome {
            SendItemOutcome::Sent {
                task_run_id,
                limit: SendLimitDisposition::ArrivesWhenDue { .. },
                ..
            } => (task_run_id, call),
            other => panic!("expected Sent ArrivesWhenDue (state 7), got {other:?}"),
        },
        other => panic!("expected Written, got {other:?}"),
    };
    caller_tx.commit(deadline).await.unwrap();
    roll_back(lock_tx, deadline).await.unwrap();

    let q_state: i16 = sql::query_scalar(
        "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
    )
    .bind(lim_run_id)
    .fetch_one(&fx.pool)
    .await
    .unwrap();
    assert_eq!(q_state, AttemptQueueState::ArrivesWhenDue.to_db_code());

    // Inline call_answer returns TaskRerunApplied with full provenance.
    let ans = call_answer_perennial(&fx.core, StatementLog::Off, &app_db, &lim_call)
        .await
        .unwrap();
    assert_eq!(
        ans,
        CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskRerunApplied {
            new_task_run_id: lim_run_id,
            source_task_run_id: src_limited,
            rerun_root_task_run_id: src_limited,
        })
    );

    // Arrival pass promotes state 7 -> state 1 cleanly.
    let arrived = run_arrival_pass(&fx.core, StatementLog::Off, 64)
        .await
        .unwrap();
    assert!(arrived.admitted_waiting >= 1);
}

#[tokio::test]
async fn held_keyed_rerun_and_separate_app_outbox_rerun_apply_through_relay_and_call_answer() {
    let fx = TaskSendFixture::new().await;
    let cfg = PrepareSendConfig::default();
    let same_db = AppDatabaseName::parse("main").unwrap();
    let app_db = AppDatabaseName::parse("orders").unwrap();

    // Source task sent with Once.forever("src-key") so we can also prove a rerun
    // using the SAME key conflicts rather than replaying the source run!
    let src_id = send_and_fail_plain_task(
        &fx,
        "plain_task",
        b"{\"order\":99}",
        Some(SendOnce::forever("src-key").unwrap()),
        None,
        &cfg,
    )
    .await;

    let deadline = fx.core.caller_work_deadline();
    let tag = TypedStatement::new("test_held_rerun", "SELECT 1", &[]);

    // 1. Same-DB held keyed rerun with Once.forever("rerun-forever-key").
    let mut req_held = TaskRerunRequest::new(src_id, fx.period_14d_class, "held keyed rerun");
    req_held.once = Some(SendOnce::forever("rerun-forever-key").unwrap());

    let mut conn = checkout_batch(&fx.core, &tag, deadline).await.unwrap();
    let mut tx = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .unwrap();
    let held_out = rerun_task_in_caller_tx(
        &fx.core,
        &mut tx,
        StatementLog::Off,
        same_db.clone(),
        &req_held,
        &cfg,
        SendMode::Fresh,
        deadline,
    )
    .await
    .unwrap();
    let held_call = match held_out {
        CallerRerunOutcome::Deferred { call, .. } => {
            assert_eq!(call.storage, DeferredCallStorage::SameDbHeld);
            assert_eq!(call.verb.kind(), CallerCommandKind::TaskRerun);
            call
        }
        other => panic!("expected Deferred, got {other:?}"),
    };
    tx.commit(deadline).await.unwrap();

    // Before relay -> NotYetApplied
    assert_eq!(
        call_answer_perennial(&fx.core, StatementLog::Off, &same_db, &held_call)
            .await
            .unwrap(),
        CallAnswerOutcome::NotYetApplied
    );

    // Relay applies kind = 4 command -> Applied(TaskRerunApplied)
    let pass1 = relay_same_db_commands(&fx.core, StatementLog::Off, None, None, 64)
        .await
        .unwrap();
    assert_eq!(pass1.applied, 1);

    let held_ans = call_answer_perennial(&fx.core, StatementLog::Off, &same_db, &held_call)
        .await
        .unwrap();
    let created_rerun_id = match held_ans {
        CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskRerunApplied {
            new_task_run_id,
            source_task_run_id,
            rerun_root_task_run_id,
        }) => {
            assert_eq!(source_task_run_id, src_id);
            assert_eq!(rerun_root_task_run_id, src_id);
            new_task_run_id
        }
        other => panic!("expected TaskRerunApplied, got {other:?}"),
    };

    // Identical held keyed rerun with same Once.forever("rerun-forever-key") -> TaskKeyReplayed!
    let mut tx2 = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .unwrap();
    let CallerRerunOutcome::Deferred {
        call: replay_call, ..
    } = rerun_task_in_caller_tx(
        &fx.core,
        &mut tx2,
        StatementLog::Off,
        same_db.clone(),
        &req_held,
        &cfg,
        SendMode::Fresh,
        deadline,
    )
    .await
    .unwrap()
    else {
        panic!("expected Deferred");
    };
    tx2.commit(deadline).await.unwrap();
    let pass2 = relay_same_db_commands(&fx.core, StatementLog::Off, None, None, 64)
        .await
        .unwrap();
    assert_eq!(pass2.replayed, 1);
    assert!(matches!(
        call_answer_perennial(&fx.core, StatementLog::Off, &same_db, &replay_call)
            .await
            .unwrap(),
        CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskKeyReplayed {
            task_run_id,
            ..
        }) if task_run_id == created_rerun_id
    ));

    // Keyed rerun reusing the SOURCE run's key ("src-key") -> RefusedAtApply(KeyConflict)!
    let mut req_conflict = TaskRerunRequest::new(src_id, fx.period_14d_class, "reused src key");
    req_conflict.once = Some(SendOnce::forever("src-key").unwrap());
    let mut tx3 = conn
        .begin(IsolationLevel::ReadCommitted, deadline)
        .await
        .unwrap();
    let CallerRerunOutcome::Deferred {
        call: conflict_call,
        ..
    } = rerun_task_in_caller_tx(
        &fx.core,
        &mut tx3,
        StatementLog::Off,
        same_db.clone(),
        &req_conflict,
        &cfg,
        SendMode::Fresh,
        deadline,
    )
    .await
    .unwrap()
    else {
        panic!("expected Deferred");
    };
    tx3.commit(deadline).await.unwrap();
    let pass3 = relay_same_db_commands(&fx.core, StatementLog::Off, None, None, 64)
        .await
        .unwrap();
    assert_eq!(pass3.refused.len(), 1);
    assert!(matches!(
        call_answer_perennial(&fx.core, StatementLog::Off, &same_db, &conflict_call)
            .await
            .unwrap(),
        CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::KeyConflict {
            existing_task_run_id,
            ..
        }) if existing_task_run_id == src_id
    ));

    // 2. Separate app-DB outbox rerun (kind = 4) + call_answer_outbox + relay_app_outbox.
    let separate_db = perennial_core_store::test_support::installed_database().await;
    let app_pool = core_pool_for_test_url(separate_db.url());
    let outbox = AppOutbox::in_public_schema_without_notice(app_db.clone());
    ensure_app_outbox_schema(&app_pool, &outbox, StatementLog::Off)
        .await
        .unwrap();

    let app_deadline = app_pool.caller_work_deadline();
    let mut app_conn = checkout_batch(&app_pool, &tag, app_deadline).await.unwrap();
    let mut app_tx = app_conn
        .begin(IsolationLevel::ReadCommitted, app_deadline)
        .await
        .unwrap();

    let req_outbox = TaskRerunRequest::new(src_id, fx.period_14d_class, "separate db rerun");
    let OutboxRerunOutcome::Queued {
        call: outbox_call, ..
    } = outbox_rerun_task_in_tx(
        &fx.core,
        &mut app_tx,
        StatementLog::Off,
        &outbox,
        &req_outbox,
        &cfg,
        app_deadline,
    )
    .await
    .unwrap()
    else {
        panic!("expected Queued");
    };

    // While app_tx is still open -> NotCommittedYet (exclusive try-lock sees shared lock).
    assert_eq!(
        call_answer_outbox(
            &fx.core,
            &app_pool,
            StatementLog::Off,
            &outbox,
            &outbox_call
        )
        .await
        .unwrap(),
        CallAnswerOutcome::NotCommittedYet
    );
    app_tx.commit(app_deadline).await.unwrap();

    // After commit, before relay -> NotYetApplied
    assert_eq!(
        call_answer_outbox(
            &fx.core,
            &app_pool,
            StatementLog::Off,
            &outbox,
            &outbox_call
        )
        .await
        .unwrap(),
        CallAnswerOutcome::NotYetApplied
    );

    // Relay drains app outbox -> Applied(TaskRerunApplied)
    let outbox_report = relay_app_outbox(
        &fx.core,
        &app_pool,
        &outbox,
        StatementLog::Off,
        None,
        None,
        64,
    )
    .await
    .unwrap();
    assert_eq!(outbox_report.applied, 1);
    assert!(matches!(
        call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &outbox, &outbox_call)
            .await
            .unwrap(),
        CallAnswerOutcome::Applied(AppliedCommandOutcome::TaskRerunApplied {
            source_task_run_id,
            rerun_root_task_run_id,
            ..
        }) if source_task_run_id == src_id && rerun_root_task_run_id == src_id
    ));

    // 3. Apply-time refusal when outbox carries a rerun targeting a COMPLETED source.
    let completed_id = send_and_complete_plain_task(&fx, "plain_task").await;
    // Prepare a valid rerun payload off src_id, then retarget source_task_run_id to completed_id
    // to exercise the relay's apply-time source verification guard.
    let PrepareTaskRerunOutcome::Ready(prepared_base) = prepare_task_rerun_on_pool(
        &fx.core,
        StatementLog::Off,
        &TaskRerunRequest::new(src_id, fx.period_14d_class, "retargeted"),
        &cfg,
        false,
    )
    .await
    .unwrap() else {
        panic!("expected Ready");
    };
    let mut bad_payload: TaskRerunCommandPayload = to_rerun_command_payload(&prepared_base);
    bad_payload.source_task_run_id = completed_id;
    bad_payload.rerun_root_task_run_id = completed_id;

    let mut app_tx2 = app_conn
        .begin(IsolationLevel::ReadCommitted, app_deadline)
        .await
        .unwrap();
    let bad_call = outbox_rerun_prepared_in_tx(
        &mut app_tx2,
        StatementLog::Off,
        &outbox,
        prepared_base.command_id,
        &bad_payload,
        app_deadline,
    )
    .await
    .unwrap();
    app_tx2.commit(app_deadline).await.unwrap();

    let bad_report = relay_app_outbox(
        &fx.core,
        &app_pool,
        &outbox,
        StatementLog::Off,
        None,
        None,
        64,
    )
    .await
    .unwrap();
    assert_eq!(bad_report.refused.len(), 1);
    assert_eq!(
        call_answer_outbox(&fx.core, &app_pool, StatementLog::Off, &outbox, &bad_call)
            .await
            .unwrap(),
        CallAnswerOutcome::RefusedAtApply(CallRefusedAtApply::RerunSourceCompleted {
            source_task_run_id: completed_id,
        })
    );
}

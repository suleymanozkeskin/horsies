use chrono::Utc;
use uuid::Uuid;

use super::definition::RerunDefinition;
use super::provenance::{disposition_of, RerunFieldDisposition};
use super::steps::{
    prepare_task_rerun_from_source, rerun_retention, PrepareTaskRerunOutcome, RerunRetention,
    RerunSourceSnapshot, TaskRerunError, TaskRerunRefusal, TaskRerunRequest,
};
use crate::broker::schedules::ScheduleFiredBy;
use crate::feed::event::TaskRunEndCause;
use crate::history::enqueue::{PrepareSendConfig, TaskSendTrace};
use crate::history::identity::uuid7::{mint_engine_v8_id, mint_task_id};
use crate::history::reads::{
    DecodedValue, RunQueue, TaskAbsenceReason, TaskRunEndRecord, TaskRunRecord,
};
use crate::workflow_engine::limit_keying::RegisteredRunLimit;
use perennial_core_model::catalog::{AttemptEndedBy, RunEndKind, SeatEndCode, TaskRunStateCode};
use perennial_core_model::core::defaults::OPERATOR_REASON_MAXIMUM;
use perennial_core_model::core::task::{InvocationKind, SendOnce, TaskRunOrigin};
use perennial_core_model::core::value_codec::{
    decode_stored_bytes, CodecContext, CodecRole, CodecRoot, ValueCodec, ValueCodecError,
    ValueErased, CODEC_HEADER_CUSTOM,
};

struct TagXorCodec(u8);

impl ValueCodec for TagXorCodec {
    fn encode(&self, plain: &[u8], ctx: &CodecContext) -> Vec<u8> {
        let root_byte = ctx.root.uuid().as_bytes()[15];
        plain.iter().map(|b| b ^ self.0 ^ root_byte).collect()
    }

    fn decode(&self, encoded: &[u8], ctx: &CodecContext) -> Option<Vec<u8>> {
        let root_byte = ctx.root.uuid().as_bytes()[15];
        Some(encoded.iter().map(|b| b ^ self.0 ^ root_byte).collect())
    }
}

pub(super) fn sample_run(origin: TaskRunOrigin, root_override: Option<Uuid>) -> TaskRunRecord {
    let now = Utc::now();
    let is_wf = origin.has_workflow_owner();
    let id = if is_wf {
        mint_engine_v8_id(now.timestamp_millis(), b"perennial:test_step", &[b"1"])
    } else {
        mint_task_id().unwrap()
    };
    let wf_id = if is_wf {
        Some(mint_task_id().unwrap())
    } else {
        None
    };
    TaskRunRecord {
        task_run_id: id,
        retention_class_id: if is_wf { 2 } else { 1 },
        task_name_id: 10,
        task_name: "plain_task".to_owned(),
        route_id: Some(1),
        queue_id: Some(1),
        queue: RunQueue::Named("default".to_owned()),
        options_id: 1,
        run_limit_id: None,
        limit_key_digest: None,
        priority: 42,
        max_attempts: 3,
        origin,
        invocation: InvocationKind::Queued,
        workflow_run_id: wf_id,
        step_seq: matches!(
            origin,
            TaskRunOrigin::WorkflowStep | TaskRunOrigin::StepHook
        )
        .then_some(1),
        hook_index: matches!(origin, TaskRunOrigin::StepHook | TaskRunOrigin::RunHook).then_some(1),
        sent_by_workflow_run_id: (origin == TaskRunOrigin::SentByDurableFunction)
            .then(|| mint_task_id().unwrap()),
        sent_by_step_seq: (origin == TaskRunOrigin::SentByDurableFunction).then_some(2),
        schedule_name_id: (origin == TaskRunOrigin::ScheduleFire).then_some(5),
        schedule_name: (origin == TaskRunOrigin::ScheduleFire).then(|| "nightly".to_owned()),
        fire_time: (origin == TaskRunOrigin::ScheduleFire).then_some(now),
        fired_by: (origin == TaskRunOrigin::ScheduleFire).then_some(ScheduleFiredBy::Scheduler),
        fire_command_id: None,
        skipped_before: (origin == TaskRunOrigin::ScheduleFire).then_some(0),
        rerun_of_task_run_id: (origin == TaskRunOrigin::Rerun).then(|| mint_task_id().unwrap()),
        rerun_root_task_run_id: root_override,
        request_digest: Some(Uuid::new_v4()),
        key_digest: None,
        idempotency_key: None,
        trace_id: Some(Uuid::new_v4()),
        trace_carrier: Some("{\"traceparent\":\"00-source-trace\"}".to_owned()),
        sent_at: now,
        due_at: now,
        deadline: None,
        deadline_scope: None,
    }
}

pub(super) fn sample_end(run: &TaskRunRecord, outcome: RunEndKind) -> TaskRunEndRecord {
    let now = Utc::now();
    TaskRunEndRecord {
        task_run_id: run.task_run_id,
        retention_class_id: run.retention_class_id,
        xact_id: 100,
        origin: run.origin,
        outcome,
        ended_by: AttemptEndedBy::Worker,
        ended_at: now,
        final_attempt: Some(1),
        claims: Some(1),
        worker_id: Some(1),
        claim_generation: Some(1),
        claimed_at: Some(now),
        began_at: Some(now),
        ended_how: Some(SeatEndCode::BodyEnded),
        exit_kind: None,
        exit_value: None,
        error_code_id: (outcome != RunEndKind::Completed).then_some(1),
        error_code: (outcome != RunEndKind::Completed).then(|| "BOOM".to_owned()),
        error_message: (outcome != RunEndKind::Completed).then(|| "failed".to_owned()),
        cause: TaskRunEndCause::NoCause,
        result: None,
        error_data: None,
    }
}

/// The registration of the task of a test source, with the run limit
/// `run_limit`.
pub(super) fn sample_definition(run_limit: Option<RegisteredRunLimit>) -> Box<RerunDefinition> {
    Box::new(RerunDefinition {
        queue_priority: 60,
        max_attempts: 5,
        run_limit,
    })
}

/// The provenance table classifies every column of `perennial_task_runs`, and
/// each of its fields is a column of `perennial_task_runs` or of
/// `perennial_attempt_queue`: a column that a migration adds or removes shows
/// here before a rerun copies or drops it unclassified.
#[tokio::test]
async fn the_provenance_table_matches_the_columns_of_the_schema() {
    use crate::test_support::sql;
    use std::collections::BTreeSet;

    let pool = crate::test_support::migrated_pool().await;
    let columns_of = |table: &'static str| {
        let pool = &pool;
        async move {
            sql::query_scalar::<String>(
                "SELECT column_name::text FROM information_schema.columns \
                 WHERE table_schema = 'perennial' AND table_name = $1",
            )
            .bind(table)
            .fetch_all(pool)
            .await
            .expect("read the columns")
            .into_iter()
            .collect::<BTreeSet<String>>()
        }
    };
    let task_runs = columns_of("perennial_task_runs").await;
    let attempt_queue = columns_of("perennial_attempt_queue").await;
    let classified: BTreeSet<String> = super::provenance::RERUN_FIELD_PROVENANCE
        .iter()
        .map(|entry| entry.field.to_owned())
        .collect();

    assert!(!task_runs.is_empty());
    let unclassified: Vec<&String> = task_runs.difference(&classified).collect();
    assert!(
        unclassified.is_empty(),
        "columns with no provenance: {unclassified:?}"
    );
    let unknown: Vec<&String> = classified
        .iter()
        .filter(|field| !task_runs.contains(*field) && !attempt_queue.contains(*field))
        .collect();
    assert!(unknown.is_empty(), "fields that are no column: {unknown:?}");
}

/// The new run of a rerun has no workflow run, so the class of a workflow run
/// cannot hold it.
#[test]
fn a_rerun_of_a_failed_step_run_or_hook_run_takes_the_class_of_its_task_and_any_other_its_source() {
    for origin in TaskRunOrigin::ALL {
        let source = sample_run(origin, None);
        let of_source = RerunRetention::OfSource(source.retention_class_id);
        let expected = match origin {
            TaskRunOrigin::WorkflowStep | TaskRunOrigin::StepHook | TaskRunOrigin::RunHook => {
                RerunRetention::OfTask
            }
            TaskRunOrigin::Send
            | TaskRunOrigin::ScheduleFire
            | TaskRunOrigin::Rerun
            | TaskRunOrigin::SentByDurableFunction
            | TaskRunOrigin::SentByTaskRun => of_source,
        };
        for outcome in [
            RunEndKind::Failed,
            RunEndKind::Cancelled,
            RunEndKind::DeadlinePassed,
        ] {
            assert_eq!(
                rerun_retention(&source, Some(outcome)),
                expected,
                "the rerun of a run of {origin:?} that ended as {outcome:?}"
            );
        }
        for refused in [Some(RunEndKind::Completed), None] {
            assert_eq!(
                rerun_retention(&source, refused),
                of_source,
                "the state of the source refuses the rerun of a run of {origin:?}"
            );
        }
    }
}

#[test]
fn provenance_map_marks_trace_as_caller_explicit_and_workflow_fields_null() {
    assert_eq!(
        disposition_of("trace_id"),
        Some(RerunFieldDisposition::CallerExplicit)
    );
    assert_eq!(
        disposition_of("trace_carrier"),
        Some(RerunFieldDisposition::CallerExplicit)
    );
    assert_eq!(
        disposition_of("workflow_run_id"),
        Some(RerunFieldDisposition::AlwaysNullForRerun)
    );
    assert_eq!(
        disposition_of("hook_index"),
        Some(RerunFieldDisposition::AlwaysNullForRerun)
    );
    assert_eq!(
        disposition_of("rerun_root_task_run_id"),
        Some(RerunFieldDisposition::DerivedLineage)
    );
}

#[test]
fn prepare_refuses_live_completed_absent_and_erased_source() {
    let cfg = PrepareSendConfig::default();
    let src_id = mint_task_id().unwrap();
    let req = TaskRerunRequest::new(src_id, 1, "operator retry");

    let live = prepare_task_rerun_from_source(
        &req,
        RerunSourceSnapshot::Live {
            source_task_run_id: src_id,
            state_code: TaskRunStateCode::Running,
        },
        &cfg,
    )
    .unwrap();
    assert_eq!(
        live,
        PrepareTaskRerunOutcome::Refused(TaskRerunRefusal::SourceNotEnded {
            source_task_run_id: src_id,
            state_code: TaskRunStateCode::Running,
        })
    );

    let dropped = prepare_task_rerun_from_source(
        &req,
        RerunSourceSnapshot::Absent {
            source_task_run_id: src_id,
            reason: TaskAbsenceReason::RunDroppedByRetention,
        },
        &cfg,
    )
    .unwrap();
    assert_eq!(
        dropped,
        PrepareTaskRerunOutcome::Refused(TaskRerunRefusal::SourceAbsent {
            source_task_run_id: src_id,
            reason: TaskAbsenceReason::RunDroppedByRetention,
        })
    );

    let run = sample_run(TaskRunOrigin::Send, None);
    let completed = prepare_task_rerun_from_source(
        &req,
        RerunSourceSnapshot::Completed {
            source_task_run_id: run.task_run_id,
        },
        &cfg,
    )
    .unwrap();
    assert_eq!(
        completed,
        PrepareTaskRerunOutcome::Refused(TaskRerunRefusal::SourceCompleted {
            source_task_run_id: run.task_run_id,
        })
    );

    let end_fail = sample_end(&run, RunEndKind::Failed);
    let erased = ValueErased {
        role: CodecRole::Input,
        root: CodecRoot::task_run(run.task_run_id),
    };
    let refused_erased = prepare_task_rerun_from_source(
        &req,
        RerunSourceSnapshot::Ended {
            run: Box::new(run.clone()),
            end: Box::new(end_fail),
            decoded_input: Some(DecodedValue::Erased(erased)),
            definition: sample_definition(None),
        },
        &cfg,
    )
    .unwrap();
    assert_eq!(
        refused_erased,
        PrepareTaskRerunOutcome::Refused(TaskRerunRefusal::SourceInputErased {
            source_task_run_id: run.task_run_id,
            erased,
        })
    );
}

#[test]
fn prepare_preserves_chain_root_reframes_codec_and_never_copies_source_trace() {
    let codec = TagXorCodec(0x5A);
    let cfg = PrepareSendConfig::default().with_codec(&codec);
    let original_root = mint_task_id().unwrap();
    let run = sample_run(TaskRunOrigin::Rerun, Some(original_root));
    let end = sample_end(&run, RunEndKind::Failed);

    let mut req = TaskRerunRequest::new(run.task_run_id, 1, "rerun with fresh span");
    req.once = Some(SendOnce::forever("rerun-key-1").unwrap());
    let caller_trace_id = Uuid::new_v4();
    req.trace = Some(TaskSendTrace {
        trace_id: caller_trace_id,
        trace_carrier: "{\"traceparent\":\"00-caller-span\"}".to_owned(),
    });

    let outcome = prepare_task_rerun_from_source(
        &req,
        RerunSourceSnapshot::Ended {
            run: Box::new(run.clone()),
            end: Box::new(end),
            decoded_input: Some(DecodedValue::Decoded(b"{\"order\":7}".to_vec())),
            definition: sample_definition(None),
        },
        &cfg,
    )
    .unwrap();

    let PrepareTaskRerunOutcome::Ready(prepared) = outcome else {
        panic!("expected Ready, got {outcome:?}");
    };
    assert_eq!(prepared.lineage.rerun_of_task_run_id, run.task_run_id);
    assert_eq!(prepared.lineage.rerun_root_task_run_id, original_root);
    // The source has the priority 42 and 3 attempts: the task registers others now.
    assert_eq!(prepared.send.priority, 60);
    assert_eq!(prepared.send.max_attempts, 5);
    assert_eq!(prepared.send.queue_override, None);
    assert_eq!(
        prepared.send.trace.as_ref().map(|t| t.trace_id),
        Some(caller_trace_id)
    );
    assert_ne!(
        prepared.send.trace.as_ref().map(|t| t.trace_id),
        run.trace_id
    );
    assert_eq!(prepared.send.once.as_ref().unwrap().keep_micros, None);
    assert_eq!(prepared.send.encoded_input[0], CODEC_HEADER_CUSTOM);

    let decoded = decode_stored_bytes(
        Some(&codec),
        &prepared.send.encoded_input,
        &CodecContext::new(
            CodecRole::Input,
            CodecRoot::task_run(prepared.lineage.rerun_root_task_run_id),
        ),
    )
    .unwrap();
    assert_eq!(decoded, b"{\"order\":7}");

    // Without caller trace, trace is None (never copied from source).
    let no_trace_req = TaskRerunRequest::new(run.task_run_id, 1, "no trace");
    let PrepareTaskRerunOutcome::Ready(no_trace_prepared) = prepare_task_rerun_from_source(
        &no_trace_req,
        RerunSourceSnapshot::Ended {
            run: Box::new(run.clone()),
            end: Box::new(sample_end(&run, RunEndKind::Cancelled)),
            decoded_input: Some(DecodedValue::Decoded(b"{}".to_vec())),
            definition: sample_definition(None),
        },
        &cfg,
    )
    .unwrap() else {
        panic!("expected Ready");
    };
    assert_eq!(no_trace_prepared.send.trace, None);
}

#[test]
fn prepare_supports_workflow_step_and_hook_origins_and_validates_reason_bounds() {
    let cfg = PrepareSendConfig::default();
    for origin in [
        TaskRunOrigin::WorkflowStep,
        TaskRunOrigin::StepHook,
        TaskRunOrigin::RunHook,
        TaskRunOrigin::ScheduleFire,
        TaskRunOrigin::SentByDurableFunction,
    ] {
        let run = sample_run(origin, None);
        let end = sample_end(&run, RunEndKind::DeadlinePassed);
        let mut req = TaskRerunRequest::new(run.task_run_id, 1, "rerun non-plain origin");
        req.input_override = Some(b"{\"override\":true}".to_vec());
        let PrepareTaskRerunOutcome::Ready(prepared) = prepare_task_rerun_from_source(
            &req,
            RerunSourceSnapshot::Ended {
                run: Box::new(run.clone()),
                end: Box::new(end),
                decoded_input: None,
                definition: sample_definition(None),
            },
            &cfg,
        )
        .unwrap() else {
            panic!("expected Ready for origin {origin:?}");
        };
        assert_eq!(prepared.lineage.rerun_of_task_run_id, run.task_run_id);
        assert_eq!(prepared.lineage.rerun_root_task_run_id, run.task_run_id);
    }

    let empty_req = TaskRerunRequest::new(mint_task_id().unwrap(), 1, "");
    assert!(matches!(
        prepare_task_rerun_from_source(
            &empty_req,
            RerunSourceSnapshot::Absent {
                source_task_run_id: empty_req.source_task_run_id,
                reason: TaskAbsenceReason::RunNotFound,
            },
            &cfg,
        ),
        Err(TaskRerunError::InvalidOperatorReason { actual_bytes: 0 })
    ));

    let long_req = TaskRerunRequest::new(
        mint_task_id().unwrap(),
        1,
        "x".repeat(OPERATOR_REASON_MAXIMUM + 1),
    );
    assert!(matches!(
        prepare_task_rerun_from_source(
            &long_req,
            RerunSourceSnapshot::Absent {
                source_task_run_id: long_req.source_task_run_id,
                reason: TaskAbsenceReason::RunNotFound,
            },
            &cfg,
        ),
        Err(TaskRerunError::InvalidOperatorReason { .. })
    ));
}

/// The rerun of `run` as the rerun prepare makes it, with a key when `key` is
/// some: the new task run id.
fn rerun_id_of(run: &TaskRunRecord, key: Option<&str>) -> Uuid {
    let mut request = TaskRerunRequest::new(run.task_run_id, 1, "rerun in its group");
    request.once = key.map(|key| SendOnce::forever(key).unwrap());
    let outcome = prepare_task_rerun_from_source(
        &request,
        RerunSourceSnapshot::Ended {
            run: Box::new(run.clone()),
            end: Box::new(sample_end(run, RunEndKind::Failed)),
            decoded_input: Some(DecodedValue::Decoded(b"{}".to_vec())),
            definition: sample_definition(None),
        },
        &PrepareSendConfig::default(),
    )
    .unwrap();
    let PrepareTaskRerunOutcome::Ready(prepared) = outcome else {
        panic!("expected Ready, got {outcome:?}");
    };
    prepared.send.task_run_id
}

#[test]
fn a_rerun_takes_the_group_of_its_source_and_a_chain_keeps_one_group() {
    use crate::history::identity::placement_group::PlacementGroup;
    let first = sample_run(TaskRunOrigin::Send, None);
    let group = PlacementGroup::of_id(first.task_run_id);

    let second_id = rerun_id_of(&first, None);
    let mut second = sample_run(TaskRunOrigin::Rerun, Some(first.task_run_id));
    second.task_run_id = second_id;
    second.rerun_of_task_run_id = Some(first.task_run_id);
    let third_id = rerun_id_of(&second, None);

    for id in [second_id, third_id] {
        assert_ne!(id, first.task_run_id);
        assert_eq!(
            PlacementGroup::of_id(id),
            group,
            "a rerun stays in the group of its chain"
        );
    }
    // A key of the rerun does not move it: the key of a rerun is scoped by the
    // chain, and the order of the fencing token depends on the group of the chain.
    assert_eq!(
        PlacementGroup::of_id(rerun_id_of(&first, Some("rerun-key-1"))),
        group
    );
}

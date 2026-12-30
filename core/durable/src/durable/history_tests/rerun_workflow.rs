//! Live PostgreSQL tests of the workflow run rerun: the new root run of the source's version with its input and its lineage, the refusals that write nothing, the keyed rerun and the repeat of a command.

use crate::durable::frontier::{DurableChildRequest, DurableContext};
use crate::durable::{DurableBodyResult, DurableTurnOutcome};
use crate::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::task::send_types::SendOnce;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::ReplayedRunEnd;
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::enqueue::RunLimitKeying;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::history::rerun::operations::encode_rerun_operator_detail;
use perennial_core_store::history::rerun::workflow::{
    rerun_answer, rerun_detail_of, rerun_limit_key, rerun_workflow_run, source_keying, RerunKey,
    WorkflowRerunAnswer, WorkflowRerunError, WorkflowRerunRefusal, WorkflowRerunRequest,
    RERUN_DETAIL_BYTES,
};
use perennial_core_store::test_support::broken_rows::{breach_text, change_one_row, lift_checks};
use perennial_core_store::workflow_engine::start::WorkflowStartTrace;
use perennial_core_store::workflow_engine::start_statement::{
    StartLineage, StartMode, StartWorkflowItemOutcome,
};
use uuid::Uuid;

fn durable(name: &str) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(name)
    }
}

async fn fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(durable("dur.rr"))
        .with_workflow(durable("dur.kid"));
    GraphTestHarness::new(cfg).await
}

fn fails(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        Ok(DurableBodyResult::Failed {
            error_code: "USER_ERR".to_owned(),
            error_message: None,
            error_data: None,
        })
    })
}

fn completes(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move { Ok(DurableBodyResult::Completed(b"null".to_vec())) })
}

fn at(h: &GraphTestHarness, run: Uuid) -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
    }
}

fn request(h: &GraphTestHarness, source: Uuid, key: RerunKey) -> WorkflowRerunRequest {
    WorkflowRerunRequest {
        command_id: mint_workflow_id().expect("command id"),
        source: at(h, source),
        operator_reason: "rerun after the fix".to_owned(),
        key,
        trace: None,
    }
}

async fn rerun(
    h: &GraphTestHarness,
    request: &WorkflowRerunRequest,
    mode: StartMode,
) -> Result<WorkflowRerunAnswer, WorkflowRerunError> {
    rerun_workflow_run(&h.pool, StatementLog::Off, None, None, request, mode).await
}

/// Starts a run of `dur.rr` with `input` and ends it failed.
async fn failed_run(h: &GraphTestHarness, input: &[u8]) -> Uuid {
    let run = h.start_graph("dur.rr", 1, input).await;
    let report = h.durable_turn_of("dur.rr", fails).await;
    assert!(matches!(report.outcome, DurableTurnOutcome::Failed { .. }));
    run
}

fn started_run(answer: &WorkflowRerunAnswer) -> Uuid {
    match answer {
        WorkflowRerunAnswer::Started {
            workflow_run_id, ..
        } => *workflow_run_id,
        other @ (WorkflowRerunAnswer::KeyReplayed { .. }
        | WorkflowRerunAnswer::AlreadyApplied { .. }) => {
            panic!("expected a started rerun, got {other:?}")
        }
    }
}

/// The rerun columns of a run: origin, source, chain root, version id.
async fn lineage_of(h: &GraphTestHarness, run: Uuid) -> (i16, Option<Uuid>, Option<Uuid>, i32) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT origin, rerun_of_workflow_run_id, rerun_root_workflow_run_id, \
                    workflow_version_id FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("lineage");
    (row.get(0), row.get(1), row.get(2), row.get(3))
}

#[tokio::test]
async fn a_rerun_of_a_failed_root_starts_a_root_run_of_its_version_and_input_on_the_chain_root() {
    let h = fixture().await;
    let source = failed_run(&h, b"{\"n\":7}").await;
    let first = rerun(
        &h,
        &request(&h, source, RerunKey::Unkeyed),
        StartMode::Fresh,
    )
    .await
    .expect("rerun");
    let first_run = started_run(&first);
    let version = h.ids.workflow_versions[&("dur.rr".to_owned(), 1)];
    assert_eq!(
        lineage_of(&h, first_run).await,
        (4, Some(source), Some(source), version)
    );
    assert_eq!(
        h.read_run(first_run, None).await.run.state,
        WorkflowRunState::Active
    );
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT kind, answer, subject_id FROM perennial.perennial_operator_commands WHERE command_id = $1",
            &[&first_run],
        )
        .await
        .expect("command row");
    assert_eq!(
        (
            row.get::<_, i16>(0),
            row.get::<_, i16>(1),
            row.get::<_, Uuid>(2)
        ),
        (12, 3, source)
    );
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let kept = std::sync::Arc::clone(&seen);
    let _rerun_turn = h
        .durable_turn_of("dur.rr", move |ctx| {
            kept.lock().expect("seen").push(ctx.input().to_vec());
            fails(ctx)
        })
        .await;
    assert_eq!(
        seen.lock().expect("seen").clone(),
        vec![b"{\"n\":7}".to_vec()]
    );
    let second = rerun(
        &h,
        &request(&h, first_run, RerunKey::Unkeyed),
        StartMode::Fresh,
    )
    .await
    .expect("rerun of the rerun");
    assert_eq!(
        lineage_of(&h, started_run(&second)).await,
        (4, Some(first_run), Some(source), version),
        "the chain root stays the first run"
    );
    h.teardown().await;
}

/// The trace id and the carrier that a run stores.
async fn trace_of(h: &GraphTestHarness, run: Uuid) -> (Option<Uuid>, Option<String>) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT trace_id, trace_carrier FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("trace");
    (row.get(0), row.get(1))
}

/// The run span facts of a run: its own trace id and span id.
async fn run_span_of(h: &GraphTestHarness, run: Uuid) -> (Uuid, i64) {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT run_trace_id, run_span_id FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("run span");
    (row.get(0), row.get(1))
}

#[tokio::test]
async fn a_rerun_takes_the_span_of_its_caller_and_never_the_trace_of_its_source() {
    let h = fixture().await;
    let source = failed_run(&h, b"{}").await;
    let source_trace = Uuid::new_v4();
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let marked = client
        .execute(
            "UPDATE perennial.perennial_workflow_runs \
             SET trace_id = $2, trace_carrier = '{\"traceparent\":\"source-span\"}', \
                 run_trace_id = $2, run_span_id = 424242 WHERE id = $1",
            &[&source, &source_trace],
        )
        .await
        .expect("mark the source run with a trace");
    assert_eq!(marked, 1);

    let caller_trace = Uuid::new_v4();
    let mut with_caller = request(&h, source, RerunKey::Unkeyed);
    with_caller.trace = Some(WorkflowStartTrace {
        trace_id: caller_trace,
        trace_carrier: "{\"traceparent\":\"caller-span\"}".to_owned(),
    });
    let answer = rerun(&h, &with_caller, StartMode::Fresh)
        .await
        .expect("rerun with the span of the caller");
    let with_caller_run = started_run(&answer);
    assert_eq!(
        trace_of(&h, with_caller_run).await,
        (
            Some(caller_trace),
            Some("{\"traceparent\":\"caller-span\"}".to_owned())
        ),
        "the new run starts under the span of the caller"
    );
    let (caller_run_trace, caller_run_span) = run_span_of(&h, with_caller_run).await;
    assert_eq!(caller_run_trace, caller_trace);
    assert_ne!(caller_run_span, 0);
    assert_ne!(
        caller_run_span, 424242,
        "the source run span id is never copied"
    );

    let without_caller = request(&h, source, RerunKey::Unkeyed);
    let answer = rerun(&h, &without_caller, StartMode::Fresh)
        .await
        .expect("rerun with no caller span");
    let without_caller_run = started_run(&answer);
    assert_eq!(
        trace_of(&h, without_caller_run).await,
        (None, None),
        "the trace of the source is not copied"
    );
    let (minted_run_trace, minted_run_span) = run_span_of(&h, without_caller_run).await;
    assert_ne!(
        minted_run_trace, source_trace,
        "the run trace of the source is not copied"
    );
    assert_ne!(minted_run_trace, Uuid::nil());
    assert_ne!(minted_run_span, 0);
    assert_ne!(
        minted_run_span, 424242,
        "the run span id of the source is not copied"
    );
    h.teardown().await;
}

fn starts_a_child(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _child = ctx
            .start_child(DurableChildRequest::new("dur.kid", b"{}".to_vec()))
            .await?;
        Ok(DurableBodyResult::Yield)
    })
}

async fn child_of(h: &GraphTestHarness, parent: Uuid) -> Uuid {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    client
        .query_one(
            "SELECT id FROM perennial.perennial_workflow_runs WHERE parent_workflow_run_id = $1",
            &[&parent],
        )
        .await
        .expect("child")
        .get(0)
}

fn refusal(answer: Result<WorkflowRerunAnswer, WorkflowRerunError>) -> WorkflowRerunRefusal {
    match answer {
        Err(WorkflowRerunError::Refused(refusal)) => refusal,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[tokio::test]
async fn a_rerun_refuses_a_completed_an_open_a_child_and_an_absent_source_and_writes_nothing() {
    let h = fixture().await;
    let parent = h.start_graph("dur.rr", 1, b"{}").await;
    let _parent_turn = h.durable_turn_of("dur.rr", starts_a_child).await;
    let child = child_of(&h, parent).await;
    let fresh = |source| request(&h, source, RerunKey::Unkeyed);
    assert_eq!(
        refusal(rerun(&h, &fresh(parent), StartMode::Fresh).await),
        WorkflowRerunRefusal::SourceNotEnded {
            state: WorkflowRunState::Active
        }
    );
    assert_eq!(
        refusal(rerun(&h, &fresh(child), StartMode::Fresh).await),
        WorkflowRerunRefusal::SourceIsChild {
            root_workflow_run_id: parent
        }
    );
    let done = h.start_graph("dur.kid", 1, b"{}").await;
    let _done_turn = h.durable_turn_of("dur.kid", completes).await;
    let _child_turn = h.durable_turn_of("dur.kid", completes).await;
    assert_eq!(
        refusal(rerun(&h, &fresh(done), StartMode::Fresh).await),
        WorkflowRerunRefusal::SourceCompleted
    );
    let absent = mint_workflow_id().expect("absent id");
    assert!(matches!(
        refusal(rerun(&h, &fresh(absent), StartMode::Fresh).await),
        WorkflowRerunRefusal::SourceAbsent(_)
    ));
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let reruns: i64 = client
        .query_one(
            "SELECT count(*) FROM perennial.perennial_workflow_runs WHERE origin = 4",
            &[],
        )
        .await
        .expect("reruns")
        .get(0);
    assert_eq!(reruns, 0);
    h.teardown().await;
}

#[tokio::test]
async fn a_keyed_rerun_answers_its_first_run_and_a_copy_of_a_command_answers_already_applied() {
    let h = fixture().await;
    let source = failed_run(&h, b"{}").await;
    let key = || {
        RerunKey::Keyed(SendOnce {
            key: "rerun-once".to_owned(),
            keep_micros: Some(3_600_000_000),
        })
    };
    let first_request = request(&h, source, key());
    let first = started_run(
        &rerun(&h, &first_request, StartMode::Fresh)
            .await
            .expect("first"),
    );
    let second_request = request(&h, source, key());
    let second = rerun(&h, &second_request, StartMode::Fresh)
        .await
        .expect("second");
    assert!(matches!(
        second,
        WorkflowRerunAnswer::KeyReplayed { workflow_run_id, .. } if workflow_run_id == first
    ));
    // The copy of the command that found the run of its key says so.
    assert_eq!(
        rerun(&h, &second_request, StartMode::Repeat)
            .await
            .expect("copy of the replaying command"),
        WorkflowRerunAnswer::AlreadyApplied {
            workflow_run_id: first,
            replayed: true,
        }
    );
    for mode in [StartMode::Repeat, StartMode::Fresh] {
        assert_eq!(
            rerun(&h, &first_request, mode).await.expect("copy"),
            WorkflowRerunAnswer::AlreadyApplied {
                workflow_run_id: first,
                replayed: false,
            }
        );
    }
    h.teardown().await;
}

/// A stored fact of the source, or of its version, is broken. The rerun is refused
/// with an error that names the source.
#[tokio::test]
async fn a_source_whose_stored_facts_are_broken_refuses_its_rerun_with_the_run() {
    let h = fixture().await;
    let source = failed_run(&h, b"{}").await;
    let version = h.ids.workflow_versions[&("dur.rr".to_owned(), 1)];
    let client = h.db.client();
    let of_a_run = [
        "perennial_workflow_runs_origin_shape",
        "perennial_workflow_runs_state_known",
        "perennial_workflow_runs_end_time_by_state",
        "perennial_workflow_runs_outcome_by_state",
    ];
    lift_checks(client, "perennial_workflow_runs", &of_a_run).await;
    let of_a_version = ["perennial_workflow_versions_run_limit_shape"];
    lift_checks(client, "perennial_workflow_versions", &of_a_version).await;
    let limit = "UPDATE perennial.perennial_workflow_versions SET run_limit_scope = 1 \
                 WHERE workflow_version_id = $1";
    let state = "UPDATE perennial.perennial_workflow_runs SET state = 99 WHERE id = $1";
    let origin = "UPDATE perennial.perennial_workflow_runs SET origin = 99 WHERE id = $1";

    // The decode reads the run limit first, then the origin, then the state: each
    // break hides the ones that it follows.
    for (change, text) in [
        (state, "has the state 99, outside its CHECK"),
        (origin, "has the origin 99, outside its CHECK"),
        (
            limit,
            "breaks its contract: it has the run limit None with the scope Some(1) and the key \
             None",
        ),
    ] {
        match change == limit {
            true => change_one_row(client, change, &[&version]).await,
            false => change_one_row(client, change, &[&source]).await,
        }
        let refused = rerun(
            &h,
            &request(&h, source, RerunKey::Unkeyed),
            StartMode::Fresh,
        )
        .await
        .expect_err(text);
        let WorkflowRerunError::Broker(refused) = &refused else {
            panic!("{text}: {refused:?}");
        };
        assert_eq!(
            breach_text(refused),
            format!("workflow run {source} {text}")
        );
    }
    h.teardown().await;
}

#[test]
fn a_run_limit_whose_stored_keying_is_broken_is_refused_with_its_run() {
    let run = "workflow run 7";
    for (scope, text) in [
        (9, "has the scope 9, outside its CHECK"),
        (2, "has no key field, and it is keyed by an input field"),
    ] {
        let refused = source_keying(run, "lim", scope, None).expect_err(text);
        assert_eq!(
            refused.to_string(),
            format!("run limit \"lim\" of workflow run 7 {text}")
        );
    }
}

#[test]
fn the_key_of_a_workflow_rerun_limit_follows_the_scope_of_its_limit() {
    use perennial_core_store::history::identity::keys::{
        creating_run_limit_key_digest, no_creating_run_limit_key_digest,
    };
    let source_key = creating_run_limit_key_digest(Uuid::from_u128(0x77));
    assert_eq!(
        rerun_limit_key(&RunLimitKeying::WholeLimit, source_key),
        source_key
    );
    assert_eq!(
        rerun_limit_key(
            &RunLimitKeying::InputField {
                key_field: "tenant".to_owned()
            },
            source_key
        ),
        source_key
    );
    assert_eq!(
        rerun_limit_key(&RunLimitKeying::CreatingRun, source_key),
        no_creating_run_limit_key_digest(),
        "a rerun is created by no run"
    );
}

#[test]
fn a_keyed_workflow_rerun_that_replayed_a_run_answers_the_closed_end_kind_of_that_run() {
    use perennial_core_model::catalog::RunEndKind;
    let lineage = StartLineage::RerunOf {
        rerun_of_workflow_run_id: Uuid::from_u128(2),
        rerun_root_workflow_run_id: Uuid::from_u128(3),
    };
    let mut ends = vec![ReplayedRunEnd::NotEnded];
    ends.extend(RunEndKind::ALL.map(ReplayedRunEnd::Ended));
    for end_kind in ends {
        let outcome = StartWorkflowItemOutcome::Replayed {
            workflow_run_id: Uuid::from_u128(9),
            end_kind,
            kept_until: None,
        };
        let (answer, run, replayed) = rerun_answer(&outcome, lineage);
        assert_eq!(
            answer,
            WorkflowRerunAnswer::KeyReplayed {
                workflow_run_id: Uuid::from_u128(9),
                end_kind,
                kept_until: None,
            }
        );
        assert_eq!((run, replayed), (Uuid::from_u128(9), true));
    }
}

#[test]
fn the_detail_of_a_rerun_command_gives_its_run_and_its_replay_flag() {
    let run = Uuid::from_u128(0x11);
    let root = Uuid::from_u128(0x22);
    for replayed in [false, true] {
        let detail = encode_rerun_operator_detail(run, root, replayed);
        assert_eq!(rerun_detail_of(Some(&detail)), Some((run, replayed)));
    }
    let mut broken = encode_rerun_operator_detail(run, root, false);
    broken[RERUN_DETAIL_BYTES - 1] = 2;
    assert_eq!(rerun_detail_of(Some(&broken)), None);
    assert_eq!(rerun_detail_of(None), None);
}

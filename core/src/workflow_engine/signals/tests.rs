//! Live PostgreSQL tests of signals, end requests, signal-or-start, replies,
//! durable waits and change waits.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use uuid::Uuid;

use super::*;
use crate::broker::claims::{claim_wake_ups, ClaimWakeUpsRequest};
use crate::broker::core_rows::StatementLog;
use crate::durable::waits::{
    ChangeAnswer, ChangeOfMember, SignalArrival, WaitAllAnswer, WaitAllMemberAnswer,
    WaitFirstAnswer, WaitMember, WaitUntil,
};
use crate::durable::wake_up::{begin_wake_up, BeginWakeUpOutcome, BeginWakeUpRequest};
use crate::durable::{
    run_durable_wake_up, DurableBodyError, DurableBodyResult, DurableContext, DurableRunOptions,
    DurableTaskRequest, DurableTurnOutcome, DurableWakeUpReport,
};
use crate::history::identity::uuid7::mint_workflow_id;
use crate::workflow_engine::change_waiters::{
    run_change_waiter_pass, ObservedFact, SeenToken, WatchedFact, WorkflowRunFact,
};
use crate::workflow_engine::expected_run::ExpectedForm;
use crate::workflow_engine::expected_run::{ExpectedWorkflowRun, RefDefinition};
use crate::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphSignalWaitNodeSpec,
    GraphTimerTarget,
};
use crate::workflow_engine::port_tests::support::{
    GraphTestHarness, HarnessConfig, WorkflowSpecConfig,
};
use crate::workflow_engine::unbegun_wake_up::BegunWakeUp;
use perennial_core_model::catalog::WorkflowRunState;
use perennial_core_model::core::declarations::WorkflowForm;

pub(super) type BodyFuture<'a> =
    Pin<Box<dyn Future<Output = Result<DurableBodyResult, DurableBodyError>> + Send + 'a>>;

pub(super) fn durable(name: &str) -> WorkflowSpecConfig {
    WorkflowSpecConfig {
        form: WorkflowForm::DurableFunction,
        ..WorkflowSpecConfig::graph(name)
    }
}

pub(super) async fn fixture() -> GraphTestHarness {
    let cfg = HarnessConfig::default()
        .with_workflow(WorkflowSpecConfig::graph("wf.sig").with_signal("approval", 2))
        .with_workflow(
            durable("dur.sig")
                .with_signal("approval", 2)
                .with_signal("ask", 4),
        )
        .with_workflow(durable("dur.peer").with_signal("ask", 4))
        .observing_all_definitions();
    let mut h = GraphTestHarness::new(cfg).await;
    h.register_builder("wf.sig", 1, |_| {
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::signal_wait(
                1,
                "wait_approval",
                GraphSignalWaitNodeSpec {
                    signal_name: "approval".to_owned(),
                    match_key_rule: perennial_core_model::core::keys::MatchKeyRule::NotTaken,
                    match_key: crate::workflow_engine::signals::WaitMatchKey::NotGiven,
                    until: GraphTimerTarget::after_duration(Duration::from_secs(3600)),
                    publish_as: None,
                },
                vec![],
            )],
            end: GraphEndRule::all_of(Some(1), vec![GraphEdge::succeeded(1)]),
        })
    });
    h
}

pub(super) fn at(h: &GraphTestHarness, run: Uuid) -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: run,
        retention_class_id: h.workflow_class_id,
    }
}

pub(super) fn request(
    h: &GraphTestHarness,
    run: Uuid,
    workflow: &str,
    name: &str,
    payload: &[u8],
) -> SignalSendRequest {
    SignalSendRequest {
        target: at(h, run),
        expected: crate::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            workflow.to_owned(),
        ),
        signal_name: name.to_owned(),
        payload: payload.to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: mint_workflow_id().expect("request id"),
    }
}

pub(super) async fn send(
    h: &GraphTestHarness,
    req: SignalSendRequest,
) -> Result<SignalSendAnswer, SignalSendError> {
    let prepared = prepare_signal(req, SignalSender::Caller).expect("valid signal");
    send_signal(&h.pool, StatementLog::Off, None, None, &prepared).await
}

pub(super) async fn begin_next(h: &GraphTestHarness) -> Option<BegunWakeUp> {
    let request = ClaimWakeUpsRequest {
        worker_id: h.ids.worker_id,
        routes: h.all_wake_up_routes(),
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(1),
        runs_held_by_worker: Vec::new(),
    };
    let entry = claim_wake_ups(&h.pool, StatementLog::Off, &request)
        .await
        .expect("claim")
        .claimed
        .into_iter()
        .next()?;
    let begin = BeginWakeUpRequest {
        workflow_run_id: entry.workflow_run_id,
        retention_class_id: entry.retention_class_id,
        worker_id: h.ids.worker_id,
        claim_generation: entry.claim_generation,
        served_version_ids: None,
        crash_limit: None,
    };
    match begin_wake_up(&h.pool, StatementLog::Off, &begin)
        .await
        .expect("begin")
    {
        BeginWakeUpOutcome::Begun(begun) | BeginWakeUpOutcome::AlreadyBegun(begun) => Some(begun),
        other @ (BeginWakeUpOutcome::EndedOwedE2 { .. }
        | BeginWakeUpOutcome::StoppedNoWakeUp { .. }
        | BeginWakeUpOutcome::QuarantinedAtCrashLimit { .. }
        | BeginWakeUpOutcome::ReleasedToVersionRoute { .. }
        | BeginWakeUpOutcome::LostClaim
        | BeginWakeUpOutcome::RunAbsent
        | BeginWakeUpOutcome::Defect) => panic!("unexpected begin {other:?}"),
    }
}

pub(super) async fn turn<F>(h: &GraphTestHarness, body: F) -> DurableWakeUpReport
where
    F: for<'a> FnOnce(&'a mut DurableContext) -> BodyFuture<'a> + Send,
{
    let begun = begin_next(h).await.expect("a wake-up is due");
    run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &DurableRunOptions::for_test_url(h.db.url()),
        body,
    )
    .await
    .expect("durable wake-up")
}

pub(super) async fn state_of(h: &GraphTestHarness, run: Uuid) -> WorkflowRunState {
    h.read_run(run, None).await.run.state
}

pub(super) fn until_hour() -> WaitUntil {
    WaitUntil::Bound(GraphTimerTarget::after_duration(Duration::from_secs(3600)))
}

pub(super) fn approval() -> WaitMember {
    WaitMember::Signal(SignalArrival::Declared {
        name: "approval".to_owned(),
        match_key: SignalMatchKey::NoKey,
    })
}

pub(super) async fn count(h: &GraphTestHarness, sql: &str, run: Uuid) -> i64 {
    let client = crate::test_support::connect(h.db.url()).await;
    client.query_one(sql, &[&run]).await.expect("count").get(0)
}

#[tokio::test]
async fn a_signal_is_buffered_with_no_open_wait_and_a_repeat_of_its_request_answers_already_applied(
) {
    let h = fixture().await;
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    let req = request(&h, run, "dur.sig", "approval", b"\"yes\"");
    let first = send(&h, req.clone()).await.expect("accepted");
    let SignalSendAnswer::Accepted {
        signal_seq,
        delivery,
        buffered,
        sent,
    } = first
    else {
        panic!("expected Accepted, got {first:?}");
    };
    assert_eq!((delivery, buffered), (SignalDelivery::Buffered, 1));
    let repeat = send(&h, req).await.expect("repeat");
    assert_eq!(
        repeat,
        SignalSendAnswer::AlreadyApplied {
            signal_seq,
            delivery: SignalDelivery::Buffered,
            buffered: Some(1),
            sent,
        }
    );
    assert_eq!(sent.receiver.workflow_run_id, run);
    assert_ne!(sent.dedup_digest, uuid::Uuid::nil());
    let items = count(
        &h,
        "SELECT count(*) FROM perennial.perennial_workflow_run_inbox WHERE workflow_run_id = $1 AND kind = 2",
        run,
    )
    .await;
    assert_eq!(items, 1);
    let events = crate::feed::support::assert_pending_events_known(h.db.url()).await;
    assert!(
        events.iter().any(|event| matches!(
            event,
            crate::feed::event::FeedEvent::WorkflowRun(
                crate::feed::event::WorkflowRunEvent::SignalAccepted {
                    signal: name,
                    delivery: crate::feed::event::SignalDelivery::Buffered,
                    ..
                }
            ) if name == "approval"
        )),
        "the buffered signal names itself: {events:?}"
    );
}

#[tokio::test]
async fn a_dedup_key_answers_duplicate_for_the_same_payload_and_a_dedup_key_conflict_for_another() {
    let h = fixture().await;
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    let keyed = |payload: &[u8]| SignalSendRequest {
        dedup: SignalDedup::ByKey("order-7".to_owned()),
        ..request(&h, run, "dur.sig", "approval", payload)
    };
    let first = send(&h, keyed(b"1")).await.expect("accepted");
    let SignalSendAnswer::Accepted {
        signal_seq, sent, ..
    } = first
    else {
        panic!("expected Accepted, got {first:?}");
    };
    assert_eq!(
        send(&h, keyed(b"1")).await.expect("duplicate"),
        SignalSendAnswer::Duplicate { signal_seq, sent }
    );
    let conflict = send(&h, keyed(b"2")).await;
    assert!(matches!(
        conflict,
        Err(SignalSendError::Refused(
            SignalRefusal::DedupKeyConflict { .. }
        ))
    ));
}

#[tokio::test]
async fn the_buffer_limit_refuses_the_signal_that_would_pass_it_over_every_match_key() {
    let h = fixture().await;
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    let with_key = |key: &str| SignalSendRequest {
        match_key: SignalMatchKey::Key(key.to_owned()),
        ..request(&h, run, "dur.sig", "approval", b"1")
    };
    send(&h, with_key("a")).await.expect("first");
    let second = send(&h, with_key("b")).await.expect("second");
    assert!(matches!(
        second,
        SignalSendAnswer::Accepted { buffered: 2, .. }
    ));
    let third = send(&h, with_key("c")).await;
    assert!(matches!(
        third,
        Err(SignalSendError::Refused(SignalRefusal::BufferFull {
            buffer_limit: 2
        }))
    ));
}

#[tokio::test]
async fn an_undeclared_name_another_definition_and_the_reserved_name_are_refused() {
    let h = fixture().await;
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    let undeclared = send(&h, request(&h, run, "dur.sig", "nope", b"1")).await;
    assert!(matches!(
        undeclared,
        Err(SignalSendError::Refused(SignalRefusal::NotDeclared))
    ));
    let other = send(&h, request(&h, run, "dur.peer", "ask", b"1")).await;
    assert!(
        matches!(
            &other,
            Err(SignalSendError::Refused(
                SignalRefusal::RunOfAnotherDefinition { found }
            )) if found.as_str() == "dur.sig"
        ),
        "the refusal names the workflow that the run has: {other:?}"
    );
    let of_form = |form| SignalSendRequest {
        expected: ExpectedWorkflowRun {
            definition: RefDefinition::NotKnown,
            form,
        },
        ..request(&h, run, "dur.sig", "ask", b"1")
    };
    let other_form = send(&h, of_form(ExpectedForm::Graph)).await;
    assert!(
        matches!(
            &other_form,
            Err(SignalSendError::Refused(
                SignalRefusal::RunOfAnotherDefinition { found }
            )) if found.as_str() == "dur.sig"
        ),
        "a run of a durable function is no graph run: {other_form:?}"
    );
    let own_form = send(&h, of_form(ExpectedForm::DurableFunction)).await;
    assert!(own_form.is_ok(), "{own_form:?}");
    let reserved = prepare_signal(
        request(&h, run, "dur.sig", "perennial.end_request", b"1"),
        SignalSender::Caller,
    );
    assert_eq!(reserved, Err(SignalValidationError::SignalNameReserved));
}

#[tokio::test]
async fn a_graph_signal_wait_is_delivered_a_sent_signal_and_a_graph_run_refuses_request_end() {
    let h = fixture().await;
    let run = h.start_graph("wf.sig", 1, b"{}").await;
    let _built = h.drive_until_quiescent(None, 10).await;
    let delivered = send(&h, request(&h, run, "wf.sig", "approval", b"\"ok\""))
        .await
        .expect("sent");
    assert!(matches!(
        delivered,
        SignalSendAnswer::Accepted {
            delivery: SignalDelivery::Delivered,
            ..
        }
    ));
    let _woken = h.drive_until_quiescent(None, 10).await;
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Completed);

    let graph = h.start_graph("wf.sig", 1, b"{}").await;
    let command = EndRequestCommand {
        target: at(&h, graph),
        window: Duration::from_secs(60),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "stop".to_owned(),
        issuer: EndRequestIssuer::Operator,
    };
    let refused = request_end(&h.pool, StatementLog::Off, None, None, &command).await;
    let Err(EndRequestError::Refused(EndRequestRefusal::RunOfAnotherDefinition { found })) =
        refused
    else {
        panic!("a graph run takes no end request: {refused:?}");
    };
    assert_eq!(found.as_str(), "wf.sig");
    let rows = count(
        &h,
        "SELECT count(*) FROM perennial.perennial_operator_commands WHERE subject_id = $1",
        graph,
    )
    .await;
    assert_eq!(rows, 0);
    let events = crate::feed::support::assert_pending_events_known(h.db.url()).await;
    let consumed = events
        .iter()
        .filter(|event| {
            matches!(
                event,
                crate::feed::event::FeedEvent::WorkflowRun(
                    crate::feed::event::WorkflowRunEvent::SignalConsumed { .. }
                )
            )
        })
        .count();
    assert_eq!(
        consumed, 1,
        "the graph consume writes the event of the durable consume: {events:?}"
    );
}

pub(super) fn end_command(h: &GraphTestHarness, run: Uuid, window: Duration) -> EndRequestCommand {
    EndRequestCommand {
        target: at(h, run),
        window,
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "release the slot".to_owned(),
        issuer: EndRequestIssuer::Operator,
    }
}

#[tokio::test]
async fn request_end_sets_the_window_once_a_repeat_answers_already_applied_and_a_second_keeps_the_first(
) {
    let h = fixture().await;
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    let command = end_command(&h, run, Duration::from_secs(600));
    let first = request_end(&h.pool, StatementLog::Off, None, None, &command)
        .await
        .expect("recorded");
    let EndRequestAnswer::Recorded { window_ends_at } = first else {
        panic!("expected Recorded, got {first:?}");
    };
    let repeat = request_end(&h.pool, StatementLog::Off, None, None, &command)
        .await
        .expect("repeat");
    assert_eq!(repeat, EndRequestAnswer::AlreadyApplied { window_ends_at });
    let second = request_end(
        &h.pool,
        StatementLog::Off,
        None,
        None,
        &end_command(&h, run, Duration::from_secs(5)),
    )
    .await
    .expect("second");
    assert_eq!(
        second,
        EndRequestAnswer::AlreadyRequested { window_ends_at }
    );
    let signals = count(
        &h,
        "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1",
        run,
    )
    .await;
    assert_eq!(signals, 1);
    let events = crate::feed::support::assert_pending_events_known(h.db.url()).await;
    assert!(
        events.iter().any(|event| matches!(
            event,
            crate::feed::event::FeedEvent::WorkflowRun(
                crate::feed::event::WorkflowRunEvent::EndRequested {
                    window_ends_at: packed,
                    ..
                }
            ) if *packed == window_ends_at
        )),
        "the end request packs the end of its window: {events:?}"
    );
}

#[tokio::test]
async fn a_wait_takes_the_end_request_and_end_run_cancelled_ends_the_run_cancelled() {
    let h = fixture().await;
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    request_end(
        &h.pool,
        StatementLog::Off,
        None,
        None,
        &end_command(&h, run, Duration::from_secs(600)),
    )
    .await
    .expect("recorded");
    let report = turn(&h, |ctx| {
        Box::pin(async move {
            let answer = ctx
                .wait_first(
                    &[WaitMember::Signal(SignalArrival::EndRequest)],
                    until_hour(),
                )
                .await?;
            let WaitFirstAnswer::EndRequested { requested, .. } = answer else {
                panic!("expected the end request, got {answer:?}");
            };
            assert_eq!(requested.reason, "release the slot");
            Ok(DurableBodyResult::CancelledByEndRequest(
                requested.end_run_cancelled(),
            ))
        })
    })
    .await;
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Cancelled { .. }
    ));
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Cancelled);
}

#[tokio::test]
async fn the_end_window_ends_a_run_that_never_takes_its_end_request_cancelled() {
    let h = fixture().await;
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    request_end(
        &h.pool,
        StatementLog::Off,
        None,
        None,
        &end_command(&h, run, Duration::from_millis(1)),
    )
    .await
    .expect("recorded");
    tokio::time::sleep(Duration::from_millis(20)).await;
    let report = turn(&h, |ctx| {
        Box::pin(async move {
            ctx.sleep(crate::durable::DurableSleepRequest::after(
                Duration::from_secs(60),
            ))
            .await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Cancelled { .. } | DurableTurnOutcome::Failed { .. }
    ));
    assert_eq!(state_of(&h, run).await, WorkflowRunState::Cancelled);
}

async fn approve_body(
    ctx: &mut DurableContext,
    seen: Arc<Mutex<Vec<WaitFirstAnswer>>>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let answer = ctx.wait_first(&[approval()], until_hour()).await?;
    seen.lock().expect("seen").push(answer);
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

#[tokio::test]
async fn wait_first_takes_a_buffered_signal_at_its_call_and_a_replay_answers_the_same() {
    let h = fixture().await;
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    send(&h, request(&h, run, "dur.sig", "approval", b"\"first\""))
        .await
        .expect("buffered");
    send(&h, request(&h, run, "dur.sig", "approval", b"\"second\""))
        .await
        .expect("buffered");
    let seen = Arc::new(Mutex::new(Vec::new()));
    let first_seen = Arc::clone(&seen);
    let report = turn(&h, move |ctx| Box::pin(approve_body(ctx, first_seen))).await;
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    let answers = seen.lock().expect("seen").clone();
    let [WaitFirstAnswer::SignalReceived { member: 0, signal }] = answers.as_slice() else {
        panic!("expected one signal answer, got {answers:?}");
    };
    assert_eq!(signal.payload, b"\"first\"".to_vec());
    let consumed = count(&h, "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1 AND consumed_by_step_seq IS NOT NULL", run).await;
    assert_eq!(consumed, 1);
    let events = count(
        &h,
        "SELECT count(*) FROM perennial.perennial_workflow_run_events WHERE workflow_run_id = $1 AND kind = 11",
        run,
    )
    .await;
    assert_eq!(events, 1);
    let ended_in_call = count(
        &h,
        "SELECT count(*) FROM perennial.perennial_workflow_run_events WHERE workflow_run_id = $1 AND kind = 3 AND code = 4",
        run,
    )
    .await;
    let started = count(
        &h,
        "SELECT count(*) FROM perennial.perennial_workflow_run_events WHERE workflow_run_id = $1 AND kind = 3 AND code = 3",
        run,
    )
    .await;
    assert_eq!(
        (ended_in_call, started),
        (1, 0),
        "a wait that the call answers writes one step change: its final state"
    );
    let not_consumed = count(
        &h,
        "SELECT count(*) FROM perennial.perennial_workflow_run_events WHERE workflow_run_id = $1 AND kind = 4",
        run,
    )
    .await;
    assert_eq!(
        not_consumed, 1,
        "the second signal is recorded as not consumed at the end"
    );
    let events = crate::feed::support::assert_pending_events_known(h.db.url()).await;
    assert!(
        events.iter().any(|event| matches!(
            event,
            crate::feed::event::FeedEvent::WorkflowRun(
                crate::feed::event::WorkflowRunEvent::SignalConsumed {
                    signal: name,
                    ..
                }
            ) if name == "approval"
        )),
        "the durable consume packs its signal and its step: {events:?}"
    );
}

/// The signals of `run` that are stored, its inbox items and its feed events
/// of accepted signals.
async fn stored_parts_of_a_signal(h: &GraphTestHarness, run: Uuid) -> (i64, i64, usize) {
    let signals = count(
        h,
        "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1",
        run,
    )
    .await;
    let items = count(
        h,
        "SELECT count(*) FROM perennial.perennial_workflow_run_inbox WHERE workflow_run_id = $1 AND kind = 2",
        run,
    )
    .await;
    let accepted = crate::feed::support::pending_typed_events(h.db.url())
        .await
        .into_iter()
        .filter(|event| {
            matches!(
                event,
                crate::feed::event::FeedEvent::WorkflowRun(
                    crate::feed::event::WorkflowRunEvent::SignalAccepted { .. }
                )
            )
        })
        .count();
    (signals, items, accepted)
}

/// The wake of the run is the last write of an accepted signal. When it
/// fails, no part of the send stays, and the same request sent again is
/// accepted for the first time and wakes the run.
#[tokio::test]
async fn a_signal_send_whose_wake_fails_leaves_no_part_and_the_same_request_is_accepted_later() {
    let h = fixture().await;
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    let waits = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&waits);
    let report = turn(&h, move |ctx| Box::pin(approve_body(ctx, seen))).await;
    assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .batch_execute(
            "CREATE FUNCTION perennial.refuse_a_wake() RETURNS trigger LANGUAGE plpgsql AS $body$ \
             BEGIN RAISE EXCEPTION 'wake refused by the test' USING ERRCODE = 'XX000'; END \
             $body$; \
             CREATE TRIGGER refuse_a_wake BEFORE INSERT OR UPDATE ON perennial.perennial_wake_up_queue \
             FOR EACH ROW EXECUTE FUNCTION perennial.refuse_a_wake()",
        )
        .await
        .expect("install the failure");
    let req = request(&h, run, "dur.sig", "approval", b"\"yes\"");

    let failed = send(&h, req.clone()).await;

    match failed {
        Err(SignalSendError::Broker(error)) => {
            assert!(
                format!("{error:?}").contains("wake refused by the test"),
                "another statement failed first: {error:?}"
            );
        }
        other => panic!("the send of a wake that fails answers its error: {other:?}"),
    }
    assert_eq!(
        stored_parts_of_a_signal(&h, run).await,
        (0, 0, 0),
        "signal rows, inbox items and feed events of the failed send"
    );

    client
        .batch_execute("DROP TRIGGER refuse_a_wake ON perennial.perennial_wake_up_queue")
        .await
        .expect("remove the failure");
    let accepted = send(&h, req).await.expect("the same request");
    assert!(
        matches!(
            accepted,
            SignalSendAnswer::Accepted {
                delivery: SignalDelivery::Delivered,
                ..
            }
        ),
        "{accepted:?}"
    );
    assert_eq!(stored_parts_of_a_signal(&h, run).await, (1, 1, 1));
    let seen = Arc::clone(&waits);
    let report = turn(&h, move |ctx| Box::pin(approve_body(ctx, seen))).await;
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
}

/// The wait that started in one wake-up and was answered in the next wrote
/// one step change event for each of its two states.
async fn assert_one_step_change_for_each_state(h: &GraphTestHarness, run: Uuid) {
    for state in [3_i16, 4] {
        let changes = count(
            h,
            &format!("SELECT count(*) FROM perennial.perennial_workflow_run_events WHERE workflow_run_id = $1 AND kind = 3 AND code = {state}"),
            run,
        )
        .await;
        assert_eq!(changes, 1, "one step change event for the state {state}");
    }
}

#[tokio::test]
async fn wait_first_suspends_and_a_later_signal_with_its_match_key_answers_it_in_phase_one() {
    let h = fixture().await;
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    let keyed_member = WaitMember::Signal(SignalArrival::Declared {
        name: "approval".to_owned(),
        match_key: SignalMatchKey::Key("eu".to_owned()),
    });
    let body_member = keyed_member.clone();
    let report = turn(&h, move |ctx| {
        Box::pin(async move {
            ctx.wait_first(&[body_member], until_hour()).await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
    let other_key = send(
        &h,
        SignalSendRequest {
            match_key: SignalMatchKey::Key("us".to_owned()),
            ..request(&h, run, "dur.sig", "approval", b"1")
        },
    )
    .await
    .expect("buffered");
    assert!(matches!(
        other_key,
        SignalSendAnswer::Accepted {
            delivery: SignalDelivery::Buffered,
            ..
        }
    ));
    let same_key = send(
        &h,
        SignalSendRequest {
            match_key: SignalMatchKey::Key("eu".to_owned()),
            ..request(&h, run, "dur.sig", "approval", b"2")
        },
    )
    .await
    .expect("delivered");
    assert!(matches!(
        same_key,
        SignalSendAnswer::Accepted {
            delivery: SignalDelivery::Delivered,
            ..
        }
    ));
    let seen = Arc::new(Mutex::new(None));
    let slot = Arc::clone(&seen);
    let report = turn(&h, move |ctx| {
        Box::pin(async move {
            let answer = ctx.wait_first(&[keyed_member], until_hour()).await?;
            *slot.lock().expect("slot") = Some(answer);
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    let answer = seen.lock().expect("slot").clone();
    assert!(
        matches!(answer, Some(WaitFirstAnswer::SignalReceived { ref signal, .. }) if signal.payload == b"2" && signal.match_key.as_deref() == Some("eu"))
    );
    assert_one_step_change_for_each_state(&h, run).await;
}

#[tokio::test]
async fn wait_first_answers_time_reached_when_until_has_passed() {
    let h = fixture().await;
    let _run = h.start_graph("dur.sig", 1, b"{}").await;
    let short = WaitUntil::Bound(GraphTimerTarget::after_duration(Duration::from_millis(1)));
    let report = turn(&h, move |ctx| {
        Box::pin(async move {
            ctx.wait_first(&[approval()], short).await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
    tokio::time::sleep(Duration::from_millis(20)).await;
    let client = crate::test_support::connect(h.db.url()).await;
    client
        .execute(
            "UPDATE perennial.perennial_wake_up_queue SET due_at = perennial.perennial_now() WHERE state = 1",
            &[],
        )
        .await
        .expect("due");
    let seen = Arc::new(Mutex::new(None));
    let slot = Arc::clone(&seen);
    let _report = turn(&h, move |ctx| {
        Box::pin(async move {
            let answer = ctx.wait_first(&[approval()], short).await?;
            *slot.lock().expect("slot") = Some(answer);
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    assert!(matches!(
        *seen.lock().expect("slot"),
        Some(WaitFirstAnswer::TimeReached { .. })
    ));
}

#[tokio::test]
async fn wait_first_answers_an_ended_step_in_the_same_wake_up_and_wait_all_gives_every_outcome_in_order(
) {
    let h = fixture().await;
    let _run = h.start_graph("dur.sig", 1, b"{}").await;
    let report = turn(&h, |ctx| {
        Box::pin(async move {
            let one = ctx
                .start_task(DurableTaskRequest::new("t.echo", b"1".to_vec()))
                .await?;
            let two = ctx
                .start_task(DurableTaskRequest::new("t.echo", b"2".to_vec()))
                .await?;
            let members = [WaitMember::Step(one), WaitMember::Step(two)];
            ctx.wait_all(&members, &[SignalArrival::EndRequest], until_hour())
                .await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    assert!(matches!(report.outcome, DurableTurnOutcome::Suspend { .. }));
    finish_step_tasks(&h, 2).await;
    let all = Arc::new(Mutex::new(None));
    let first = Arc::new(Mutex::new(None));
    let (all_slot, first_slot) = (Arc::clone(&all), Arc::clone(&first));
    let report = turn(&h, move |ctx| {
        Box::pin(async move {
            let one = ctx
                .start_task(DurableTaskRequest::new("t.echo", b"1".to_vec()))
                .await?;
            let two = ctx
                .start_task(DurableTaskRequest::new("t.echo", b"2".to_vec()))
                .await?;
            let members = [WaitMember::Step(one), WaitMember::Step(two)];
            *all_slot.lock().expect("all") = Some(
                ctx.wait_all(&members, &[SignalArrival::EndRequest], until_hour())
                    .await?,
            );
            *first_slot.lock().expect("first") = Some(
                ctx.wait_first(&[WaitMember::Step(two)], WaitUntil::NoTimeBound)
                    .await?,
            );
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    let all = all.lock().expect("all").clone();
    let Some(WaitAllAnswer::AllEnded { members }) = all else {
        panic!("expected AllEnded, got {all:?}");
    };
    assert_eq!(members.len(), 2);
    assert!(
        matches!(&members[0], WaitAllMemberAnswer::Step(crate::durable::DurableStepOutcome::Succeeded(v)) if v.as_slice() == b"1")
    );
    assert!(matches!(
        *first.lock().expect("first"),
        Some(WaitFirstAnswer::StepEnded { member: 0, .. })
    ));
}

#[tokio::test]
async fn signal_or_start_starts_one_run_with_the_signal_then_signals_the_open_run_of_the_key() {
    let h = fixture().await;
    let call = || {
        let mut item = crate::workflow_engine::start::WorkflowStartItem::new(
            "dur.sig",
            Some(1),
            h.workflow_class_id,
            b"{}".to_vec(),
        );
        item.once = Some(
            perennial_core_model::core::task::send_types::SendOnce::new("customer-9", 3600)
                .expect("once"),
        );
        let start =
            crate::workflow_engine::start::prepare_workflow_start(&item, &Default::default())
                .expect("start");
        prepare_signal_or_start(
            SignalOrStartRequest {
                start,
                signal_name: "approval".to_owned(),
                payload: b"1".to_vec(),
                match_key: SignalMatchKey::NoKey,
                dedup: SignalDedup::ByRequestId,
            },
            SignalSender::Caller,
        )
        .expect("prepared")
    };
    let first = signal_or_start(&h.pool, StatementLog::Off, None, None, &call())
        .await
        .expect("started");
    let SignalOrStartAnswer::StartedWithSignal {
        workflow_run_id, ..
    } = first
    else {
        panic!("expected StartedWithSignal, got {first:?}");
    };
    let second = signal_or_start(&h.pool, StatementLog::Off, None, None, &call())
        .await
        .expect("signaled");
    assert!(
        matches!(second, SignalOrStartAnswer::SignaledOpenRun { workflow_run_id: run, signal: SignalSendAnswer::Accepted { buffered: 2, .. }, .. } if run == workflow_run_id)
    );
    let third = signal_or_start(&h.pool, StatementLog::Off, None, None, &call()).await;
    assert!(matches!(
        third,
        Err(SignalOrStartError::Refused(SignalOrStartRefusal::Signal {
            refusal: SignalRefusal::BufferFull { .. },
            ..
        }))
    ));
}

#[tokio::test]
async fn wait_for_reply_times_out_while_the_receiver_is_open_and_answers_not_coming_after_it_ends()
{
    let h = fixture().await;
    let run = h.start_graph("dur.peer", 1, b"{}").await;
    let req = SignalSendRequest {
        dedup: SignalDedup::ByKey("ask-1".to_owned()),
        ..request(&h, run, "dur.peer", "ask", b"1")
    };
    let prepared = prepare_signal(req, SignalSender::Caller).expect("valid");
    send_signal(&h.pool, StatementLog::Off, None, None, &prepared)
        .await
        .expect("sent");
    let sent = SentSignalRef {
        receiver: at(&h, run),
        dedup_digest: prepared.dedup_digest(),
    };
    let waited = wait_for_reply(
        &h.pool,
        StatementLog::Off,
        None,
        sent,
        Duration::from_millis(30),
    )
    .await
    .expect("waited");
    assert!(matches!(
        waited,
        ReplyWaitAnswer::TimedOut {
            receiver_state: WorkflowRunState::Active
        }
    ));
    let read_once = wait_for_reply(&h.pool, StatementLog::Off, None, sent, Duration::ZERO)
        .await
        .expect("a wait of zero reads the answer once");
    assert!(matches!(
        read_once,
        ReplyWaitAnswer::TimedOut {
            receiver_state: WorkflowRunState::Active
        }
    ));
    let _ended = turn(&h, |_ctx| {
        Box::pin(async move { Ok(DurableBodyResult::Completed(b"null".to_vec())) })
    })
    .await;
    let after = wait_for_reply(
        &h.pool,
        StatementLog::Off,
        None,
        sent,
        Duration::from_millis(30),
    )
    .await
    .expect("answered");
    assert_eq!(
        after,
        ReplyWaitAnswer::NotComing {
            cause: ReplyNotComingCause::SignalNotConsumed,
            receiver_end: WorkflowRunState::Completed
        }
    );
}

#[tokio::test]
async fn a_recorded_signal_is_replied_once_and_the_reply_answers_the_senders_change_wait() {
    let h = fixture().await;
    let peer = h.start_graph("dur.peer", 1, b"{}").await;
    let peer_at = at(&h, peer);
    let suspended = turn(&h, |ctx| Box::pin(peer_replies(ctx))).await;
    assert!(matches!(
        suspended.outcome,
        DurableTurnOutcome::Suspend { .. }
    ));
    let sender = h.start_graph("dur.sig", 1, b"{}").await;
    let first = turn(&h, move |ctx| Box::pin(sender_asks(ctx, peer_at))).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Suspend { .. }));
    let _peer_done = turn(&h, |ctx| Box::pin(peer_replies(ctx))).await;
    assert_eq!(state_of(&h, peer).await, WorkflowRunState::Completed);
    let _pass = run_change_waiter_pass(&h.pool, StatementLog::Off)
        .await
        .expect("pass");
    let done = turn(&h, move |ctx| Box::pin(sender_asks(ctx, peer_at))).await;
    assert!(matches!(done.outcome, DurableTurnOutcome::Completed { .. }));
    assert_eq!(state_of(&h, sender).await, WorkflowRunState::Completed);
}

#[tokio::test]
async fn a_change_wait_on_another_runs_end_is_woken_by_the_change_waiter_pass() {
    let h = fixture().await;
    let target = h.start_graph("dur.peer", 1, b"{}").await;
    let _parked = turn(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    let waiter = h.start_graph("dur.sig", 1, b"{}").await;
    let member = WaitMember::Change(ChangeOfMember::Observe {
        watched: WatchedFact::WorkflowRun {
            run: at(&h, target),
            fact: WorkflowRunFact::End,
        },
        after: SeenToken::NotSeenYet,
    });
    let seen = Arc::new(Mutex::new(None));
    let (first_member, first_seen) = (member.clone(), Arc::clone(&seen));
    let waiting = turn(&h, move |ctx| {
        Box::pin(waits_on_member(ctx, first_member, first_seen))
    })
    .await;
    assert!(matches!(
        waiting.outcome,
        DurableTurnOutcome::Suspend { .. }
    ));
    let waiter_rows =
        "SELECT count(*) FROM perennial.perennial_run_change_waiters WHERE waiter_run_id = $1";
    assert_eq!(count(&h, waiter_rows, waiter).await, 1);
    send(&h, request(&h, target, "dur.peer", "ask", b"1"))
        .await
        .expect("delivered");
    let _target_done = turn(&h, |ctx| Box::pin(waits_for_ask(ctx))).await;
    assert_eq!(state_of(&h, target).await, WorkflowRunState::Completed);
    let pass = run_change_waiter_pass(&h.pool, StatementLog::Off)
        .await
        .expect("pass");
    assert_eq!((pass.waiters_woken, pass.notices_deleted), (1, 1));
    let woken_seen = Arc::clone(&seen);
    let _woken = turn(&h, move |ctx| {
        Box::pin(waits_on_member(ctx, member, woken_seen))
    })
    .await;
    let answer = seen.lock().expect("seen").clone();
    assert!(matches!(
        answer,
        Some(WaitFirstAnswer::Changed {
            answer: ChangeAnswer::Observed(ObservedFact::WorkflowEnded {
                state: WorkflowRunState::Completed,
                ..
            }),
            ..
        })
    ));
    assert_eq!(count(&h, waiter_rows, waiter).await, 0);
}

#[tokio::test]
async fn a_recorded_end_request_to_another_run_is_recorded_once_and_its_replay_sends_nothing_again()
{
    let h = fixture().await;
    let target = h.start_graph("dur.peer", 1, b"{}").await;
    let target_at = at(&h, target);
    let parked = turn(&h, |ctx| {
        Box::pin(async move {
            ctx.wait_first(
                &[WaitMember::Signal(SignalArrival::EndRequest)],
                until_hour(),
            )
            .await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    })
    .await;
    assert!(matches!(parked.outcome, DurableTurnOutcome::Suspend { .. }));
    let _requester = h.start_graph("dur.sig", 1, b"{}").await;
    let first = turn(&h, move |ctx| Box::pin(requests_end_of(ctx, target_at))).await;
    assert!(matches!(first.outcome, DurableTurnOutcome::Suspend { .. }));
    assert_eq!(
        count(
            &h,
            "SELECT count(*) FROM perennial.perennial_operator_commands WHERE subject_id = $1 AND kind = 11",
            target
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &h,
            "SELECT count(*) FROM perennial.perennial_workflow_run_signals WHERE workflow_run_id = $1",
            target
        )
        .await,
        1
    );
    let woken = turn(&h, |ctx| {
        Box::pin(async move {
            let answer = ctx
                .wait_first(
                    &[WaitMember::Signal(SignalArrival::EndRequest)],
                    until_hour(),
                )
                .await?;
            let WaitFirstAnswer::EndRequested { requested, .. } = answer else {
                panic!("expected the end request, got {answer:?}")
            };
            assert_eq!(requested.reason, "drain");
            Ok(DurableBodyResult::CancelledByEndRequest(
                requested.end_run_cancelled(),
            ))
        })
    })
    .await;
    assert!(matches!(
        woken.outcome,
        DurableTurnOutcome::Cancelled { .. }
    ));
}

async fn peer_replies(ctx: &mut DurableContext) -> Result<DurableBodyResult, DurableBodyError> {
    let ask = WaitMember::Signal(SignalArrival::Declared {
        name: "ask".to_owned(),
        match_key: SignalMatchKey::NoKey,
    });
    let answer = ctx.wait_first(&[ask], until_hour()).await?;
    let WaitFirstAnswer::SignalReceived { signal, .. } = answer else {
        panic!("expected a signal, got {answer:?}")
    };
    ctx.reply(&signal, b"\"pong\"").await?;
    let again = ctx.reply(&signal, b"\"late\"").await;
    assert!(
        matches!(again, Err(DurableBodyError::Quarantine(_))),
        "a second reply is refused: {again:?}"
    );
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

async fn sender_asks(
    ctx: &mut DurableContext,
    peer_at: WorkflowRunLocation,
) -> Result<DurableBodyResult, DurableBodyError> {
    let ask = SignalSendRequest {
        target: peer_at,
        expected: crate::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            "dur.peer".to_owned(),
        ),
        signal_name: "ask".to_owned(),
        payload: b"\"ping\"".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByKey("ping-1".to_owned()),
        request_id: mint_workflow_id().expect("request id"),
    };
    let recorded = ctx.signal(ask).await?;
    let crate::durable::recorded_calls::RecordedSignal::Accepted { sent, .. } = recorded else {
        panic!("expected an accepted signal, got {recorded:?}");
    };
    let answer = ctx
        .wait_first(
            &[WaitMember::Change(ChangeOfMember::Reply(sent))],
            until_hour(),
        )
        .await?;
    assert!(matches!(
        answer,
        WaitFirstAnswer::Changed {
            answer: ChangeAnswer::Replied { .. },
            ..
        }
    ));
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

async fn requests_end_of(
    ctx: &mut DurableContext,
    target_at: WorkflowRunLocation,
) -> Result<DurableBodyResult, DurableBodyError> {
    let recorded = ctx
        .request_end(target_at, Duration::from_secs(600), "drain")
        .await?;
    assert!(matches!(
        recorded,
        crate::durable::recorded_calls::RecordedEndRequest::Answered(
            EndRequestAnswer::Recorded { .. }
        )
    ));
    ctx.sleep(crate::durable::DurableSleepRequest::after(
        Duration::from_secs(3600),
    ))
    .await?;
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

pub(super) async fn finish_step_tasks(h: &GraphTestHarness, count: usize) {
    for _task in 0..count {
        let running = h
            .claim_and_begin_one_task()
            .await
            .expect("a step task is due");
        let echoed = running.ctx.raw_input[1..].to_vec();
        let outcome =
            crate::workflow_engine::port_tests::support::TaskHandlerOutcome::Completed(echoed);
        h.finish_running_attempt(&running, outcome, None).await;
    }
}

pub(super) async fn waits_for_ask(
    ctx: &mut DurableContext,
) -> Result<DurableBodyResult, DurableBodyError> {
    let ask = WaitMember::Signal(SignalArrival::Declared {
        name: "ask".to_owned(),
        match_key: SignalMatchKey::NoKey,
    });
    ctx.wait_first(&[ask], until_hour()).await?;
    Ok(DurableBodyResult::Completed(b"\"done\"".to_vec()))
}

async fn waits_on_member(
    ctx: &mut DurableContext,
    member: WaitMember,
    seen: Arc<Mutex<Option<WaitFirstAnswer>>>,
) -> Result<DurableBodyResult, DurableBodyError> {
    let answer = ctx.wait_first(&[member], until_hour()).await?;
    *seen.lock().expect("seen") = Some(answer);
    Ok(DurableBodyResult::Completed(b"null".to_vec()))
}

#[test]
fn a_match_key_rule_keeps_its_stored_code_and_another_code_is_no_rule() {
    use perennial_core_model::core::keys::MatchKeyRule;

    for rule in [MatchKeyRule::NotTaken, MatchKeyRule::Required] {
        assert_eq!(MatchKeyRule::of_stored_code(rule.stored_code()), Ok(rule));
    }
    let refused = MatchKeyRule::of_stored_code(3).expect_err("3 is no rule");
    assert!(refused.contains("the match key rule 3"), "{refused}");
}

/// A `signal_or_start` hitting an open run holds leaves once and reads run
/// facts once inside its transaction (was 3 hold-leaf and 2 run-fact reads).
#[tokio::test]
async fn signal_or_start_hitting_open_run_reuses_leaves_and_run_facts() {
    let h = fixture().await;
    let call = || {
        let mut item = crate::workflow_engine::start::WorkflowStartItem::new(
            "dur.sig",
            Some(1),
            h.workflow_class_id,
            b"{}".to_vec(),
        );
        item.once = Some(
            perennial_core_model::core::task::send_types::SendOnce::new("customer-open-key", 3600)
                .expect("once"),
        );
        let start =
            crate::workflow_engine::start::prepare_workflow_start(&item, &Default::default())
                .expect("start");
        prepare_signal_or_start(
            SignalOrStartRequest {
                start,
                signal_name: "approval".to_owned(),
                payload: b"1".to_vec(),
                match_key: SignalMatchKey::NoKey,
                dedup: SignalDedup::ByRequestId,
            },
            SignalSender::Caller,
        )
        .expect("prepared")
    };
    let first = signal_or_start(&h.pool, StatementLog::Off, None, None, &call())
        .await
        .expect("started");
    assert!(matches!(
        first,
        SignalOrStartAnswer::StartedWithSignal { .. }
    ));

    let capture = crate::test_support::LogCapture::new();
    let _installed = capture.set_default();
    let second = signal_or_start(&h.pool, StatementLog::Info, None, None, &call())
        .await
        .expect("signaled open run");
    assert!(matches!(
        second,
        SignalOrStartAnswer::SignaledOpenRun { .. }
    ));

    let count_stmt = |name: &str| {
        capture
            .events()
            .iter()
            .filter(|event| event.target == "perennial.sql")
            .filter(|event| event.field("statement") == Some(name))
            .count()
    };
    // First call's class is the single workflow class in the fixture, so
    // locate_run_with_leaves_in_tx holds leaves once and passes them + facts
    // straight into apply_signal_with_target_in_tx.
    assert_eq!(
        count_stmt("workflow_reads_hold_leaf"),
        1,
        "signal_or_start on open run must hold leaves once (was 3)"
    );
    assert_eq!(
        count_stmt("signals_read_run_facts"),
        1,
        "signal_or_start on open run must read run facts once (was 2)"
    );
}

/// `request_end` holds leaves once and reuses its locked run facts when
/// writing the end-request signal (was 2 hold-leaf and 3 run-fact reads).
#[tokio::test]
async fn request_end_reuses_leaves_and_locked_run_facts() {
    let h = fixture().await;
    let run = h.start_graph("dur.sig", 1, b"{}").await;
    let command = end_command(&h, run, Duration::from_secs(600));

    let capture = crate::test_support::LogCapture::new();
    let _installed = capture.set_default();
    let answer = request_end(&h.pool, StatementLog::Info, None, None, &command)
        .await
        .expect("request_end succeeds");
    assert!(matches!(answer, EndRequestAnswer::Recorded { .. }));

    let count_stmt = |name: &str| {
        capture
            .events()
            .iter()
            .filter(|event| event.target == "perennial.sql")
            .filter(|event| event.field("statement") == Some(name))
            .count()
    };
    assert_eq!(
        count_stmt("workflow_reads_hold_leaf"),
        1,
        "request_end must hold leaves once (was 2)"
    );
    assert_eq!(
        count_stmt("signals_read_run_facts"),
        2,
        "request_end must read run facts twice (unlocked check + FOR UPDATE), not 3 times"
    );
}

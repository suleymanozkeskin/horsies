//! The typed decode: pure cases of every kind, the round trip of the ten
//! kinds through the feed with real registry reads, the production writers
//! (send, end, begin), a rolled back writer, and the proof that no input,
//! result or error value reaches the feed.

use std::collections::HashMap;

use chrono::{DateTime, TimeZone, Utc};
use uuid::Uuid;

use super::decode::{decode_event, needs_of, read_facts, DecodeFacts, EventDecodeError, NameCache};
use super::event::{
    ChildProcessIncident, CommandFacts, CommandIssuerFacts, DeclaredErrorCode, EndRequestReason,
    FeedEvent, FireRefusalCode, HeldCallDefinition, HeldCallRefused, InboxItemKind,
    IncidentExecutionMode, IncidentSuspects, RunOrigin, ScheduleFireRefused, SignalDelivery,
    SuspectGroup, TaskRunEndCause, TaskRunEvent, WorkflowRunEndCause, WorkflowRunEvent,
};
use super::held_call_refused::{
    definition_name_bytes, DEFINITION_NOT_NAMED, DEFINITION_NOT_READABLE,
    DEFINITION_NOT_REGISTERED, DEFINITION_TASK, DEFINITION_VERSIONED_WORKFLOW,
    DEFINITION_WORKFLOW_NAME, NO_ITEM,
};
use super::packed::PackedEvent;
use super::position::FeedPosition;
use super::reader::{
    read_feed, register_reader, Doorbell, FeedMaxLag, FeedPositionSaves, FeedRead, FeedReadContext,
    FeedReadRequest, FeedReaderName, FeedStart,
};
use super::sequencer::{sequence_until_idle, SequenceBatch};
use super::support::{
    event_of, feed_fixture, pending_groups, send_plain, sequenced_groups, write_group, PLAIN_TASK,
};
use crate::broker::core_rows::StatementLog;
use crate::broker::workflow_reads::WorkflowStepKind;
use perennial_core_model::catalog::{
    BuiltInCode, CancelCause, ChildProcessExitKind, DeadlineCause, QuarantineReason, RunEndKind,
    SeatEndCode, WakeUpEndCode, WorkflowFailureCause, WorkflowStateChangeCause,
};
use perennial_core_model::catalog::{DeployCode, InvalidCallCode};
use perennial_core_model::events::feed_codes::FeedEventKind;
use perennial_core_model::events::feed_codes::HookNotStartedCause;
use perennial_core_model::events::{
    HeldCallReasonNotice, HeldCallRefusalNotice, HeldCallRunNotice, HeldCallVerbNotice,
    RunRefNotice,
};

fn at() -> DateTime<Utc> {
    Utc.timestamp_micros(1_796_000_000_123_456)
        .single()
        .expect("a time")
}

fn run(n: u128) -> Uuid {
    Uuid::from_u128(0x0198_a1b2_c3d4_7e5f_8a6b_0000_0000_0000 + n)
}

fn event(kind: FeedEventKind, code: i16, detail: i16, number: i64) -> PackedEvent {
    PackedEvent {
        kind,
        subject: Some(run(1)),
        other: None,
        code,
        detail,
        number,
        at: at(),
        data: Vec::new(),
        reason: None,
    }
}

/// The trailer that every writer adds to the data of a kind 8 event.
fn trailer(step: Option<i32>, state_after: u8) -> Vec<u8> {
    let (present, step) = step.map_or((0, 0), |step| (1, step));
    [
        vec![present],
        step.to_be_bytes().to_vec(),
        vec![state_after],
    ]
    .concat()
}

/// A kind 8 event whose data is `body` and the trailer.
fn stored_event(code: i16, detail: i16, number: i64, body: Vec<u8>) -> PackedEvent {
    let mut stored = event(FeedEventKind::WorkflowRunEvent, code, detail, number);
    stored.data = [body, trailer(None, 0)].concat();
    stored
}

fn suspect_group() -> SuspectGroup {
    SuspectGroup::TaskRuns {
        name: "jobs.send_mail".to_owned(),
        count: 4,
        already_suspects: 1,
        runs: vec![run(5)],
    }
}

/// The data of a kind 9 event: worker, exit value, suspect count.
fn incident_data(worker: i32, exit_value: i32, suspect_count: i16) -> Vec<u8> {
    [
        worker.to_be_bytes().to_vec(),
        exit_value.to_be_bytes().to_vec(),
        suspect_count.to_be_bytes().to_vec(),
    ]
    .concat()
}

fn facts() -> DecodeFacts {
    DecodeFacts {
        task_names: HashMap::from([(11, "jobs.send_mail".to_owned())]),
        workflow_versions: HashMap::from([(21, ("billing".to_owned(), 3))]),
        schedule_names: HashMap::from([(31, "nightly".to_owned())]),
        error_codes: HashMap::from([
            (41, "TASK_TIMEOUT".to_owned()),
            (42, "OVER_QUOTA".to_owned()),
            (43, "CANCELLED_BY_RUN".to_owned()),
            (44, "DEADLINE_PASSED_BEFORE_ATTEMPT".to_owned()),
            (45, "NOT_A_CANCEL_CAUSE".to_owned()),
            (46, "TASK_CANCELLED".to_owned()),
            (47, "END_JOIN_NOT_MET".to_owned()),
        ]),
        signal_names: HashMap::from([(51, "approval".to_owned())]),
        incidents: HashMap::from([(61, vec![suspect_group()])]),
    }
}

fn decoded(event: &PackedEvent) -> FeedEvent {
    decode_event(event, &facts()).unwrap_or_else(|error| panic!("{event:?}: {error}"))
}

#[test]
fn a_task_run_sent_names_its_task_and_refuses_an_origin_missing_required_packed_bytes() {
    let mut sent = event(FeedEventKind::TaskRunSent, 4, 1, 11);
    sent.other = Some(run(2));
    assert!(matches!(
        decode_event(&sent, &facts()),
        Err(EventDecodeError::DataShape { bytes: 0, .. })
    ));
    sent.data = 2_i32.to_be_bytes().to_vec();
    assert_eq!(
        decoded(&sent),
        FeedEvent::TaskRun(TaskRunEvent::Sent {
            run: run(1),
            task_name: "jobs.send_mail".to_owned(),
            origin: RunOrigin::SentByRun {
                run: perennial_core_model::refusal::RunId::Workflow(
                    perennial_core_model::refusal::WorkflowRunId::new(run(2))
                ),
                step: Some(2),
            },
        })
    );
    let caller = decoded(&event(FeedEventKind::TaskRunSent, 1, 1, 11));
    assert!(matches!(
        caller,
        FeedEvent::TaskRun(TaskRunEvent::Sent {
            origin: RunOrigin::SentByCaller,
            ..
        })
    ));
    let mut hook_event = event(FeedEventKind::TaskRunSent, 6, 1, 11);
    hook_event.other = Some(run(3));
    let hook = decoded(&hook_event);
    assert!(matches!(
        hook,
        FeedEvent::TaskRun(TaskRunEvent::Sent {
            origin: RunOrigin::EndHookOf { step: None, .. },
            ..
        })
    ));
}

#[test]
fn a_task_run_end_gives_its_cause_by_the_end_kind_and_a_declared_error_is_its_code_only() {
    let cause_of = |code: i16, number: i64| match decoded(&event(
        FeedEventKind::TaskRunEnded,
        code,
        1,
        number,
    )) {
        FeedEvent::TaskRun(TaskRunEvent::Ended { cause, end, .. }) => (end, cause),
        other => panic!("not an end: {other:?}"),
    };
    assert_eq!(
        cause_of(1, 0),
        (RunEndKind::Completed, TaskRunEndCause::NoCause)
    );
    assert_eq!(
        cause_of(2, 41),
        (
            RunEndKind::Failed,
            TaskRunEndCause::BuiltIn(BuiltInCode::TaskTimeout)
        )
    );
    assert_eq!(
        cause_of(2, 42),
        (
            RunEndKind::Failed,
            TaskRunEndCause::DeclaredError(DeclaredErrorCode::of("OVER_QUOTA"))
        )
    );
    assert_eq!(
        cause_of(3, 43),
        (
            RunEndKind::Cancelled,
            TaskRunEndCause::Cancel(CancelCause::CancelledByRun)
        )
    );
    assert_eq!(
        cause_of(4, 44),
        (
            RunEndKind::DeadlinePassed,
            TaskRunEndCause::Deadline(DeadlineCause::DeadlinePassedBeforeAttempt)
        )
    );
}

#[test]
fn an_event_with_an_unknown_registry_id_or_a_code_outside_its_catalog_is_refused() {
    let unknown_task = event(FeedEventKind::TaskRunSent, 1, 1, 999);
    assert_eq!(
        decode_event(&unknown_task, &facts()),
        Err(EventDecodeError::NameNotRegistered {
            registry: "task name",
            id: 999
        })
    );
    let bad_cancel = event(FeedEventKind::TaskRunEnded, 3, 1, 45);
    assert!(matches!(
        decode_event(&bad_cancel, &facts()),
        Err(EventDecodeError::EndCodeNotInCatalog {
            end: RunEndKind::Cancelled,
            ..
        })
    ));
    let bad_origin = event(FeedEventKind::TaskRunSent, 9, 1, 11);
    assert!(matches!(
        decode_event(&bad_origin, &facts()),
        Err(EventDecodeError::CodeNotInCatalog {
            field: "task run origin",
            ..
        })
    ));
    let mut no_subject = event(FeedEventKind::TaskRunSent, 1, 1, 11);
    no_subject.subject = None;
    assert_eq!(
        decode_event(&no_subject, &facts()),
        Err(EventDecodeError::MissingSubject {
            kind: FeedEventKind::TaskRunSent
        })
    );
}

#[test]
fn a_wake_up_end_reads_its_data_and_an_exit_value_exists_exactly_with_an_exit_kind_that_has_one() {
    let mut wake = event(FeedEventKind::WakeUpEnded, 8, 1, 77);
    let began = 1_796_000_000_000_000_i64 - 946_684_800_000_000;
    wake.data = [
        began.to_be_bytes().to_vec(),
        7_i32.to_be_bytes().to_vec(),
        3_i32.to_be_bytes().to_vec(),
        (-9_i32).to_be_bytes().to_vec(),
    ]
    .concat();
    let FeedEvent::WorkflowRun(WorkflowRunEvent::WakeUpEnded { facts: end, .. }) = decoded(&wake)
    else {
        panic!("not a wake-up end");
    };
    assert_eq!(end.generation, 77);
    assert_eq!(end.worker_id, 7);
    assert_eq!(end.steps_recorded, 3);
    assert_eq!(
        end.ended_how,
        WakeUpEndCode::CrashedAloneInFreshChildProcess
    );
    assert_eq!(end.exit_kind, Some(ChildProcessExitKind::OsSignal));
    assert_eq!(end.exit_value, Some(-9));
    wake.detail = 0;
    let FeedEvent::WorkflowRun(WorkflowRunEvent::WakeUpEnded { facts: none, .. }) = decoded(&wake)
    else {
        panic!("not a wake-up end");
    };
    assert_eq!(none.exit_kind, None);
    assert_eq!(none.exit_value, None);
    wake.data.truncate(19);
    assert!(matches!(
        decode_event(&wake, &facts()),
        Err(EventDecodeError::DataShape { bytes: 19, .. })
    ));
}

#[test]
fn a_signal_without_packed_signal_name_id_is_refused() {
    assert!(matches!(
        decode_event(&event(FeedEventKind::SignalReceived, 2, 0, 5), &facts()),
        Err(EventDecodeError::DataShape { bytes: 0, .. })
    ));
    let mut request = event(FeedEventKind::SignalReceived, 1, 0, 6);
    request.data = 52_i32.to_be_bytes().to_vec();
    request.reason = Some("wind down".to_owned());
    assert!(matches!(
        decode_event(&request, &layout_facts()),
        Err(EventDecodeError::DataShape { bytes: 4, .. })
    ));
}

#[test]
fn the_stored_workflow_run_events_decode_by_their_event_kind() {
    let mut state = event(FeedEventKind::WorkflowRunEvent, 1, 1, 100);
    let command_id = run(7);
    state.data = [command_id.as_bytes().to_vec(), trailer(None, 2)].concat();
    state.reason = Some("operator pause".to_owned());
    assert_eq!(
        decoded(&state),
        FeedEvent::WorkflowRun(WorkflowRunEvent::StateChanged {
            run: run(1),
            event_seq: 100,
            cause: WorkflowStateChangeCause::PausedByOperator,
            state: perennial_core_model::catalog::WorkflowRunStateCode::Paused,
            command: Some(CommandFacts {
                command_id,
                issued_by: CommandIssuerFacts::Operator
            }),
            reason: Some("operator pause".to_owned()),
        })
    );
    let quarantined = decoded(&stored_event(2, 2, 101, Vec::new()));
    assert!(matches!(
        quarantined,
        FeedEvent::WorkflowRun(WorkflowRunEvent::Quarantined {
            quarantine_seq: 101,
            reason: QuarantineReason::JournalMismatch,
            ..
        })
    ));
    let duplicate = decoded(&stored_event(5, 3, 102, Vec::new()));
    assert!(matches!(
        duplicate,
        FeedEvent::WorkflowRun(WorkflowRunEvent::DuplicateInboxItemDropped {
            item_kind: InboxItemKind::ChildEnded,
            ..
        })
    ));
    let hook = stored_event(10, 2, 103, 2_i16.to_be_bytes().to_vec());
    assert!(matches!(
        decoded(&hook),
        FeedEvent::WorkflowRun(WorkflowRunEvent::EndHookNotStarted {
            hook: 2,
            cause: HookNotStartedCause::RunLimitFull,
            ..
        })
    ));
    let mut consumed = event(FeedEventKind::WorkflowRunEvent, 11, 0, 104);
    consumed.data = [
        51_i32.to_be_bytes().to_vec(),
        vec![0; 16],
        9_i64.to_be_bytes().to_vec(),
        trailer(Some(1), 0),
    ]
    .concat();
    assert!(matches!(
        decoded(&consumed),
        FeedEvent::WorkflowRun(WorkflowRunEvent::SignalConsumed {
            signal: ref name,
            signal_seq: 9,
            step: 1,
            ..
        }) if name == "approval"
    ));
}

/// A signal that no wait consumed at the run's end names its signal in the
/// needs of the window, so the event decodes with the name.
#[test]
fn the_unconsumed_signal_event_needs_its_signal_name_and_decodes_with_it() {
    let unconsumed = stored_event(4, 0, 105, 51_i32.to_be_bytes().to_vec());
    assert_eq!(
        needs_of([&unconsumed]).signal_name_ids(),
        &std::collections::BTreeSet::from([51])
    );
    assert!(matches!(
        decoded(&unconsumed),
        FeedEvent::WorkflowRun(WorkflowRunEvent::SignalNotConsumedAtEnd {
            event_seq: 105,
            signal: ref name,
            ..
        }) if name == "approval"
    ));
}

#[test]
fn an_incident_packs_its_facts_and_its_row_gives_its_suspects_and_a_swept_row_is_dropped_by_retention(
) {
    let mut incident = event(FeedEventKind::ChildProcessIncident, 2, 1, 61);
    incident.data = incident_data(9, 137, 4);
    assert_eq!(
        decoded(&incident),
        FeedEvent::ChildProcessIncident(ChildProcessIncident {
            incident_id: 61,
            at: at(),
            execution_mode: IncidentExecutionMode::SharedAsync,
            exit_kind: ChildProcessExitKind::OsSignal,
            worker_id: 9,
            exit_value: Some(137),
            suspect_count: 4,
            suspects: IncidentSuspects::Groups(vec![suspect_group()]),
        })
    );
    let mut swept = event(FeedEventKind::ChildProcessIncident, 3, 4, 62);
    swept.data = incident_data(9, 0, 4);
    assert_eq!(
        decoded(&swept),
        FeedEvent::ChildProcessIncident(ChildProcessIncident {
            incident_id: 62,
            at: at(),
            execution_mode: IncidentExecutionMode::SharedThread,
            exit_kind: ChildProcessExitKind::ProtocolViolation,
            worker_id: 9,
            exit_value: None,
            suspect_count: 4,
            suspects: IncidentSuspects::DroppedByRetention,
        }),
        "every scalar fact is packed; only the suspect list is swept"
    );
}

/// The refused fire of the feed and the refused entry of a schedule's fire
/// history are one fact with the same fields: a text field on either would
/// fail to compile here.
#[test]
fn a_refused_fire_has_no_detail_text_in_the_feed_or_in_the_fire_history() {
    let in_feed = ScheduleFireRefused {
        schedule: "nightly".to_owned(),
        fire_time: at(),
        code: FireRefusalCode::RunLimitFull,
        refused_at: at(),
        skipped_before: 0,
    };
    let ScheduleFireRefused {
        schedule: _,
        fire_time: _,
        code: _,
        refused_at: _,
        skipped_before: _,
    } = in_feed;
    let in_history = crate::broker::schedules::ScheduleFireEntryKind::Refused {
        cause: perennial_core_model::events::feed_codes::ScheduleRefusalCause::RunLimitFull,
        refused_at: at(),
        skipped_before: 0,
    };
    let crate::broker::schedules::ScheduleFireEntryKind::Refused {
        cause: _,
        refused_at: _,
        skipped_before: _,
    } = in_history
    else {
        panic!("the entry is a refusal");
    };
}

#[test]
fn a_refused_fire_reads_its_schedule_cause_and_skipped_count() {
    let mut refused = event(FeedEventKind::ScheduleFireRefused, 2, 0, 31);
    refused.subject = None;
    refused.data = [
        (1_796_000_001_000_000_i64 - 946_684_800_000_000)
            .to_be_bytes()
            .to_vec(),
        5_i32.to_be_bytes().to_vec(),
    ]
    .concat();
    let FeedEvent::ScheduleFireRefused(fire) = decoded(&refused) else {
        panic!("not a refused fire");
    };
    assert_eq!(fire.schedule, "nightly");
    assert_eq!(fire.code, FireRefusalCode::RunLimitFull);
    assert_eq!(fire.skipped_before, 5);
    assert_eq!(fire.fire_time, at());
}

/// A refused held call of the command kind `code` with the refusal tag `detail`,
/// the item `number` and the data `data`.
fn refused_call(code: i16, detail: i16, number: i64, data: Vec<u8>) -> PackedEvent {
    let mut refused = event(FeedEventKind::HeldCallRefused, code, detail, number);
    refused.other = Some(run(1));
    refused.data = data;
    refused
}

fn decoded_call(refused: &PackedEvent) -> HeldCallRefused {
    match decoded(refused) {
        FeedEvent::HeldCallRefused(call) => call,
        other @ (FeedEvent::TaskRun(_)
        | FeedEvent::WorkflowRun(_)
        | FeedEvent::ChildProcessIncident(_)
        | FeedEvent::ScheduleFireRefused(_)
        | FeedEvent::TaskPlacementChanged(_)) => panic!("not a refused held call: {other:?}"),
    }
}

#[test]
fn a_refused_held_call_names_its_definition_or_why_it_has_none() {
    let by_id = |tag: u8, id: i32| [vec![tag], id.to_be_bytes().to_vec()].concat();
    let named = "ghost".to_owned();
    for (data, definition) in [
        (
            by_id(DEFINITION_TASK, 11),
            HeldCallDefinition::Task {
                name: "jobs.send_mail".to_owned(),
            },
        ),
        (
            by_id(DEFINITION_VERSIONED_WORKFLOW, 21),
            HeldCallDefinition::Workflow {
                name: "billing".to_owned(),
                version: 3,
            },
        ),
        (
            definition_name_bytes(DEFINITION_NOT_REGISTERED, "ghost"),
            HeldCallDefinition::NotRegistered {
                name: named.clone(),
            },
        ),
        (
            definition_name_bytes(DEFINITION_WORKFLOW_NAME, "ghost"),
            HeldCallDefinition::WorkflowOfAnyVersion { name: named },
        ),
        (vec![DEFINITION_NOT_NAMED], HeldCallDefinition::NotNamed),
        (
            vec![DEFINITION_NOT_READABLE],
            HeldCallDefinition::NotReadable,
        ),
    ] {
        let call = decoded_call(&refused_call(3, 2, NO_ITEM, data));
        assert_eq!(call.definition, definition);
        assert_eq!(call.call, run(1));
        assert_eq!(call.refused_at, at());
    }
}

#[test]
fn a_refused_held_call_reads_its_verb_its_run_and_its_batch_item() {
    let task = HeldCallRunNotice::Run {
        run: RunRefNotice::Task { id: run(1) },
    };
    let workflow = HeldCallRunNotice::Run {
        run: RunRefNotice::Workflow { id: run(1) },
    };
    for (code, verb, found) in [
        (1, HeldCallVerbNotice::Start, workflow),
        (2, HeldCallVerbNotice::Signal, workflow),
        (3, HeldCallVerbNotice::Send, task),
        (4, HeldCallVerbNotice::Rerun, task),
        (5, HeldCallVerbNotice::SignalOrStart, workflow),
        (
            6,
            HeldCallVerbNotice::StartBatch,
            HeldCallRunNotice::RunsOfBatch,
        ),
        (
            7,
            HeldCallVerbNotice::SendBatch,
            HeldCallRunNotice::RunsOfBatch,
        ),
        (8, HeldCallVerbNotice::Rerun, workflow),
    ] {
        let call = decoded_call(&refused_call(code, 2, 4, vec![DEFINITION_NOT_NAMED]));
        assert_eq!((call.verb, call.run), (verb, found), "the kind {code}");
        assert_eq!(call.item, Some(4));
    }
    let mut unread = refused_call(2, 7, NO_ITEM, vec![DEFINITION_NOT_READABLE]);
    unread.other = None;
    let unread = decoded_call(&unread);
    assert_eq!(unread.run, HeldCallRunNotice::NotReadable);
    assert_eq!(unread.item, None);
}

#[test]
fn a_refused_held_call_reads_the_code_of_every_stored_refusal_and_refuses_an_unknown_one() {
    use HeldCallReasonNotice as Reason;
    let refusal_of = |tag: i16, text: &str| {
        let data = [vec![DEFINITION_NOT_NAMED], text.as_bytes().to_vec()].concat();
        decode_event(&refused_call(3, tag, NO_ITEM, data), &facts()).map(|event| match event {
            FeedEvent::HeldCallRefused(call) => call.refusal,
            other @ (FeedEvent::TaskRun(_)
            | FeedEvent::WorkflowRun(_)
            | FeedEvent::ChildProcessIncident(_)
            | FeedEvent::ScheduleFireRefused(_)
            | FeedEvent::TaskPlacementChanged(_)) => panic!("not a refused held call: {other:?}"),
        })
    };
    for (tag, text, code) in [
        (1, "", Reason::KeyConflict),
        (2, "", Reason::RunLimitFull),
        (3, "", Reason::IdRangeClosed),
        (4, "", Reason::RunIdTaken),
        (7, "", Reason::CallNotReadable),
        (8, "", Reason::RerunRefusedSourceCompleted),
        (9, "", Reason::RerunRefusedSourceNotEnded),
        (10, "", Reason::RunNotFound),
        (11, "", Reason::RunDroppedByRetention),
        (12, "", Reason::ValueErased),
        (13, "", Reason::KeyConflict),
        (14, "", Reason::RunIdTaken),
        (15, "", Reason::RunNotFoundMayStillCommit),
        (16, "", Reason::RunOfAnotherDefinition),
        (17, "RUN_ALREADY_ENDED", Reason::RunAlreadyEnded),
        (
            17,
            "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
            Reason::KeyRunEndedKeyKeptForever,
        ),
        (18, "", Reason::RerunSourceIsChild),
        (19, "", Reason::RunDroppedOutsideRetention),
    ] {
        assert_eq!(
            refusal_of(tag, text),
            Ok(HeldCallRefusalNotice::Reason { code }),
            "the tag {tag}"
        );
    }
    assert_eq!(
        refusal_of(5, "TASK_NOT_REGISTERED"),
        Ok(HeldCallRefusalNotice::Deploy {
            code: DeployCode::TaskNotRegistered
        })
    );
    assert_eq!(
        refusal_of(6, "INPUT_REFUSED"),
        Ok(HeldCallRefusalNotice::InvalidCall {
            code: InvalidCallCode::InputRefused
        })
    );
    for (tag, text) in [(20, ""), (5, "NO_SUCH_CODE"), (6, ""), (17, "")] {
        assert!(
            matches!(
                refusal_of(tag, text),
                Err(EventDecodeError::CodeNotInCatalog { .. })
            ),
            "the tag {tag} with the text {text:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// Through the feed, with real registry reads
// ---------------------------------------------------------------------------

async fn read_all(
    fx: &crate::test_support::task_send_fixture::TaskSendFixture,
    reader: &str,
) -> Vec<(FeedPosition, PackedEvent)> {
    let name = FeedReaderName::parse(reader).expect("a name");
    let _registered = register_reader(
        &fx.core,
        StatementLog::Off,
        &name,
        FeedStart::After(FeedPosition::BEFORE_THE_FIRST),
        FeedMaxLag::new(std::time::Duration::from_secs(3_600)).expect("a lag"),
    )
    .await
    .expect("register");
    let saves = FeedPositionSaves::of_design();
    let context = FeedReadContext {
        pool: &fx.core,
        log: StatementLog::Off,
        saves: &saves,
        doorbell: Doorbell::PollOnly,
    };
    let mut after = FeedPosition::BEFORE_THE_FIRST;
    let mut out = Vec::new();
    loop {
        let request = FeedReadRequest {
            name: &name,
            after,
            max_wait: std::time::Duration::ZERO,
            good_reads: crate::broker::good_reads::GoodReads::default(),
        };
        match read_feed(&context, &request).await.expect("read") {
            FeedRead::Window {
                events,
                last_position,
            } => {
                out.extend(events.into_iter().map(|item| (item.position, item.event)));
                after = last_position;
            }
            FeedRead::Empty { .. } => return out,
        }
    }
}

async fn sequence_all(fx: &crate::test_support::task_send_fixture::TaskSendFixture) {
    let _idle = sequence_until_idle(&fx.core, StatementLog::Off, SequenceBatch::DESIGN, None)
        .await
        .expect("sequence");
}

#[tokio::test]
async fn a_send_and_an_end_reach_the_feed_as_typed_events_and_a_begin_writes_none() {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    let begun_run = send_plain(&fx, "begun").await;
    sequence_all(&fx).await;
    observer
        .execute(
            "UPDATE perennial.perennial_attempt_queue SET state = 3, worker_id = $2, \
             claim_generation = nextval('perennial.perennial_claim_generation'), \
             claimed_at = perennial.perennial_now(), begun_at = perennial.perennial_now(), \
             lease_until = perennial.perennial_now() + interval '60 seconds', claims = 1 \
             WHERE task_run_id = $1 AND state = 1",
            &[&begun_run, &fx.ids.worker_id],
        )
        .await
        .expect("begin the attempt");
    assert_eq!(
        pending_groups(&observer).await,
        0,
        "a begin writes no feed group"
    );
    let ended_run = send_plain(&fx, "ended").await;
    let _ended_at = fx
        .end_task_run_completed(ended_run, fx.period_14d_class)
        .await;
    sequence_all(&fx).await;
    let all = read_all(&fx, "send-and-end").await;
    let kinds: Vec<FeedEventKind> = all.iter().map(|(_, event)| event.kind).collect();
    assert_eq!(
        kinds,
        vec![
            FeedEventKind::TaskRunSent,
            FeedEventKind::TaskRunSent,
            FeedEventKind::TaskRunEnded
        ]
    );
    let needs = needs_of(all.iter().map(|(_, event)| event));
    let cache = NameCache::default();
    let read = read_facts(&fx.core, StatementLog::Off, &cache, &needs)
        .await
        .expect("facts");
    let typed: Vec<FeedEvent> = all
        .iter()
        .map(|(_, event)| decode_event(event, &read).expect("decode"))
        .collect();
    assert_eq!(
        typed[1..],
        [
            FeedEvent::TaskRun(TaskRunEvent::Sent {
                run: ended_run,
                task_name: PLAIN_TASK.to_owned(),
                origin: RunOrigin::SentByCaller,
            }),
            FeedEvent::TaskRun(TaskRunEvent::Ended {
                run: ended_run,
                end: RunEndKind::Completed,
                cause: TaskRunEndCause::NoCause,
            }),
        ]
    );
}

#[tokio::test]
async fn a_writer_that_rolls_back_emits_no_event() {
    let fx = feed_fixture().await;
    let mut writer = crate::test_support::connect(fx.pool.url()).await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    let tx = writer.transaction().await.expect("begin");
    write_group(
        &tx,
        &[event_of(
            FeedEventKind::TaskRunSent,
            Uuid::new_v4(),
            Utc::now(),
        )],
    )
    .await;
    tx.rollback().await.expect("rollback");
    assert_eq!(pending_groups(&observer).await, 0);
    sequence_all(&fx).await;
    assert!(sequenced_groups(&observer).await.is_empty());
}

#[tokio::test]
async fn the_nine_kinds_round_trip_through_pending_sequenced_read_and_typed_decode() {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    seed_registries(&observer, &fx).await;
    let events = nine_kinds(&fx).await;
    let mut writer = crate::test_support::connect(fx.pool.url()).await;
    let tx = writer.transaction().await.expect("begin");
    for event in &events {
        write_group(&tx, std::slice::from_ref(event)).await;
    }
    tx.commit().await.expect("commit");
    sequence_all(&fx).await;
    let read = read_all(&fx, "ten-kinds").await;
    assert_eq!(read.len(), 9);
    let positions: Vec<i64> = read.iter().map(|(position, _)| position.group()).collect();
    assert_eq!(
        positions,
        (1..=9).collect::<Vec<i64>>(),
        "one group each, dense, contiguous"
    );
    let packed: Vec<PackedEvent> = read.into_iter().map(|(_, event)| event).collect();
    assert_eq!(
        packed, events,
        "the packed events are what the writer wrote"
    );
    let needs = needs_of(&packed);
    let facts = read_facts(&fx.core, StatementLog::Off, &NameCache::default(), &needs)
        .await
        .expect("facts");
    for event in &packed {
        let typed =
            decode_event(event, &facts).unwrap_or_else(|error| panic!("{event:?}: {error}"));
        let family_ok = matches!(
            (event.kind, &typed),
            (
                FeedEventKind::TaskRunSent
                    | FeedEventKind::TaskRunEnded
                    | FeedEventKind::AttemptSuperseded,
                FeedEvent::TaskRun(_),
            ) | (
                FeedEventKind::WorkflowRunStarted
                    | FeedEventKind::SignalReceived
                    | FeedEventKind::WakeUpEnded
                    | FeedEventKind::WorkflowRunEvent,
                FeedEvent::WorkflowRun(_),
            ) | (
                FeedEventKind::ChildProcessIncident,
                FeedEvent::ChildProcessIncident(_)
            ) | (
                FeedEventKind::ScheduleFireRefused,
                FeedEvent::ScheduleFireRefused(_)
            ) | (
                FeedEventKind::HeldCallRefused,
                FeedEvent::HeldCallRefused(_)
            )
        );
        assert!(family_ok, "{:?} decoded to {typed:?}", event.kind);
    }
}

#[tokio::test]
async fn no_input_result_or_error_value_reaches_the_feed() {
    let fx = feed_fixture().await;
    let observer = crate::test_support::connect(fx.pool.url()).await;
    let marker = "SECRET-PAYLOAD-4711";
    let task_run = send_plain(&fx, marker).await;
    let _ended_at = fx
        .end_task_run_completed(task_run, fx.period_14d_class)
        .await;
    sequence_all(&fx).await;
    let rows = observer
        .query(
            "SELECT events FROM perennial.perennial_feed_events ORDER BY position",
            &[],
        )
        .await
        .expect("read the feed rows");
    assert!(!rows.is_empty());
    let mut longest_reason = 0;
    for row in rows {
        let bytes: Vec<u8> = row.get(0);
        assert!(
            !bytes
                .windows(marker.len())
                .any(|window| window == marker.as_bytes()),
            "the input marker is in a feed row"
        );
    }
    for (_, event) in read_all(&fx, "payload-scan").await {
        longest_reason = longest_reason.max(event.reason.as_deref().map_or(0, str::len));
        assert!(
            event.data.len() <= 1_024,
            "a data element is at most 1,024 bytes"
        );
    }
    assert!(longest_reason <= 1_024, "the reason is at most 1,024 bytes");
}

async fn seed_registries(
    client: &tokio_postgres::Client,
    fx: &crate::test_support::task_send_fixture::TaskSendFixture,
) {
    let queue = fx.ids.queues["default"];
    let wf_class: i16 = client
        .query_one(
            "INSERT INTO perennial.perennial_retention_classes (retention_class_id, family, kind, period_days, leaf_days) \
             VALUES (90, 2, 1, 14, 1) RETURNING retention_class_id",
            &[],
        )
        .await
        .expect("seed workflow retention class")
        .get(0);
    client
        .batch_execute(&format!(
            "INSERT INTO perennial.perennial_workflows (workflow_id, form, name) VALUES (9001, 1, 'billing'); \
             INSERT INTO perennial.perennial_workflow_versions (workflow_version_id, workflow_id, \
                 wake_up_queue_id, wake_up_priority, version, execution_mode, run_deadline_kind, \
                 registered_at, retention_class_id) \
                 VALUES (9021, 9001, {queue}, 50, 3, 1, 2, perennial.perennial_now(), {wf_class}); \
             INSERT INTO perennial.perennial_signal_names \
                 (signal_name_id, workflow_id, buffer_limit, match_key_rule, name) \
                 VALUES (9051, 9001, 8, 1, 'approval'); \
             INSERT INTO perennial.perennial_schedule_names (schedule_name_id, name) VALUES (9031, 'nightly'); \
             INSERT INTO perennial.perennial_error_codes (error_code_id, code) VALUES (9042, 'OVER_QUOTA'); \
             INSERT INTO perennial.perennial_child_process_incidents \
                 (incident_id, at, worker_id, exit_value, execution_mode, exit_kind, suspect_count, suspects) \
                 VALUES (9061, now(), {worker}, 137, 2, 1, 4, convert_to( \
                     '{{\"groups\":[{{\"task_name_id\":1,\"task_name\":\"jobs.send_mail\",\"count\":4,\"already_suspects\":1,\"task_run_ids\":[],\"omitted_ids\":0}}]}}', \
                     'UTF8'))",
            worker = fx.ids.worker_id
        ))
        .await
        .expect("seed the registries");
}

async fn nine_kinds(
    fx: &crate::test_support::task_send_fixture::TaskSendFixture,
) -> Vec<PackedEvent> {
    let task_name_id = i64::from(fx.ids.task_names[PLAIN_TASK]);
    let mut sent = event(FeedEventKind::TaskRunSent, 1, 1, task_name_id);
    sent.other = None;
    let ended = event(FeedEventKind::TaskRunEnded, 2, 1, 9042);
    let mut superseded = event(FeedEventKind::AttemptSuperseded, 8, 1, 2);
    superseded.data = 9042_i32.to_be_bytes().to_vec();
    let started = event(FeedEventKind::WorkflowRunStarted, 1, 1, 9021);
    let mut received = event(FeedEventKind::SignalReceived, 1, 0, 3);
    received.data = 9051_i32.to_be_bytes().to_vec();
    let mut wake = event(FeedEventKind::WakeUpEnded, 1, 0, 1);
    wake.data = [
        0_i64.to_be_bytes().to_vec(),
        1_i32.to_be_bytes().to_vec(),
        2_i32.to_be_bytes().to_vec(),
        0_i32.to_be_bytes().to_vec(),
    ]
    .concat();
    let mut stored = event(FeedEventKind::WorkflowRunEvent, 1, 1, 7);
    stored.data = trailer(None, 2);
    stored.reason = Some("operator pause".to_owned());
    let mut incident = event(FeedEventKind::ChildProcessIncident, 2, 1, 9061);
    incident.subject = None;
    incident.data = incident_data(fx.ids.worker_id, 137, 4);
    let mut refused = event(FeedEventKind::ScheduleFireRefused, 2, 0, 9031);
    refused.subject = None;
    refused.data = [0_i64.to_be_bytes().to_vec(), 1_i32.to_be_bytes().to_vec()].concat();
    vec![
        sent, ended, superseded, started, received, wake, stored, incident, refused,
    ]
}

// ---------------------------------------------------------------------------
// The frozen data layouts
// ---------------------------------------------------------------------------

fn stored_micros(unix_micros: i64) -> [u8; 8] {
    (unix_micros - 946_684_800_000_000).to_be_bytes()
}

fn layout_facts() -> DecodeFacts {
    let mut facts = facts();
    facts.signal_names.insert(
        52,
        perennial_core_model::core::declarations::RESERVED_END_REQUEST_SIGNAL.to_owned(),
    );
    facts
}

#[test]
fn the_data_of_a_sent_event_gives_the_step_the_rerun_source_and_the_fire_of_its_origin() {
    let mut step = event(FeedEventKind::TaskRunSent, 4, 1, 11);
    step.other = Some(run(2));
    step.data = 6_i32.to_be_bytes().to_vec();
    assert!(matches!(
        decoded(&step),
        FeedEvent::TaskRun(TaskRunEvent::Sent {
            origin: RunOrigin::SentByRun { step: Some(6), .. },
            ..
        })
    ));
    let mut rerun = event(FeedEventKind::TaskRunSent, 3, 1, 11);
    rerun.data = run(9).as_bytes().to_vec();
    assert!(matches!(
        decoded(&rerun),
        FeedEvent::TaskRun(TaskRunEvent::Sent {
            origin: RunOrigin::RerunOf { source },
            ..
        }) if source == perennial_core_model::refusal::RunId::Task(perennial_core_model::refusal::TaskRunId::new(run(9)))
    ));
    let mut from_task = event(FeedEventKind::TaskRunSent, 8, 1, 11);
    from_task.other = Some(run(12));
    assert_eq!(
        decoded(&from_task),
        FeedEvent::TaskRun(TaskRunEvent::Sent {
            run: run(1),
            task_name: "jobs.send_mail".to_owned(),
            origin: RunOrigin::SentByRun {
                run: perennial_core_model::refusal::RunId::Task(
                    perennial_core_model::refusal::TaskRunId::new(run(12))
                ),
                step: None,
            },
        })
    );
    let mut wf_from_task = event(FeedEventKind::WorkflowRunStarted, 7, 1, 21);
    wf_from_task.other = Some(run(13));
    assert_eq!(
        decoded(&wf_from_task),
        FeedEvent::WorkflowRun(WorkflowRunEvent::Started {
            run: run(1),
            workflow_name: "billing".to_owned(),
            workflow_version: 3,
            origin: RunOrigin::SentByRun {
                run: perennial_core_model::refusal::RunId::Task(
                    perennial_core_model::refusal::TaskRunId::new(run(13))
                ),
                step: None,
            },
        })
    );
    let mut fire = event(FeedEventKind::TaskRunSent, 2, 1, 11);
    fire.data = [
        31_i32.to_be_bytes().to_vec(),
        stored_micros(1_796_000_000_000_000).to_vec(),
    ]
    .concat();
    let FeedEvent::TaskRun(TaskRunEvent::Sent { origin, .. }) = decoded(&fire) else {
        panic!("not a sent event");
    };
    assert_eq!(
        origin,
        RunOrigin::ScheduledFire {
            schedule: "nightly".to_owned(),
            fire_time: Utc
                .timestamp_micros(1_796_000_000_000_000)
                .single()
                .expect("a time"),
        }
    );
}

#[test]
fn an_attempt_superseded_names_its_failure_code_from_its_data() {
    let mut superseded = event(FeedEventKind::AttemptSuperseded, 8, 1, 2);
    superseded.data = 41_i32.to_be_bytes().to_vec();
    assert!(matches!(
        decoded(&superseded),
        FeedEvent::TaskRun(TaskRunEvent::AttemptSuperseded {
            code: super::event::AttemptFailureCode::BuiltIn(BuiltInCode::TaskTimeout),
            ..
        })
    ));
    superseded.data = 42_i32.to_be_bytes().to_vec();
    assert!(matches!(
        decoded(&superseded),
        FeedEvent::TaskRun(TaskRunEvent::AttemptSuperseded {
            code: super::event::AttemptFailureCode::DeclaredError(_),
            ..
        })
    ));
}

#[test]
fn a_signal_names_itself_in_its_data_and_the_end_request_is_the_reserved_name() {
    let mut accepted = event(FeedEventKind::SignalReceived, 1, 0, 5);
    accepted.data = 51_i32.to_be_bytes().to_vec();
    assert!(matches!(
        decode_event(&accepted, &layout_facts()),
        Ok(FeedEvent::WorkflowRun(WorkflowRunEvent::SignalAccepted {
            signal: ref name,
            ..
        })) if name == "approval"
    ));
    let mut request = event(FeedEventKind::SignalReceived, 1, 0, 6);
    request.data = [
        52_i32.to_be_bytes().to_vec(),
        stored_micros(1_796_000_100_000_000).to_vec(),
    ]
    .concat();
    request.reason = Some("wind down".to_owned());
    assert!(matches!(
        decode_event(&request, &layout_facts()),
        Ok(FeedEvent::WorkflowRun(WorkflowRunEvent::EndRequested {
            window_ends_at: _,
            reason: EndRequestReason::Given(ref reason),
            ..
        })) if reason == "wind down"
    ));
    // The writer of an end request always stores its operator reason: an event
    // without one is refused, and its reason is not read as an empty text.
    request.reason = None;
    assert!(matches!(
        decode_event(&request, &layout_facts()),
        Err(EventDecodeError::MissingReason { .. })
    ));
}

#[test]
fn an_incident_with_no_packed_data_is_refused_and_never_read_from_its_row() {
    let mut incident = event(FeedEventKind::ChildProcessIncident, 2, 1, 61);
    assert!(matches!(
        decode_event(&incident, &facts()),
        Err(EventDecodeError::DataShape { bytes: 0, .. })
    ));
    incident.data = incident_data(5, 9, 3);
    incident.data.pop();
    assert!(matches!(
        decode_event(&incident, &facts()),
        Err(EventDecodeError::DataShape { bytes: 9, .. })
    ));
}

#[test]
fn a_workflow_run_event_trailer_gives_the_step_and_the_state_after_and_data_shorter_than_it_is_refused(
) {
    let mut state = event(FeedEventKind::WorkflowRunEvent, 1, 1, 100);
    state.data = vec![1, 0, 0, 0, 7, 2];
    assert!(matches!(
        decoded(&state),
        FeedEvent::WorkflowRun(WorkflowRunEvent::StateChanged {
            state: perennial_core_model::catalog::WorkflowRunStateCode::Paused,
            command: None,
            ..
        })
    ));
    let mut command = event(FeedEventKind::WorkflowRunEvent, 1, 1, 101);
    command.data = [run(7).as_bytes().to_vec(), vec![0, 0, 0, 0, 0, 1]].concat();
    assert!(matches!(
        decoded(&command),
        FeedEvent::WorkflowRun(WorkflowRunEvent::StateChanged {
            state: perennial_core_model::catalog::WorkflowRunStateCode::Active,
            command: Some(_),
            ..
        })
    ));
    let mut released = event(FeedEventKind::WorkflowRunEvent, 6, 0, 102);
    released.data = [run(8).as_bytes().to_vec(), vec![1, 0, 0, 0, 3, 0]].concat();
    assert!(matches!(
        decoded(&released),
        FeedEvent::WorkflowRun(WorkflowRunEvent::ChildStepKeptRunning {
            step: 3,
            child: _,
            ..
        })
    ));
    let mut short = event(FeedEventKind::WorkflowRunEvent, 1, 1, 103);
    short.data = vec![1, 2, 3];
    assert!(matches!(
        decode_event(&short, &facts()),
        Err(EventDecodeError::DataShape { bytes: 3, .. })
    ));
}

/// A kind 8 state change of `cause` with the body `body` and the stored
/// state `state_after` after it.
fn state_change(cause: WorkflowStateChangeCause, body: Vec<u8>, state_after: u8) -> PackedEvent {
    let mut change = event(FeedEventKind::WorkflowRunEvent, 1, cause.to_db_code(), 200);
    change.data = [body, trailer(None, state_after)].concat();
    change
}

#[test]
fn the_causes_of_a_quarantine_lifted_by_a_cancel_decode_as_state_changes_into_ending_with_their_issuer(
) {
    let command_id = run(7);
    let operator = state_change(
        WorkflowStateChangeCause::QuarantineLiftedByOperatorCancel,
        command_id.as_bytes().to_vec(),
        4,
    );
    assert_eq!(operator.detail, 24);
    assert_eq!(
        decoded(&operator),
        FeedEvent::WorkflowRun(WorkflowRunEvent::StateChanged {
            run: run(1),
            event_seq: 200,
            cause: WorkflowStateChangeCause::QuarantineLiftedByOperatorCancel,
            state: perennial_core_model::catalog::WorkflowRunStateCode::Ending,
            command: Some(CommandFacts {
                command_id,
                issued_by: CommandIssuerFacts::Operator
            }),
            reason: None,
        })
    );
    let by_run = [
        command_id.as_bytes().to_vec(),
        run(8).as_bytes().to_vec(),
        4_i32.to_be_bytes().to_vec(),
    ]
    .concat();
    let from_a_run = state_change(
        WorkflowStateChangeCause::QuarantineLiftedByRunCancel,
        by_run,
        4,
    );
    assert_eq!(from_a_run.detail, 25);
    assert_eq!(
        decoded(&from_a_run),
        FeedEvent::WorkflowRun(WorkflowRunEvent::StateChanged {
            run: run(1),
            event_seq: 200,
            cause: WorkflowStateChangeCause::QuarantineLiftedByRunCancel,
            state: perennial_core_model::catalog::WorkflowRunStateCode::Ending,
            command: Some(CommandFacts {
                command_id,
                issued_by: CommandIssuerFacts::DurableRun {
                    workflow_run: run(8),
                    step: 4
                }
            }),
            reason: None,
        })
    );
}

#[test]
fn a_state_change_into_a_terminal_state_is_the_end_of_the_run_with_its_end_kind_and_cause() {
    let completed = state_change(WorkflowStateChangeCause::EndingByReturn, Vec::new(), 7);
    assert_eq!(
        decoded(&completed),
        FeedEvent::WorkflowRun(WorkflowRunEvent::Ended {
            run: run(1),
            event_seq: 200,
            end: RunEndKind::Completed,
            cause: WorkflowRunEndCause::NoCause,
            command: None,
            reason: None,
        })
    );
    let operator_failed = state_change(
        WorkflowStateChangeCause::EndingByOperatorFail,
        Vec::new(),
        8,
    );
    assert!(matches!(
        decoded(&operator_failed),
        FeedEvent::WorkflowRun(WorkflowRunEvent::Ended {
            end: RunEndKind::Failed,
            cause: WorkflowRunEndCause::WorkflowFailure(WorkflowFailureCause::FailedByOperator),
            ..
        })
    ));
    let mut cancelled = state_change(
        WorkflowStateChangeCause::EndingByOperatorCancel,
        run(7).as_bytes().to_vec(),
        9,
    );
    cancelled.reason = Some("customer asked".to_owned());
    assert!(matches!(
        decoded(&cancelled),
        FeedEvent::WorkflowRun(WorkflowRunEvent::Ended {
            end: RunEndKind::Cancelled,
            cause: WorkflowRunEndCause::Cancel(CancelCause::CancelledByOperator),
            command: Some(CommandFacts {
                issued_by: CommandIssuerFacts::Operator,
                ..
            }),
            reason: Some(_),
            ..
        })
    ));
    let expired = state_change(WorkflowStateChangeCause::EndingByDeadline, Vec::new(), 10);
    assert!(matches!(
        decoded(&expired),
        FeedEvent::WorkflowRun(WorkflowRunEvent::Ended {
            end: RunEndKind::DeadlinePassed,
            cause: WorkflowRunEndCause::Deadline(DeadlineCause::WorkflowRunDeadlinePassed),
            ..
        })
    ));
}

#[test]
fn a_failed_end_that_packs_an_error_code_gives_a_declared_error_or_a_built_in_code() {
    let declared = state_change(
        WorkflowStateChangeCause::EndingByReturn,
        42_i32.to_be_bytes().to_vec(),
        8,
    );
    assert_eq!(
        decoded(&declared),
        FeedEvent::WorkflowRun(WorkflowRunEvent::Ended {
            run: run(1),
            event_seq: 200,
            end: RunEndKind::Failed,
            cause: WorkflowRunEndCause::DeclaredError(DeclaredErrorCode::of("OVER_QUOTA")),
            command: None,
            reason: None,
        })
    );
    let built_in = state_change(
        WorkflowStateChangeCause::EndingByReturn,
        41_i32.to_be_bytes().to_vec(),
        8,
    );
    assert!(matches!(
        decoded(&built_in),
        FeedEvent::WorkflowRun(WorkflowRunEvent::Ended {
            cause: WorkflowRunEndCause::BuiltIn(BuiltInCode::TaskTimeout),
            ..
        })
    ));
    assert_eq!(
        needs_of([&declared, &built_in]).error_code_ids(),
        &std::collections::BTreeSet::from([41, 42])
    );
}

#[test]
fn a_packed_error_code_that_no_registry_row_names_or_on_an_end_that_did_not_fail_is_refused() {
    let unknown = state_change(
        WorkflowStateChangeCause::EndingByReturn,
        99_i32.to_be_bytes().to_vec(),
        8,
    );
    assert!(decode_event(&unknown, &facts()).is_err());
    let completed_with_a_code = state_change(
        WorkflowStateChangeCause::EndingByReturn,
        42_i32.to_be_bytes().to_vec(),
        7,
    );
    assert!(matches!(
        decode_event(&completed_with_a_code, &facts()),
        Err(EventDecodeError::DataShape { bytes: 4, .. })
    ));
}

#[test]
fn a_failed_end_that_packs_the_end_join_code_gives_the_workflow_failure_cause() {
    let unmet = state_change(
        WorkflowStateChangeCause::EndingByReturn,
        47_i32.to_be_bytes().to_vec(),
        8,
    );
    assert!(matches!(
        decoded(&unmet),
        FeedEvent::WorkflowRun(WorkflowRunEvent::Ended {
            end: RunEndKind::Failed,
            cause: WorkflowRunEndCause::WorkflowFailure(WorkflowFailureCause::EndJoinNotMet),
            ..
        })
    ));
}

#[test]
fn an_end_event_that_holds_the_cause_ended_is_refused() {
    for (end_code, data) in [
        (7, Vec::new()),
        (8, Vec::new()),
        (8, 42_i32.to_be_bytes().to_vec()),
        (9, Vec::new()),
        (10, Vec::new()),
    ] {
        let ended = state_change(WorkflowStateChangeCause::Ended, data, end_code);
        assert!(
            matches!(
                decode_event(&ended, &facts()),
                Err(EventDecodeError::EndEventHoldsEndedCause { event_seq: 200 })
            ),
            "state {end_code}"
        );
    }
}

#[test]
fn a_version_move_names_the_version_of_the_registry_row_of_its_second_id() {
    let ids = [21_i32.to_be_bytes(), 21_i32.to_be_bytes()].concat();
    let moved = stored_event(9, 0, 105, ids.clone());
    assert!(matches!(
        decoded(&moved),
        FeedEvent::WorkflowRun(WorkflowRunEvent::VersionMoved { version: 3, .. })
    ));
    let refused = stored_event(8, 3, 106, ids);
    assert!(matches!(
        decoded(&refused),
        FeedEvent::WorkflowRun(WorkflowRunEvent::VersionMoveRefused { version: 3, .. })
    ));
    let unregistered = stored_event(
        9,
        0,
        107,
        [21_i32.to_be_bytes(), 77_i32.to_be_bytes()].concat(),
    );
    assert!(matches!(
        decode_event(&unregistered, &facts()),
        Err(EventDecodeError::NameNotRegistered {
            registry: "workflow version",
            id: 77,
        })
    ));
}

#[test]
fn a_refused_version_move_states_its_difference_in_words_made_from_its_code_and_its_ids() {
    let ids = [21_i32.to_be_bytes(), 21_i32.to_be_bytes()].concat();
    let with_fact = |fact: i32| [ids.clone(), fact.to_be_bytes().to_vec()].concat();
    let detail_of = |code: i16, body: Vec<u8>| match decoded(&stored_event(8, code, 108, body)) {
        FeedEvent::WorkflowRun(WorkflowRunEvent::VersionMoveRefused { detail, .. }) => detail,
        other => panic!("expected a refused version move: {other:?}"),
    };
    assert_eq!(
        detail_of(1, with_fact(4)),
        "the code does not make the recorded call at step 4"
    );
    assert_eq!(
        detail_of(2, with_fact(5)),
        "the call at step 5 has another input"
    );
    assert_eq!(
        detail_of(3, ids.clone()),
        "the run entered ending before a wake-up replayed the move"
    );
    assert_eq!(
        detail_of(4, with_fact(51)),
        "the run buffers the signal approval, which the version does not accept"
    );
    for (code, body) in [(1, ids.clone()), (3, with_fact(4)), (9, ids)] {
        let refused = decode_event(&stored_event(8, code, 109, body), &facts());
        assert!(
            matches!(refused, Err(EventDecodeError::DataShape { .. })),
            "code {code}: {refused:?}"
        );
    }
}

#[test]
fn a_hook_run_of_a_run_packs_no_step_and_a_hook_run_of_a_step_packs_its_step() {
    let mut of_run = event(FeedEventKind::WorkflowRunStarted, 6, 1, 21);
    of_run.other = Some(run(2));
    assert!(matches!(
        decoded(&of_run),
        FeedEvent::WorkflowRun(WorkflowRunEvent::Started {
            origin: RunOrigin::EndHookOf { step: None, .. },
            ..
        })
    ));
    let mut of_step = of_run.clone();
    of_step.data = 3_i32.to_be_bytes().to_vec();
    assert!(matches!(
        decoded(&of_step),
        FeedEvent::WorkflowRun(WorkflowRunEvent::Started {
            origin: RunOrigin::EndHookOf { step: Some(3), .. },
            ..
        })
    ));
}

#[test]
fn the_retired_kind_6_is_no_kind_of_the_feed() {
    assert_eq!(FeedEventKind::from_db_code(6), None);
    assert_eq!(FeedEventKind::ALL.len(), 10);
}

#[test]
fn a_task_run_that_a_stop_request_ended_names_its_own_cause_and_no_cancel_cause_of_a_run() {
    let stopped = event(FeedEventKind::TaskRunEnded, 3, 3, 46);
    assert_eq!(
        decoded(&stopped),
        FeedEvent::TaskRun(TaskRunEvent::Ended {
            run: run(1),
            end: RunEndKind::Cancelled,
            cause: TaskRunEndCause::StoppedAtStopRequest,
        })
    );
}

/// A kind 8 step change event of the step 7 with the body `body`.
fn step_change(body: Vec<u8>) -> PackedEvent {
    let mut change = event(FeedEventKind::WorkflowRunEvent, 3, 4, 300);
    change.data = [body, trailer(Some(7), 0)].concat();
    change
}

#[test]
fn a_step_change_event_decodes_the_kind_of_its_step_from_its_data() {
    let body = [9_i64.to_be_bytes().to_vec(), 5_i16.to_be_bytes().to_vec()].concat();
    assert!(matches!(
        decoded(&step_change(body)),
        FeedEvent::WorkflowRun(WorkflowRunEvent::StepRecorded {
            step: 7,
            kind: WorkflowStepKind::Sleep,
            ..
        })
    ));
}

#[test]
fn a_step_change_event_with_the_generation_alone_is_refused() {
    let body = 9_i64.to_be_bytes().to_vec();
    assert!(matches!(
        decode_event(&step_change(body), &facts()),
        Err(EventDecodeError::DataShape { bytes: 8, .. })
    ));
}

#[test]
fn a_step_change_event_with_a_kind_outside_the_catalog_does_not_decode() {
    let body = [9_i64.to_be_bytes().to_vec(), 99_i16.to_be_bytes().to_vec()].concat();
    assert!(matches!(
        decode_event(&step_change(body), &facts()),
        Err(EventDecodeError::CodeNotInCatalog {
            field: "step kind",
            code: 99,
            ..
        })
    ));
}

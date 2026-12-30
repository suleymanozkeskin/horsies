//! The tests of `broker::schedules::workflow_target_tests` that use the layer worker.

use chrono::{DateTime, Utc};
use perennial_core_durable::durable::frontier::{
    run_durable_wake_up, DurableContext, DurableRunOptions,
};
use perennial_core_durable::durable::{DurableBodyResult, DurableTurnOutcome};
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness,
};
use perennial_core_durable::durable_test_support::schedules_workflow_target::{
    create, every_minute, fixture, make_due, past_fire_time, the_fired_run, whole,
    ContextKeyedCodec, PLAIN_INPUT,
};
use perennial_core_model::catalog::{RunEndKind, WorkflowRunStateCode};
use perennial_core_model::events::feed_codes::ScheduleRefusalCause;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::schedules::{
    fire_schedule_now, fire_schedule_slot, list_fires, update_data_schedule, FireIssuer,
    FireScheduleNowOutcome, FireScheduleNowRequest, FiredRun, FiredRunState, FiredRunTarget,
    ScheduleFireEntry, ScheduleFireEntryKind, ScheduleFiresCursor, ScheduleFiresPageRequest,
    ScheduleTarget, UpdateDataScheduleRequest,
};
use perennial_core_store::broker::workflow_reads::{read_workflow_run_input, WorkflowReadOutcome};
use perennial_core_store::history::identity::uuid7::{mint_workflow_id, try_mint_schedule_fire_id};
use perennial_core_store::history::reads::detail::DecodedValue;
use perennial_core_store::workflow_engine::graph_runtime::{
    GraphBlueprint, GraphEdge, GraphEndRule, GraphNodeSpec, GraphTaskNodeSpec,
};
use std::sync::{Arc, Mutex};
use uuid::Uuid;

/// The origin, the root origin and the plain input that a graph build saw.
type BuildSeen = (
    perennial_core_store::workflow_engine::run_origin::WorkflowRunOrigin,
    perennial_core_store::workflow_engine::run_origin::WorkflowRunOrigin,
    Option<Vec<u8>>,
);

/// Origin, schedule, fired_by, fire command, skipped_before of a run.
type FireFacts = (i16, Option<i32>, Option<i16>, Option<Uuid>, Option<i32>);

async fn fire_facts(h: &GraphTestHarness, run: Uuid) -> FireFacts {
    let client = perennial_core_store::test_support::connect(h.db.url()).await;
    let row = client
        .query_one(
            "SELECT origin, schedule_name_id, fired_by, fire_command_id, skipped_before \
             FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("fire facts");
    (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4))
}

fn reads_its_input(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        assert_eq!(ctx.input(), PLAIN_INPUT, "the scheduled input, decoded");
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

/// The start of a scheduled run packs its schedule and its fire time.
async fn assert_the_start_packs_its_fire(h: &GraphTestHarness, fire_time: DateTime<Utc>) {
    let events = perennial_core_store::feed::support::assert_pending_events_known(h.db.url()).await;
    assert!(
        events.iter().any(|event| matches!(
            event,
            perennial_core_store::feed::event::FeedEvent::WorkflowRun(
                perennial_core_store::feed::event::WorkflowRunEvent::Started {
                    origin: perennial_core_store::feed::event::RunOrigin::ScheduledFire {
                        schedule: name,
                        fire_time: packed,
                    },
                    ..
                }
            ) if name == "nightly.durable" && *packed == fire_time
        )),
        "a scheduled start packs its schedule and its fire time: {events:?}"
    );
}

#[tokio::test]
async fn a_durable_function_schedule_fires_one_root_run_per_fire_time_that_decodes_its_scheduled_input(
) {
    let h = fixture().await;
    let (schedule, next_fire_at) = create(&h, "nightly.durable", "dur.sched", PLAIN_INPUT).await;
    make_due(&h, schedule, past_fire_time(next_fire_at)).await;
    let fired = fire_schedule_slot(&h.pool, StatementLog::Off, None, schedule, 32)
        .await
        .expect("fire");
    let (fire_time, run) = the_fired_run(&fired);
    assert_eq!(
        run,
        try_mint_schedule_fire_id("nightly.durable", fire_time).expect("fire id")
    );
    let facts = fire_facts(&h, run).await;
    assert_eq!(
        (facts.0, facts.1, facts.2, facts.3),
        (2, Some(schedule), Some(1), None)
    );
    assert!(facts.4.is_some_and(|skipped| skipped >= 0));
    assert_the_start_packs_its_fire(&h, fire_time).await;
    let begun = h.begin_next_wake_up_of("dur.sched").await;
    let options = DurableRunOptions {
        codec: Arc::new(ContextKeyedCodec),
        ..DurableRunOptions::for_test_url(h.db.url())
    };
    let report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        reads_its_input,
    )
    .await
    .expect("wake-up");
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
    match read_workflow_run_input(
        &h.pool,
        StatementLog::Off,
        run,
        None,
        Some(&ContextKeyedCodec),
    )
    .await
    .expect("read")
    {
        WorkflowReadOutcome::Found(read) => {
            assert_eq!(read.input, DecodedValue::Decoded(PLAIN_INPUT.to_vec()));
        }
        WorkflowReadOutcome::Absent(reason) => panic!("the run is absent: {reason:?}"),
    }
    assert_a_repeat_of_the_durable_fire_is_already_fired(&h, schedule, fire_time, run).await;
    h.teardown().await;
}

/// A fire by hand of the fire time that the schedule of `nightly.durable` fired already answers `AlreadyFired` with
/// that run and its durable-function target.
async fn assert_a_repeat_of_the_durable_fire_is_already_fired(
    h: &GraphTestHarness,
    schedule: i32,
    fire_time: DateTime<Utc>,
    run: Uuid,
) {
    let again = FireScheduleNowRequest {
        name: "nightly.durable".to_owned(),
        fire_time: whole(fire_time),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "fire it again".to_owned(),
    };
    assert_eq!(
        fire_schedule_now(&h.pool, StatementLog::Off, None, &again)
            .await
            .expect("the repeat of the fire time"),
        FireScheduleNowOutcome::AlreadyFired {
            schedule_name_id: schedule,
            fire_time,
            run: FiredRun::Workflow {
                workflow_run_id: run
            },
            target: FiredRunTarget::DurableFunction {
                workflow_name: "dur.sched".to_owned(),
                workflow_version: 1,
            },
        }
    );
}

async fn fire_graph_now_id(h: &GraphTestHarness, request: &FireScheduleNowRequest) -> Uuid {
    match fire_schedule_now(&h.pool, StatementLog::Off, None, request)
        .await
        .expect("fire")
    {
        FireScheduleNowOutcome::Fired {
            run: FiredRun::Workflow { workflow_run_id },
            ..
        } => workflow_run_id,
        other @ (FireScheduleNowOutcome::Fired { .. }
        | FireScheduleNowOutcome::AlreadyApplied { .. }
        | FireScheduleNowOutcome::AlreadyFired { .. }) => {
            panic!("expected a fired workflow run, got {other:?}")
        }
    }
}

#[tokio::test]
async fn a_manual_fire_of_a_graph_schedule_starts_a_run_that_its_first_wake_up_builds_with_the_scheduled_input(
) {
    let mut h = fixture().await;
    let seen: Arc<Mutex<Vec<BuildSeen>>> = Arc::default();
    let record = Arc::clone(&seen);
    h.register_builder("wf.sched", 1, move |ctx| {
        record.lock().expect("record").push((
            ctx.origin.clone(),
            ctx.root_origin.clone(),
            ctx.plain_input.clone(),
        ));
        Ok(GraphBlueprint {
            nodes: vec![GraphNodeSpec::task(
                1,
                "a",
                GraphTaskNodeSpec::new("t.a"),
                vec![],
            )],
            end: GraphEndRule::all_of(None, vec![GraphEdge::succeeded(1)]),
        })
    });
    let (schedule, next_fire_at) = create(&h, "hourly.graph", "wf.sched", PLAIN_INPUT).await;
    let request = FireScheduleNowRequest {
        name: "hourly.graph".to_owned(),
        fire_time: whole(next_fire_at),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "fire by hand".to_owned(),
    };
    let run = fire_graph_now_id(&h, &request).await;
    let expected_facts = (
        2,
        Some(schedule),
        Some(2),
        Some(request.command_id),
        Some(0),
    );
    assert_eq!(fire_facts(&h, run).await, expected_facts);
    let repeat = fire_schedule_now(&h.pool, StatementLog::Off, None, &request)
        .await
        .expect("repeat");
    assert!(matches!(
        repeat,
        FireScheduleNowOutcome::AlreadyApplied {
            run: FiredRun::Workflow { workflow_run_id },
            target: FiredRunTarget::Graph { workflow_name, workflow_version },
            ..
        } if workflow_run_id == run && workflow_name == "wf.sched" && workflow_version == 1
    ));

    let built = h.pump_one_wake_up(Some(&ContextKeyedCodec)).await;
    assert!(matches!(built, Some((id, _)) if id == run));
    let fire_time =
        chrono::DateTime::from_timestamp_millis(next_fire_at.timestamp_millis()).expect("time");
    let expected_origin =
        perennial_core_store::workflow_engine::run_origin::WorkflowRunOrigin::ScheduledFire {
            schedule: "hourly.graph".to_owned(),
            fire_time,
        };
    let expected_seen = [(
        expected_origin.clone(),
        expected_origin,
        Some(PLAIN_INPUT.to_vec()),
    )];
    assert_eq!(seen.lock().expect("seen").as_slice(), expected_seen);
    h.teardown().await;
}

/// Reads the fire list of `name` page by page through the cursor's text form.
async fn every_fire_page(
    h: &GraphTestHarness,
    name: &str,
    size: usize,
) -> Vec<Vec<ScheduleFireEntry>> {
    let mut pages = Vec::new();
    let mut request = ScheduleFiresPageRequest::first(name, size).expect("a page size");
    loop {
        let page = list_fires(&h.pool, StatementLog::Off, &request)
            .await
            .expect("a page");
        pages.push(page.entries);
        let Some(cursor) = page.next_cursor else {
            assert!(!page.has_more);
            return pages;
        };
        let text = cursor.to_text().expect("cursor text");
        let parsed = ScheduleFiresCursor::parse(&text).expect("cursor");
        request = ScheduleFiresPageRequest::after(name, parsed, size).expect("a page size");
    }
}

#[tokio::test]
async fn the_fire_list_of_a_workflow_schedule_pages_its_fired_runs_and_its_refused_fire_newest_first(
) {
    let h = fixture().await;
    let (schedule, next_fire_at) = create(&h, "listed.durable", "dur.sched", PLAIN_INPUT).await;
    make_due(&h, schedule, past_fire_time(next_fire_at)).await;
    let (scheduled_time, scheduled_run) = the_fired_run(
        &fire_schedule_slot(&h.pool, StatementLog::Off, None, schedule, 32)
            .await
            .expect("fire"),
    );
    complete_the_next_wake_up(&h).await;
    let (manual_run, manual_command) = fire_by_hand(&h, "listed.durable", next_fire_at).await;
    refuse_the_fire_time_by_another_input(&h, schedule, scheduled_time).await;

    let pages = every_fire_page(&h, "listed.durable", 1).await;
    assert_eq!(pages.len(), 3, "one entry per page: {pages:?}");
    let entries: Vec<ScheduleFireEntry> = pages.into_iter().flatten().collect();
    assert_fired_workflow_run(&entries[0], next_fire_at, manual_run);
    assert!(matches!(
        &entries[0].kind,
        ScheduleFireEntryKind::FiredWorkflowRun {
            fired_by: FireIssuer::Command { command_id },
            skipped_before: 0,
            state: FiredRunState::Open { state_code: WorkflowRunStateCode::Active },
            ..
        } if *command_id == manual_command
    ));
    assert_fired_workflow_run(&entries[1], scheduled_time, scheduled_run);
    assert!(matches!(
        &entries[1].kind,
        ScheduleFireEntryKind::FiredWorkflowRun {
            fired_by: FireIssuer::Scheduler,
            state: FiredRunState::Ended {
                end_kind: RunEndKind::Completed,
                ..
            },
            ..
        }
    ));
    assert_eq!(entries[2].fire_time, scheduled_time);
    assert!(matches!(
        entries[2].kind,
        ScheduleFireEntryKind::Refused {
            cause: ScheduleRefusalCause::FireTimeTakenByAnotherRun,
            ..
        }
    ));
    let whole = every_fire_page(&h, "listed.durable", 10).await;
    assert_eq!(whole, vec![entries.clone()], "one page holds all three");
    let window = ScheduleFiresPageRequest::first("listed.durable", 10)
        .expect("a page size")
        .with_window(Some(scheduled_time), Some(scheduled_time));
    let windowed = list_fires(&h.pool, StatementLog::Off, &window)
        .await
        .expect("a window page");
    assert_eq!(windowed.entries, entries[1..].to_vec());
    h.teardown().await;
}

/// Runs the next wake-up of `dur.sched` with the code that completes it.
async fn complete_the_next_wake_up(h: &GraphTestHarness) {
    let begun = h.begin_next_wake_up_of("dur.sched").await;
    let options = DurableRunOptions {
        codec: Arc::new(ContextKeyedCodec),
        ..DurableRunOptions::for_test_url(h.db.url())
    };
    let report = run_durable_wake_up(
        Arc::clone(&h.pool),
        StatementLog::Off,
        &begun,
        &options,
        reads_its_input,
    )
    .await
    .expect("wake-up");
    assert!(matches!(
        report.outcome,
        DurableTurnOutcome::Completed { .. }
    ));
}

async fn fire_by_hand(h: &GraphTestHarness, name: &str, fire_time: DateTime<Utc>) -> (Uuid, Uuid) {
    let manual = FireScheduleNowRequest {
        name: name.to_owned(),
        fire_time: whole(fire_time),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "fire by hand".to_owned(),
    };
    match fire_schedule_now(&h.pool, StatementLog::Off, None, &manual)
        .await
        .expect("manual fire")
    {
        FireScheduleNowOutcome::Fired {
            run: FiredRun::Workflow { workflow_run_id },
            ..
        } => (workflow_run_id, manual.command_id),
        other @ (FireScheduleNowOutcome::Fired { .. }
        | FireScheduleNowOutcome::AlreadyApplied { .. }
        | FireScheduleNowOutcome::AlreadyFired { .. }) => {
            panic!("expected a fired workflow run, got {other:?}")
        }
    }
}

/// Changes the schedule's input and fires `fire_time` again: its run holds
/// the old input's digest, so the fire is refused with cause 5.
async fn refuse_the_fire_time_by_another_input(
    h: &GraphTestHarness,
    schedule: i32,
    fire_time: DateTime<Utc>,
) {
    let update = UpdateDataScheduleRequest {
        name: "listed.durable".to_owned(),
        command_id: mint_workflow_id().expect("command id"),
        operator_reason: "another input".to_owned(),
        pattern: every_minute(),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Workflow {
            workflow_name: "dur.sched".to_owned(),
            version: 1,
        },
        plain_input: br#"{"n":6}"#.to_vec(),
        retention_class_id: h.workflow_class_id,
        catch_up: 1,
    };
    let _changed = update_data_schedule(&h.pool, StatementLog::Off, &update, None)
        .await
        .expect("change the input");
    make_due(h, schedule, fire_time).await;
    let _refused = fire_schedule_slot(&h.pool, StatementLog::Off, None, schedule, 32)
        .await
        .expect("fire");
}

fn assert_fired_workflow_run(entry: &ScheduleFireEntry, fire_time: DateTime<Utc>, run: Uuid) {
    assert_eq!(entry.fire_time, fire_time);
    match &entry.kind {
        ScheduleFireEntryKind::FiredWorkflowRun {
            workflow_run_id,
            workflow_name,
            version,
            ..
        } => {
            assert_eq!(*workflow_run_id, run);
            assert_eq!((workflow_name.as_str(), *version), ("dur.sched", 1));
        }
        other @ (ScheduleFireEntryKind::FiredTaskRun { .. }
        | ScheduleFireEntryKind::Refused { .. }) => {
            panic!("expected a fired workflow run, got {other:?}")
        }
    }
}

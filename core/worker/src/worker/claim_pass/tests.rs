use std::time::Duration;

use tokio_util::sync::CancellationToken;

use super::*;
use perennial_core_model::core::value_codec::{
    encode_stored_bytes, CodecContext, CodecRole, ValueCodec,
};
use perennial_core_store::broker::claims::{ClaimRouteInput, SkippedTaskNameIds};
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::enqueue_task::{send_task, SendItemOutcome, SendMode};
use perennial_core_store::history::enqueue::{prepare_task_send, PrepareSendConfig, TaskSendItem};
use perennial_core_store::test_support::registries::registration_of;
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

struct ErasingCodec;

impl ValueCodec for ErasingCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.to_vec()
    }

    fn decode(&self, _data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        None
    }
}

struct PanickingCodec;

impl ValueCodec for PanickingCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.to_vec()
    }

    fn decode(&self, _data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        panic!("simulated codec failure")
    }
}

#[tokio::test]
async fn claim_pass_begins_hosted_tasks_and_releases_unhosted_bodies() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;

    let default_qid = fx.ids.queues["default"];
    let capped_qid = fx.ids.queues["capped"];
    let default_route: i32 = client
        .query_one(
            "SELECT route_id FROM perennial.perennial_claim_routes WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
            &[&default_qid],
        )
        .await
        .unwrap()
        .get(0);
    let capped_route: i32 = client
        .query_one(
            "SELECT route_id FROM perennial.perennial_claim_routes WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
            &[&capped_qid],
        )
        .await
        .unwrap()
        .get(0);

    let hosted_item = TaskSendItem::new(
        "plain_task",
        fx.period_14d_class,
        br#"{"ok":true}"#.to_vec(),
    );
    let hosted_prep = prepare_task_send(&hosted_item, &PrepareSendConfig::default()).unwrap();
    let hosted_id = match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &hosted_prep,
        SendMode::Fresh,
    )
    .await
    .unwrap()
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    let unhosted_item = TaskSendItem::new(
        "capped_task",
        fx.period_14d_class,
        br#"{"ok":false}"#.to_vec(),
    );
    let unhosted_prep = prepare_task_send(&unhosted_item, &PrepareSendConfig::default()).unwrap();
    let unhosted_id = match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &unhosted_prep,
        SendMode::Fresh,
    )
    .await
    .unwrap()
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    // Host ONLY `plain_task`, NOT `capped_task`.
    let plain_task_name_id = fx.ids.task_names["plain_task"];
    let capped_task_name_id = fx.ids.task_names["capped_task"];
    let bodies = RegisteredTaskBodies::from_ids([(plain_task_name_id, ExecutionMode::Isolated)]);

    let req = ClaimAttemptsRequest {
        registration: registration_of(&fx.core, fx.ids.worker_id).await,
        routes: vec![
            ClaimRouteInput {
                route_id: capped_route,
                queue_id: capped_qid,
                queue_priority: 30,
                execution_mode: ExecutionMode::Isolated,
            },
            ClaimRouteInput {
                route_id: default_route,
                queue_id: default_qid,
                queue_priority: 50,
                execution_mode: ExecutionMode::Isolated,
            },
        ],
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(4),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };

    let stop = CancellationToken::new();
    let out = run_claim_and_begin_pass(
        &fx.core,
        StatementLog::Off,
        &req,
        ClaimPassScope {
            registered_bodies: &bodies,
            codec: None,
            begin_room: BeginRoom::unbounded(),
            held_claims: &HeldClaims::default(),
        },
        NoticeDrain::LeaveInOutbox,
        &stop,
    )
    .await
    .expect("claim pass succeeds");

    assert_eq!(out.claimed_count, 2);
    assert_eq!(out.missing_body_task_name_ids, vec![capped_task_name_id]);
    assert_eq!(out.released, vec![ClaimReleaseReason::NoBody]);
    assert_eq!(out.ready_to_dispatch.len(), 1);
    assert_eq!(out.ready_to_dispatch[0].attempt.task_run_id, hosted_id);
    assert_eq!(out.ready_to_dispatch[0].input, br#"{"ok":true}"#.as_slice());

    // Unhosted task was released back to state = 1 with future due_at delay (5s).
    let row = client
        .query_one(
            "SELECT state, due_at > perennial.perennial_now() FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&unhosted_id],
        )
        .await
        .unwrap();
    assert_eq!(row.get::<_, i16>(0), 1);
    assert!(row.get::<_, bool>(1));

    // Hosted task is in state = 3 (begun).
    let hosted_state: i16 = client
        .query_one(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&hosted_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(hosted_state, 3);
}

#[tokio::test]
async fn claim_pass_handles_codec_refusal_unstarted_and_erased_input_after_begin() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;

    let default_qid = fx.ids.queues["default"];
    let default_route: i32 = client
        .query_one(
            "SELECT route_id FROM perennial.perennial_claim_routes WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
            &[&default_qid],
        )
        .await
        .unwrap()
        .get(0);

    // Encode input with custom header using ErasingCodec (which encodes verbatim with header = 1).
    let mut cfg = PrepareSendConfig::default();
    let custom_codec = ErasingCodec;
    cfg.codec = Some(&custom_codec);

    let item1 = TaskSendItem::new(
        "plain_task",
        fx.period_14d_class,
        br#"{"secret":1}"#.to_vec(),
    );
    let prep1 = prepare_task_send(&item1, &cfg).unwrap();
    let t_refused = match send_task(
        &fx.core,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prep1,
        SendMode::Fresh,
    )
    .await
    .unwrap()
    .item
    {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    };

    let bodies = RegisteredTaskBodies::from_ids([(
        fx.ids.task_names["plain_task"],
        ExecutionMode::Isolated,
    )]);
    let req = ClaimAttemptsRequest {
        registration: registration_of(&fx.core, fx.ids.worker_id).await,
        routes: vec![ClaimRouteInput {
            route_id: default_route,
            queue_id: default_qid,
            queue_priority: 50,
            execution_mode: ExecutionMode::Isolated,
        }],
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(4),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };

    // 1. PanickingCodec fails pre-begin decode -> released unstarted (state = 1), NOT begun!
    let panic_codec = PanickingCodec;
    let out_refused = run_claim_and_begin_pass(
        &fx.core,
        StatementLog::Off,
        &req,
        ClaimPassScope {
            registered_bodies: &bodies,
            codec: Some(&panic_codec),
            begin_room: BeginRoom::unbounded(),
            held_claims: &HeldClaims::default(),
        },
        perennial_core_store::broker::enqueue_task::NoticeDrain::LeaveInOutbox,
        &CancellationToken::new(),
    )
    .await
    .expect("codec refusal handled cleanly");
    assert_eq!(out_refused.codec_refused_task_run_ids, vec![t_refused]);
    assert_eq!(
        out_refused.released,
        vec![ClaimReleaseReason::ValueCodecRefused]
    );
    assert!(out_refused.ready_to_dispatch.is_empty());
    let state_after_refusal: i16 = client
        .query_one(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&t_refused],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(state_after_refusal, 1);

    // Move due_at back to now so we can re-claim and test ErasingCodec (ValueErased).
    client
        .execute(
            "UPDATE perennial.perennial_attempt_queue SET due_at = perennial.perennial_now() WHERE task_run_id = $1",
            &[&t_refused],
        )
        .await
        .unwrap();

    // 2. ErasingCodec returns None (ValueErased) -> proceeds through begin (state = 3)
    //    and reports in erased_input_begun with decoded_input = None!
    let out_erased = run_claim_and_begin_pass(
        &fx.core,
        StatementLog::Off,
        &req,
        ClaimPassScope {
            registered_bodies: &bodies,
            codec: Some(&custom_codec),
            begin_room: BeginRoom::unbounded(),
            held_claims: &HeldClaims::default(),
        },
        perennial_core_store::broker::enqueue_task::NoticeDrain::LeaveInOutbox,
        &CancellationToken::new(),
    )
    .await
    .expect("erased input begins cleanly");
    assert!(out_erased.ready_to_dispatch.is_empty());
    assert_eq!(out_erased.erased_input_begun.len(), 1);
    assert_eq!(out_erased.erased_input_begun[0].task_run_id, t_refused);
    let state_after_erased: i16 = client
        .query_one(
            "SELECT state FROM perennial.perennial_attempt_queue WHERE task_run_id = $1",
            &[&t_refused],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(state_after_erased, 3);
}

/// A codec whose bytes depend on the role and the root of their context.
struct ContextKeyedCodec;

impl ContextKeyedCodec {
    fn mask(context: &CodecContext) -> u8 {
        let root_fold = context
            .root
            .to_text()
            .as_bytes()
            .iter()
            .fold(0u8, |acc, &byte| acc ^ byte);
        root_fold ^ context.role.as_str().as_bytes()[0] ^ 0x3c
    }
}

impl ValueCodec for ContextKeyedCodec {
    fn encode(&self, data: &[u8], context: &CodecContext) -> Vec<u8> {
        let mask = Self::mask(context);
        data.iter().map(|byte| byte ^ mask).collect()
    }

    fn decode(&self, data: &[u8], context: &CodecContext) -> Option<Vec<u8>> {
        let mask = Self::mask(context);
        Some(data.iter().map(|byte| byte ^ mask).collect())
    }
}

#[tokio::test]
async fn a_scheduled_task_runs_input_is_decoded_at_its_claim_under_the_schedules_synthetic_root() {
    use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
    use perennial_core_store::broker::schedules::{
        create_data_schedule, fire_schedule_now, CreateDataScheduleOutcome,
        CreateDataScheduleRequest, FireScheduleNowOutcome, FireScheduleNowRequest, FiredRun,
        ScheduleTarget,
    };

    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let plain = br#"{"scheduled":true}"#.to_vec();
    let create = CreateDataScheduleRequest {
        name: "claimed.schedule".to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "a scheduled task".to_owned(),
        pattern: SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(60),
        }),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Task {
            task_name: "plain_task".to_owned(),
            priority: None,
            deadline_after: None,
        },
        plain_input: plain.clone(),
        retention_class_id: fx.period_14d_class,
        catch_up: 1,
    };
    let next_fire_at = match create_data_schedule(
        &fx.core,
        StatementLog::Off,
        &create,
        Some(&ContextKeyedCodec),
    )
    .await
    .expect("create")
    {
        CreateDataScheduleOutcome::Applied { next_fire_at, .. } => next_fire_at,
        other @ (CreateDataScheduleOutcome::AlreadyApplied { .. }
        | CreateDataScheduleOutcome::SameDefinitionExists { .. }) => {
            panic!("expected a new schedule, got {other:?}")
        }
    };
    let fire = FireScheduleNowRequest {
        name: "claimed.schedule".to_owned(),
        fire_time: perennial_core_store::broker::schedules::ScheduleFireTime::new(next_fire_at)
            .expect("a fire time in whole microseconds"),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "fire by hand".to_owned(),
    };
    let task_run_id = match fire_schedule_now(&fx.core, StatementLog::Off, None, &fire)
        .await
        .expect("fire")
    {
        FireScheduleNowOutcome::Fired {
            run: FiredRun::Task { task_run_id },
            ..
        } => task_run_id,
        other => panic!("expected a fired task run, got {other:?}"),
    };

    let default_qid = fx.ids.queues["default"];
    let default_route: i32 = client
        .query_one(
            "SELECT route_id FROM perennial.perennial_claim_routes WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
            &[&default_qid],
        )
        .await
        .unwrap()
        .get(0);
    let req = ClaimAttemptsRequest {
        registration: registration_of(&fx.core, fx.ids.worker_id).await,
        routes: vec![ClaimRouteInput {
            route_id: default_route,
            queue_id: default_qid,
            queue_priority: 50,
            execution_mode: ExecutionMode::Isolated,
        }],
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(4),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };
    let bodies = RegisteredTaskBodies::from_ids([(
        fx.ids.task_names["plain_task"],
        ExecutionMode::Isolated,
    )]);
    let out = run_claim_and_begin_pass(
        &fx.core,
        StatementLog::Off,
        &req,
        ClaimPassScope {
            registered_bodies: &bodies,
            codec: Some(&ContextKeyedCodec),
            begin_room: BeginRoom::unbounded(),
            held_claims: &HeldClaims::default(),
        },
        perennial_core_store::broker::enqueue_task::NoticeDrain::LeaveInOutbox,
        &CancellationToken::new(),
    )
    .await
    .expect("claim pass");
    assert!(out.codec_refused_task_run_ids.is_empty());
    assert_eq!(out.ready_to_dispatch.len(), 1);
    assert_eq!(out.ready_to_dispatch[0].attempt.task_run_id, task_run_id);
    assert_eq!(
        out.ready_to_dispatch[0].input,
        plain.as_slice(),
        "the input that the schedule's create encoded"
    );
}

/// An isolated seat runs every body. A shared seat runs only the bodies that the
/// build declares for its mode; any other body runs on an isolated seat of the
/// worker, or nowhere on a worker with no isolated child.
#[test]
fn a_body_runs_on_the_seats_of_its_route_or_on_an_isolated_seat_or_nowhere() {
    use perennial_core_model::core::task::execution::ExecutionMode::{
        Isolated, SharedAsync, SharedThread,
    };

    const ASYNC_TASK: i32 = 1;
    const BLOCKING_TASK: i32 = 2;
    const ISOLATED_TASK: i32 = 3;
    const UNKNOWN_TASK: i32 = 4;
    let bodies = RegisteredTaskBodies::from_ids([
        (ASYNC_TASK, SharedAsync),
        (BLOCKING_TASK, SharedThread),
        (ISOLATED_TASK, Isolated),
    ]);
    let every_kind = ClaimPlan::for_children(1, 1, 1);
    let no_isolated = ClaimPlan::for_children(0, 1, 1);
    let only_isolated = ClaimPlan::for_children(1, 0, 0);
    let on_isolated = |declared| Hosting::IsolatedSeat { declared };
    let nowhere = |declared| Hosting::NoSeat { declared };
    let cases = [
        (
            ASYNC_TASK,
            SharedAsync,
            no_isolated,
            Hosting::SeatsOfTheRoute,
        ),
        (
            BLOCKING_TASK,
            SharedThread,
            no_isolated,
            Hosting::SeatsOfTheRoute,
        ),
        (
            BLOCKING_TASK,
            SharedAsync,
            every_kind,
            on_isolated(SharedThread),
        ),
        (
            ASYNC_TASK,
            SharedThread,
            every_kind,
            on_isolated(SharedAsync),
        ),
        (
            ISOLATED_TASK,
            SharedAsync,
            every_kind,
            on_isolated(Isolated),
        ),
        (
            BLOCKING_TASK,
            SharedAsync,
            no_isolated,
            nowhere(SharedThread),
        ),
        (ASYNC_TASK, SharedThread, no_isolated, nowhere(SharedAsync)),
        (ISOLATED_TASK, SharedThread, no_isolated, nowhere(Isolated)),
        (ASYNC_TASK, Isolated, every_kind, Hosting::SeatsOfTheRoute),
        (
            BLOCKING_TASK,
            SharedAsync,
            only_isolated,
            Hosting::SeatsOfTheRoute,
        ),
        (UNKNOWN_TASK, SharedAsync, every_kind, Hosting::NoBody),
    ];

    for (task, route_mode, plan, hosting) in cases {
        assert_eq!(
            bodies.hosting(task, route_mode, plan),
            hosting,
            "task {task} on a {route_mode} route of {plan:?}"
        );
    }
}

/// Each mode has its own places: a place is taken once, and a mode with
/// none left gives none, whatever the other modes hold.
#[test]
fn a_begin_room_gives_each_mode_its_own_places_and_no_place_past_them() {
    let mut room = BeginRoom::for_direct_modes(1, 0, 2);
    assert_eq!(room.take(ExecutionMode::Isolated), PlaceTaken::Taken);
    assert_eq!(room.take(ExecutionMode::Isolated), PlaceTaken::NoPlaceLeft);
    assert_eq!(
        room.take(ExecutionMode::SharedAsync),
        PlaceTaken::NoPlaceLeft
    );
    assert_eq!(room.take(ExecutionMode::SharedThread), PlaceTaken::Taken);
    assert_eq!(room.take(ExecutionMode::SharedThread), PlaceTaken::Taken);
    assert_eq!(
        room.take(ExecutionMode::SharedThread),
        PlaceTaken::NoPlaceLeft
    );
}

#[test]
fn a_begin_room_routes_fallback_modes_through_the_claim_plan_and_refuses_unserved_modes() {
    let fallback_plan = ClaimPlan::for_children(1, 1, 0);
    let mut room = BeginRoom::for_plan(1, 4, 0, fallback_plan);
    assert_eq!(room.take(ExecutionMode::SharedThread), PlaceTaken::Taken);
    assert_eq!(room.isolated, 0);
    assert_eq!(
        room.take(ExecutionMode::SharedThread),
        PlaceTaken::NoPlaceLeft
    );
    assert_eq!(room.take(ExecutionMode::SharedAsync), PlaceTaken::Taken);
    assert_eq!(room.shared_async, 3);

    let shared_only = ClaimPlan::for_children(0, 1, 0);
    let mut no_isolated = BeginRoom::for_plan(0, 4, 0, shared_only);
    assert_eq!(
        no_isolated.take(ExecutionMode::SharedThread),
        PlaceTaken::NotServed
    );
    assert_eq!(
        no_isolated.take(ExecutionMode::Isolated),
        PlaceTaken::NotServed
    );
    assert_eq!(
        no_isolated.take(ExecutionMode::SharedAsync),
        PlaceTaken::Taken
    );
}

#[tokio::test]
async fn an_empty_claim_pass_reports_nothing() {
    let fx = TaskSendFixture::new().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let default_qid = fx.ids.queues["default"];
    let default_route: i32 = client
        .query_one(
            "SELECT route_id FROM perennial.perennial_claim_routes \
             WHERE kind = 1 AND queue_id = $1 AND execution_mode = 1",
            &[&default_qid],
        )
        .await
        .expect("default route")
        .get(0);
    let bodies = RegisteredTaskBodies::from_ids([(
        fx.ids.task_names["plain_task"],
        ExecutionMode::Isolated,
    )]);
    let req = ClaimAttemptsRequest {
        registration: registration_of(&fx.core, fx.ids.worker_id).await,
        routes: vec![ClaimRouteInput {
            route_id: default_route,
            queue_id: default_qid,
            queue_priority: 50,
            execution_mode: ExecutionMode::Isolated,
        }],
        limit: perennial_core_model::core::config::bounded::ClaimLimit::from_constant(4),
        lease: Duration::from_secs(60),
        skipped_task_name_ids: SkippedTaskNameIds::none(),
        runs_held_by_worker: Vec::new(),
    };

    let out = run_claim_and_begin_pass(
        &fx.core,
        StatementLog::Off,
        &req,
        ClaimPassScope {
            registered_bodies: &bodies,
            codec: None,
            begin_room: BeginRoom::unbounded(),
            held_claims: &HeldClaims::default(),
        },
        NoticeDrain::LeaveInOutbox,
        &CancellationToken::new(),
    )
    .await
    .expect("empty claim pass succeeds");

    assert_eq!(out.claimed_count, 0);
    assert!(out.ready_to_dispatch.is_empty());
    assert!(out.confirmations.is_empty());
    assert!(out.claimed_ahead.is_empty());
    assert!(out.missing_body_task_name_ids.is_empty());
    assert!(out.codec_refused_task_run_ids.is_empty());
    assert!(out.erased_input_begun.is_empty());
}

// ---------------------------------------------------------------------------
// The routing of the answers of the begin batch
// ---------------------------------------------------------------------------

fn read_of_a_claimed_attempt(task_run_id: Uuid) -> ReadAttempt {
    let now = chrono::Utc::now();
    ReadAttempt {
        claimed: perennial_core_store::broker::claims::ClaimedAttempt {
            task_run_id,
            workflow_run_id: None,
            limit_key_digest: None,
            due_at: now,
            claimed_at: now,
            lease_until: now,
            claim_generation: 1,
            deadline: None,
            route_id: 1,
            queue_id: 1,
            execution_mode: ExecutionMode::Isolated,
            task_name_id: 1,
            task_name: "t".to_owned(),
            run_limit_id: None,
            priority: 0,
            attempt: 1,
            claims: 1,
            origin: 1,
            suspect_count: 0,
            sent_alone: perennial_core_store::broker::claims::SentAlone::NotSent,
            placement: perennial_core_store::broker::claims::ClaimedPlacement::SharesProcess,
            retention_class_id: 1,
            queue_stripe: None,
            cluster_stripe: None,
        },
        hold: HeldClaims::default().hold(task_run_id, 1),
        options_id: 0,
        options_encoded: Vec::new(),
        max_attempts: 1,
        deadline_scope: None,
        trace_id: None,
        trace_carrier: None,
        rerun_root_task_run_id: None,
        lineage: AttemptLineage::of_plain_send(),
        tree_root: CodecRoot::task_run(task_run_id),
        key: perennial_core_store::broker::terminalization::RunKey::NotRead,
        step_seq: None,
        replaced_attempt: perennial_core_store::broker::claims::ReplacedAttempt::FirstAttempt,
    }
}

/// A claimed attempt takes the options, the trace carrier and the input of its
/// row with no copy: each keeps its allocation, up to the decoded plain input.
#[test]
fn a_claimed_attempt_takes_the_values_of_its_row_without_a_copy() {
    let task_run_id = Uuid::new_v4();
    let ctx = CodecContext::new(CodecRole::Input, CodecRoot::task_run(task_run_id));
    let plain = vec![b'1'; 64 * 1024];
    let row = TaskRunInputRow {
        task_run_id,
        replaced_attempt: perennial_core_store::broker::claims::ReplacedAttempt::FirstAttempt,
        retention_class_id: 1,
        input: encode_stored_bytes(None, &plain, &ctx, None).expect("a plain value encodes"),
        options_id: 1,
        options_encoded: br#"{"timeout_micros": 5000000}"#.to_vec(),
        max_attempts: 1,
        deadline_scope: None,
        trace_id: None,
        trace_carrier: Some("carrier".to_owned()),
        rerun_root_task_run_id: None,
        lineage: AttemptLineage::of_plain_send(),
        step_seq: None,
        invocation: 1,
        workflow_run_id: None,
        tree_root: CodecRoot::task_run(task_run_id),
        key: perennial_core_store::broker::terminalization::RunKey::NotRead,
        schedule_name: None,
    };
    let input_at = row.input.as_ptr();
    let options_at = row.options_encoded.as_ptr();
    let carrier_at = row.trace_carrier.as_ref().map(|text| text.as_ptr());
    let claim = read_of_a_claimed_attempt(task_run_id).into_claim();

    let (read, stored) = read_attempt_of(claim, row);
    assert_eq!(read.options_encoded.as_ptr(), options_at);
    assert_eq!(
        read.trace_carrier.as_ref().map(|text| text.as_ptr()),
        carrier_at
    );
    let ClaimedInput::Decoded(decoded) = decoded_claimed_input(None, stored.input, &ctx) else {
        panic!("a plain value decodes");
    };
    assert_eq!(decoded.as_ptr(), input_at);
    assert_eq!(decoded, plain);
}

/// The begin answers `SourceStateConflict` and `TaskAbsent`: the worker drops
/// the claim, runs no child, and names each cause. A lost claim is counted as
/// reconciled and is no dropped claim of these causes.
#[test]
fn a_state_conflict_and_an_absent_task_drop_the_claim_and_name_their_cause() {
    let route = |answer: BeginAttemptOutcome| {
        let id = Uuid::new_v4();
        let mut out = ClaimPassOutcome::default();
        let item = ReadyForBegin {
            read: read_of_a_claimed_attempt(id),
            decoded_input: Some(b"input".to_vec()),
        };
        route_begin_outcome(1, item, &answer, &mut out);
        (id, out)
    };

    let (id, out) = route(BeginAttemptOutcome::SourceStateConflict);
    assert_eq!(
        out.dropped_claims,
        vec![DroppedClaim {
            task_run_id: id,
            log: AttemptLog::FIRST_UNTRACED,
            cause: DroppedClaimCause::SourceStateConflict
        }]
    );
    assert_eq!(out.reconciled_without_dispatch, 1);
    assert_eq!(out.settled_without_dispatch, 1);
    assert!(out.ready_to_dispatch.is_empty());

    let (id, out) = route(BeginAttemptOutcome::TaskAbsent);
    assert_eq!(
        out.dropped_claims,
        vec![DroppedClaim {
            task_run_id: id,
            log: AttemptLog::FIRST_UNTRACED,
            cause: DroppedClaimCause::TaskAbsent
        }]
    );
    assert_eq!(out.reconciled_without_dispatch, 1);

    let (_, out) = route(BeginAttemptOutcome::LostClaim);
    assert!(out.dropped_claims.is_empty());
    assert_eq!(out.reconciled_without_dispatch, 1);
}

/// A begin that parked or ended its entry took it from the due ones, so the
/// claim loop looks for the next ones at once. An attempt that is not due any
/// more goes back to the queue and does not count.
#[test]
fn a_begin_that_parks_or_ends_its_entry_settles_the_claim_and_one_that_is_not_due_does_not() {
    let settled_by = |answer: BeginAttemptOutcome| {
        let mut out = ClaimPassOutcome::default();
        let item = ReadyForBegin {
            read: read_of_a_claimed_attempt(Uuid::new_v4()),
            decoded_input: Some(b"input".to_vec()),
        };
        route_begin_outcome(1, item, &answer, &mut out);
        (
            out.reconciled_without_dispatch,
            out.settled_without_dispatch,
        )
    };
    let ended_at = Utc::now();
    for answer in [
        BeginAttemptOutcome::RunPaused,
        BeginAttemptOutcome::RunQuarantined,
        BeginAttemptOutcome::RunEnding { ended_at },
        BeginAttemptOutcome::DeadlinePassed { ended_at },
        BeginAttemptOutcome::LeaseExpired,
    ] {
        assert_eq!(settled_by(answer.clone()), (1, 1), "{answer:?}");
    }
    let not_due = BeginAttemptOutcome::NotDue { due_at: ended_at };
    assert_eq!(settled_by(not_due), (1, 0));
}

/// The runs that `out` keeps for the same begin again.
fn begun_again(out: &ClaimPassOutcome) -> Vec<Uuid> {
    out.begin_unanswered
        .iter()
        .map(|attempt| attempt.read.claimed.task_run_id)
        .collect()
}

/// The runs whose claim `out` gives back, when each is due again, and why.
fn given_back(out: &ClaimPassOutcome) -> Vec<(Uuid, ReleaseDue, ClaimReleaseReason)> {
    out.unbegun
        .iter()
        .map(|claim| (claim.claimed.task_run_id, claim.due, claim.reason))
        .collect()
}

/// An attempt whose begin got no reply waits for the same begin again. One
/// whose input was erased is released, because no child waits for it. An attempt
/// that is not due yet is released too: its begin wrote nothing.
#[test]
fn an_attempt_whose_begin_got_no_reply_is_begun_again_unless_its_input_was_erased() {
    let item = |id: Uuid, decoded_input: Option<Vec<u8>>| ReadyForBegin {
        read: read_of_a_claimed_attempt(id),
        decoded_input,
    };
    let (with_input, erased, not_due) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    let input = || Some(b"input".to_vec());
    let mut out = ClaimPassOutcome::default();

    out.begin_again(item(with_input, input()));
    out.begin_again(item(erased, None));
    let answer = BeginAttemptOutcome::NotDue {
        due_at: chrono::Utc::now(),
    };
    route_begin_outcome(1, item(not_due, input()), &answer, &mut out);

    assert_eq!(begun_again(&out), vec![with_input]);
    assert_eq!(
        given_back(&out),
        vec![
            (
                erased,
                due_after_a_failure(Duration::ZERO),
                ClaimReleaseReason::ClaimPassEndedEarly
            ),
            (not_due, ReleaseDue::AtOnce, ClaimReleaseReason::NotDue),
        ]
    );
}

/// A failed begin is sent again as it is only when no reply came. A lock wait
/// that ended is a refusal whose cause may clear.
#[tokio::test]
async fn a_failed_begin_is_sent_again_as_it_is_only_when_no_reply_came() {
    let refused_with = |code: &'static str| async move {
        let error =
            perennial_core_db::db_test_support::errors::raised_server_error(code, "refused").await;
        BeginFailure::of(&BrokerError::Statement(
            StatementFailure::StatementRefused {
                statement: "the_begin",
                cause: perennial_core_db::db::RefusalCause::Server(Box::new(error)),
            },
        ))
    };
    let not_sent = BrokerError::Statement(StatementFailure::NotSent {
        statement: "the_begin",
        cause: perennial_core_db::db::NotSentCause::ConnectionClosed,
    });
    let breach = ContractBreach::outside_its_set("task run 7", "origin", 12);
    let broken_contract = BrokerError::from(breach);

    assert_eq!(BeginFailure::of(&not_sent), BeginFailure::NoReply);
    for lock_wait_ended in ["55P03", "57014", "40P01"] {
        assert_eq!(
            refused_with(lock_wait_ended).await,
            BeginFailure::Refused(Refusal::MayClear(lock_wait_ended.to_owned())),
            "{lock_wait_ended}"
        );
    }
    // A permission, a function that is not there and a conflict with another row say
    // nothing of the row of the run.
    for of_no_row in ["42501", "42883", "23505", "23P01", "XX001"] {
        assert_eq!(
            refused_with(of_no_row).await,
            BeginFailure::Refused(Refusal::ForGood(of_no_row.to_owned())),
            "{of_no_row}"
        );
    }
    for of_the_row in ["22008", "22003", "23514", "23502"] {
        assert!(
            matches!(
                refused_with(of_the_row).await,
                BeginFailure::Refused(Refusal::ForItsRow(_))
            ),
            "{of_the_row}"
        );
    }
    assert_eq!(
        BeginFailure::of(&broken_contract),
        BeginFailure::Refused(Refusal::ForGood(BEGIN_REPLY_BROKEN.to_owned()))
    );
}

/// Two begins wait for one lock when they are steps of one workflow run, or
/// attempts of one limit key.
#[test]
fn two_begins_share_a_lock_by_their_workflow_run_or_their_limit_key() {
    let (run, other_run) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let (key, other_key) = (Uuid::from_u128(3), Uuid::from_u128(4));
    let locks = |workflow_run: Option<Uuid>, limit_key: Option<(i32, Uuid)>| BeginLocks {
        workflow_run,
        limit_key,
    };
    let step = locks(Some(run), Some((1, key)));

    assert!(step.share_one_with(locks(Some(run), None)));
    assert!(step.share_one_with(locks(Some(other_run), Some((1, key)))));
    assert!(!step.share_one_with(locks(Some(other_run), Some((1, other_key)))));
    assert!(!step.share_one_with(locks(None, Some((2, key)))));
    assert!(!locks(None, None).share_one_with(locks(None, None)));
}

/// A claim whose read or begin waited long is due again after the same time; a
/// short failure waits for the release delay.
#[test]
fn a_claim_that_waited_long_is_due_again_after_the_same_time() {
    let release_delay = ReleaseDue::After(UNHOSTED_OR_CODEC_RELEASE_DELAY);
    assert_eq!(due_after_a_failure(Duration::from_millis(3)), release_delay);
    let lock_wait = Duration::from_secs(30);
    assert_eq!(due_after_a_failure(lock_wait), ReleaseDue::After(lock_wait));
}

/// The two causes have two label texts, and no other outcome is a dropped
/// claim of these causes.
#[test]
fn a_dropped_claim_cause_has_its_own_reason_label() {
    assert_eq!(
        DroppedClaimCause::of(&BeginAttemptOutcome::SourceStateConflict)
            .map(|cause| cause.reason().as_str()),
        Some("source_state_conflict")
    );
    assert_eq!(
        DroppedClaimCause::of(&BeginAttemptOutcome::TaskAbsent)
            .map(|cause| cause.reason().as_str()),
        Some("task_absent")
    );
    assert_eq!(DroppedClaimCause::of(&BeginAttemptOutcome::LostClaim), None);
}

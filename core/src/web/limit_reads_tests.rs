//! The reads of the limits page: the list with its counts, the busiest keys
//! with their texts, and the load over time.

use std::time::Duration;

use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{json, Value};
use uuid::Uuid;

use super::db_tests::get;
use super::limit_load::{load_view, LoadView, WaitView};
use super::read_count_tests::CountedWeb;
use super::StatusCode;
use perennial_core_db::db::CorePool;
use perennial_core_durable::durable::{DurableBodyResult, DurableContext, DurableTaskRequest};
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig,
};
use perennial_core_durable::durable_test_support::run_end::durable_spec;
use perennial_core_model::core::declarations::{
    PlaceReuse, RunLimitBinding, RunLimitDeclaration, RunLimitScope, RunLimitWhenFull, WaitTarget,
};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::enqueue_task::{
    send_task, NoticeDrain, SendItemOutcome, SendMode,
};
use perennial_core_store::broker::ops::limit_load::{
    read_limit_load, BoundChange, CoolingPlace, KeyLine, LimitLoadRead, LimitSpans, LimitedSpan,
    LoadWindow, SpanRun, SpanStanding,
};
use perennial_core_store::broker::run_limits::{set_max_open, SetMaxOpenRequest};
use perennial_core_store::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendItem,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, WorkflowStartItem,
};
use perennial_core_store::workflow_engine::start_statement::{start_workflow, StartMode};

/// Sends `task_name` with `input` under `limit`.
async fn send(
    fx: &TaskSendFixture,
    task_name: &str,
    input: &Value,
    limit: DeclaredRunLimitBinding,
) -> Uuid {
    let bytes = input.to_string().into_bytes();
    let mut item = TaskSendItem::new(task_name, fx.period_14d_class, bytes);
    item.declared_run_limit = Some(limit);
    let prepared = prepare_task_send(&item, &PrepareSendConfig::default()).expect("prepare");
    let drain = NoticeDrain::LeaveInOutbox;
    let sent = send_task(
        &fx.core,
        StatementLog::Off,
        drain,
        &prepared,
        SendMode::Fresh,
    )
    .await
    .expect("send the task");
    match sent.item {
        SendItemOutcome::Sent { task_run_id, .. } => task_run_id,
        other => panic!("expected Sent, got {other:?}"),
    }
}

/// Sends a run of `tenant` whose stored input is `input`.
async fn send_of_tenant(fx: &TaskSendFixture, tenant: &Value, input: &Value) -> Uuid {
    let key = tenant.to_string();
    let limit = DeclaredRunLimitBinding::input_field("wait_per_field", "tenant", key.as_bytes());
    send(fx, "wait_per_field_task", input, limit).await
}

#[tokio::test]
async fn the_busiest_keys_show_their_text_and_the_key_with_a_line_comes_first() {
    let fx = TaskSendFixture::new().await;
    let quiet = json!(42);
    let _holds = send_of_tenant(&fx, &quiet, &json!({"tenant": 42})).await;
    let busy = json!("acme");
    for _run in 0..3 {
        let _sent = send_of_tenant(&fx, &busy, &json!({"tenant": "acme"})).await;
    }
    let other = json!("globex");
    let _wrong_input = send_of_tenant(&fx, &other, &json!({"tenant": "acme"})).await;
    let web = CountedWeb::on(fx.pool.url()).await;

    let (statements, body) = web.count("/api/run-limits/wait_per_field/keys").await;
    let (_, one) = web
        .count("/api/run-limits/wait_per_field/keys?size=1")
        .await;

    assert_eq!(statements, 2);
    let keys = body["keys"].as_array().expect("the keys");
    assert_eq!(keys[0]["key"], json!({"kind": "SHOWN", "value": "acme"}));
    assert_eq!(
        (&keys[0]["held"], &keys[0]["waiting"]),
        (&json!(1), &json!(2))
    );
    assert!(keys[0]["waits_since"].is_string(), "{body}");
    let texts: Vec<&Value> = keys[1..].iter().map(|key| &key["key"]).collect();
    assert!(texts.contains(&&json!({"kind": "SHOWN", "value": 42})));
    let refused = json!({"kind": "NOT_SHOWN", "reason": "VALUE_NOT_IN_INPUT"});
    assert!(texts.contains(&&refused), "{body}");
    assert_eq!((&body["more"], &one["more"]), (&json!(false), &json!(true)));
}

#[tokio::test]
async fn a_limit_with_no_key_in_use_is_no_unknown_limit() {
    let fx = TaskSendFixture::new().await;
    let web = CountedWeb::on(fx.pool.url()).await;

    let (_, unused) = web.count("/api/run-limits/wait_per_field/keys").await;
    let (unknown, _) = get(&web.handler, "/api/run-limits/nowhere/keys").await;

    assert_eq!(unused, json!({"kind": "NO_KEY_IN_USE"}));
    assert_eq!(unknown, StatusCode::NOT_FOUND);
}

/// The place of an ended run cools down until its reuse time, and the list
/// counts it in one statement for the page.
#[tokio::test]
async fn the_list_counts_held_cooling_and_waiting_in_one_statement() {
    let fx = TaskSendFixture::new().await;
    let reuse = || DeclaredRunLimitBinding::whole("wait_reuse");
    let ended = send(&fx, "wait_reuse_task", &json!({}), reuse()).await;
    fx.end_task_run_completed(ended, fx.period_14d_class).await;
    for tenant in ["acme", "acme", "globex"] {
        let _sent = send_of_tenant(&fx, &json!(tenant), &json!({"tenant": tenant})).await;
    }
    let web = CountedWeb::on(fx.pool.url()).await;

    let (statements, body) = web.count("/api/run-limits").await;
    let (_, keys) = web.count("/api/run-limits/wait_reuse/keys").await;
    let later = fx.advance_clock(Duration::from_secs(3_600)).await;
    let (_, after) = web.count("/api/run-limits").await;

    assert_eq!(statements, 1);
    let of = |body: &Value, name: &str| {
        let limits = body["entries"].as_array().expect("the limits");
        let limit = limits.iter().find(|limit| limit["name"] == name);
        let limit = limit.unwrap_or_else(|| panic!("{name}: {body}"));
        ["keys_in_use", "full_keys", "held", "cooling", "waiting"].map(|name| limit[name].clone())
    };
    assert_eq!(of(&body, "wait_reuse"), [1, 1, 0, 1, 0].map(|n| json!(n)));
    assert_eq!(
        of(&body, "wait_per_field"),
        [2, 2, 2, 0, 1].map(|n| json!(n))
    );
    assert_eq!(of(&body, "wait_whole"), [0, 0, 0, 0, 0].map(|n| json!(n)));
    assert_eq!(keys["keys"][0]["key"], json!({"kind": "WHOLE_LIMIT"}));
    assert_eq!(keys["keys"][0]["cooling"], 1, "{keys}");
    assert_eq!(
        of(&after, "wait_reuse"),
        [0; 5].map(|n| json!(n)),
        "{later}"
    );
}

#[tokio::test]
async fn the_load_of_every_limit_is_one_statement() {
    let fx = TaskSendFixture::new().await;
    let web = CountedWeb::on(fx.pool.url()).await;

    let (_, empty) = web.count("/api/run-limits/load").await;
    let _sent = send_of_tenant(&fx, &json!("acme"), &json!({"tenant": "acme"})).await;
    let whole = DeclaredRunLimitBinding::whole("wait_whole");
    let _sent = send(&fx, "wait_whole_task", &json!({}), whole).await;
    let (statements, body) = web.count("/api/run-limits/load").await;

    assert_eq!(empty, json!({"kind": "EMPTY"}));
    assert_eq!(statements, 1);
    let limits = body["limits"].as_array().expect("the limits");
    let names: Vec<&Value> = limits.iter().map(|limit| &limit["name"]).collect();
    assert_eq!(names, [&json!("wait_per_field"), &json!("wait_whole")]);
    assert_eq!(limits[0]["wait"], json!({"kind": "NO_CLAIM"}));
}

fn at(second: i64) -> DateTime<Utc> {
    DateTime::UNIX_EPOCH + TimeDelta::seconds(second)
}

fn span(key: u128, due: i64, claimed: Option<i64>, standing: SpanStanding) -> LimitedSpan {
    LimitedSpan {
        key_digest: Uuid::from_u128(key),
        run: SpanRun::DrawnTask,
        due_at: at(due),
        claimed_at: claimed.map(at),
        standing,
    }
}

fn ended(second: i64) -> SpanStanding {
    SpanStanding::Ended {
        ended_at: at(second),
    }
}

fn holds_from(second: i64) -> SpanStanding {
    SpanStanding::HoldsPlace {
        taken_from: at(second),
    }
}

fn line(key: u128, in_line: u32) -> KeyLine {
    KeyLine {
        key_digest: Uuid::from_u128(key),
        in_line,
    }
}

/// The load of one limit with two places for each key, with one instant for
/// each second of two minutes.
fn load_of(spans: Vec<LimitedSpan>, lines: Vec<KeyLine>) -> LoadView {
    load_with_cooling(spans, lines, Vec::new())
}

fn cools_since(key: u128, counts_from: i64) -> CoolingPlace {
    CoolingPlace {
        key_digest: Uuid::from_u128(key),
        counts_from: at(counts_from),
    }
}

fn load_with_cooling(
    spans: Vec<LimitedSpan>,
    lines: Vec<KeyLine>,
    cooling: Vec<CoolingPlace>,
) -> LoadView {
    let reuse = PlaceReuse::from_take(Duration::from_secs(50));
    load_with_reuse(reuse, spans, lines, cooling)
}

fn load_with_reuse(
    reuse: PlaceReuse,
    spans: Vec<LimitedSpan>,
    lines: Vec<KeyLine>,
    cooling: Vec<CoolingPlace>,
) -> LoadView {
    load_view(&LimitLoadRead {
        runs: 9,
        oldest_sent_at: Some(at(0)),
        as_of: at(120),
        limits: vec![LimitSpans {
            limit_name: "per_domain".to_owned(),
            max_open: 2,
            place_reuse: Some(reuse),
            spans,
            lines,
            cooling,
            changes: Vec::new(),
        }],
    })
}

/// Held, cooling, waiting and the ceiling at `second`.
fn counts(load: &LoadView, second: usize) -> (u32, u32, u32, i64) {
    let LoadView::Newest { limits, .. } = load else {
        panic!("the window has runs");
    };
    let point = &limits[0].points[second];
    (point.held, point.cooling, point.waiting, point.ceiling)
}

/// A run counts as waiting, then as held, then its place cools down until the
/// reuse time after its take.
#[test]
fn a_run_waits_holds_and_cools_over_the_time_of_the_window() {
    let load = load_of(
        vec![
            span(1, 0, Some(10), ended(30)),
            span(2, 20, Some(80), holds_from(80)),
            span(2, 100, None, SpanStanding::InLine),
            span(3, 100, None, ended(110)),
        ],
        vec![line(2, 1)],
    );

    assert_eq!(counts(&load, 5), (0, 0, 1, 2));
    assert_eq!(counts(&load, 25), (1, 0, 1, 4));
    assert_eq!(counts(&load, 59), (0, 1, 1, 4));
    assert_eq!(counts(&load, 60), (0, 0, 1, 2));
    assert_eq!(counts(&load, 105), (1, 0, 2, 4));
    assert_eq!(counts(&load, 120), (1, 0, 1, 2));
    let LoadView::Newest { limits, .. } = &load else {
        panic!("the window has runs");
    };
    assert_eq!(
        limits[0].wait,
        WaitView::Measured {
            p50_ms: 10_000,
            p99_ms: 60_000
        }
    );
}

/// A delay that counts from the end of the holder keeps the place closed for the
/// whole delay after the end, also when the run was longer than the delay.
#[test]
fn a_place_cools_down_from_the_end_of_its_run_when_the_delay_counts_from_there() {
    let load = load_with_reuse(
        PlaceReuse::from_end(Duration::from_secs(20)),
        vec![span(1, 0, Some(10), ended(60))],
        Vec::new(),
        Vec::new(),
    );

    assert_eq!(counts(&load, 59), (1, 0, 0, 2));
    assert_eq!(counts(&load, 60), (0, 1, 0, 2));
    assert_eq!(counts(&load, 79), (0, 1, 0, 2));
    assert_eq!(counts(&load, 80), (0, 0, 0, 0));
}

/// A run that waited before the read is in the line of its key now, and in no
/// row of the read: it counts for the whole time.
#[test]
fn a_waiting_run_that_the_read_does_not_hold_counts_for_the_whole_time() {
    let load = load_of(
        vec![span(1, 100, None, SpanStanding::InLine)],
        vec![line(1, 4), line(2, 5)],
    );

    assert_eq!(counts(&load, 0), (0, 0, 8, 4));
    assert_eq!(counts(&load, 99), (0, 0, 8, 4));
    assert_eq!(counts(&load, 120), (0, 0, 9, 4));
}

/// A place that a run got while it still cools down is no place in line at the
/// end; since when the run has it, no row keeps.
#[test]
fn a_live_holder_waits_until_its_place_is_free_and_leaves_the_line_now() {
    let load = load_with_cooling(
        vec![
            span(1, 10, None, holds_from(130)),
            span(1, 10, Some(90), holds_from(40)),
            span(1, 10, None, SpanStanding::NotArrived),
        ],
        Vec::new(),
        vec![cools_since(1, 80)],
    );

    assert_eq!(counts(&load, 9), (0, 0, 0, 0));
    assert_eq!(counts(&load, 39), (0, 0, 2, 2));
    // The second run is in its retry: it held its place before its last claim.
    assert_eq!(counts(&load, 40), (1, 0, 1, 2));
    assert_eq!(counts(&load, 119), (1, 1, 1, 2));
    assert_eq!(counts(&load, 120), (1, 1, 0, 2));
}

/// A place cools down after a run that ended, and the next run has it already:
/// that is one place, not two.
#[test]
fn a_cooling_place_that_the_next_run_has_already_counts_once() {
    let load = load_with_cooling(
        vec![
            span(1, 0, Some(90), ended(100)),
            span(1, 0, None, holds_from(140)),
        ],
        Vec::new(),
        vec![cools_since(1, 90)],
    );

    assert_eq!(counts(&load, 95), (1, 0, 1, 2));
    assert_eq!(counts(&load, 119), (0, 1, 1, 2));
    assert_eq!(counts(&load, 120), (0, 1, 0, 2));
}

/// The run that took the place is not in the read. The oldest takes of a key
/// are of such runs, and the place counts from its take on.
#[test]
fn a_cooling_place_of_a_run_that_the_read_does_not_hold_counts_from_its_take() {
    let load = load_with_cooling(
        vec![span(1, 0, Some(90), ended(100))],
        Vec::new(),
        vec![cools_since(1, 90), cools_since(1, 75), cools_since(2, 80)],
    );

    assert_eq!(counts(&load, 74), (0, 0, 1, 2));
    assert_eq!(counts(&load, 75), (0, 1, 1, 2));
    assert_eq!(counts(&load, 80), (0, 2, 1, 4));
    assert_eq!(counts(&load, 120), (0, 3, 0, 4));
}

/// The bound went from 1 to 4 at second 30, and to 2 at second 60.
#[test]
fn the_ceiling_has_the_bound_of_each_time() {
    let change = |second: i64, previous_max_open: i32| BoundChange {
        changed_at: at(second),
        previous_max_open,
    };
    let read = LimitLoadRead {
        runs: 9,
        oldest_sent_at: Some(at(0)),
        as_of: at(120),
        limits: vec![LimitSpans {
            limit_name: "per_domain".to_owned(),
            max_open: 2,
            place_reuse: None,
            spans: vec![span(1, 0, Some(0), holds_from(0))],
            lines: Vec::new(),
            cooling: Vec::new(),
            changes: vec![change(30, 1), change(60, 4)],
        }],
    };

    let load = load_view(&read);

    let ceilings = [0, 29, 30, 59, 60, 120].map(|second| counts(&load, second).3);
    assert_eq!(ceilings, [1, 1, 4, 4, 2, 2]);
}

/// The older runs of the read fill the start of the chart, and no number is
/// about them.
#[test]
fn a_run_before_the_drawn_time_counts_in_the_lines_only() {
    let older = LimitedSpan {
        run: SpanRun::EarlierTask,
        ..span(1, -50, Some(20), ended(30))
    };
    let load = load_of(
        vec![older.clone(), span(1, 5, Some(6), ended(7))],
        Vec::new(),
    );
    let in_line_only = load_of(vec![older.clone()], vec![line(1, 1)]);
    let gone = LimitedSpan {
        run: SpanRun::EarlierTask,
        ..span(1, -90, Some(-80), ended(-70))
    };
    let before_the_time = load_of(vec![gone], Vec::new());

    assert_eq!(counts(&load, 0), (0, 0, 1, 2));
    let LoadView::Newest { limits, .. } = &load else {
        panic!("the window has runs");
    };
    assert_eq!(limits[0].runs, 1);
    assert_eq!(
        limits[0].wait,
        WaitView::Measured {
            p50_ms: 1_000,
            p99_ms: 1_000
        }
    );
    assert_eq!(counts(&in_line_only, 0), (0, 0, 2, 2));
    let LoadView::Newest { limits, .. } = &before_the_time else {
        panic!("the window has runs");
    };
    assert!(
        limits.is_empty(),
        "nothing of the limit is in the drawn time"
    );
}

/// An ended workflow run keeps the time from which it held its place; it has
/// none when it ended in the line.
#[test]
fn an_ended_workflow_run_waits_until_its_place_and_holds_it_until_its_end() {
    let of_a_workflow = |taken: Option<i64>, end: i64| LimitedSpan {
        run: SpanRun::Workflow,
        ..span(1, 10, taken, ended(end))
    };
    let load = load_of(
        vec![of_a_workflow(Some(20), 90), of_a_workflow(None, 60)],
        Vec::new(),
    );

    assert_eq!(counts(&load, 19), (0, 0, 2, 2));
    assert_eq!(counts(&load, 20), (1, 0, 1, 2));
    assert_eq!(counts(&load, 60), (1, 0, 0, 2));
    assert_eq!(counts(&load, 90), (0, 0, 0, 0));
    let LoadView::Newest { limits, .. } = &load else {
        panic!("the window has runs");
    };
    assert_eq!((limits[0].runs, limits[0].workflow_runs), (0, 2));
    assert_eq!(limits[0].wait, WaitView::NoClaim);
}

/// The last point of the load of `limit_name` has the counts that the list
/// of the limits has, also when the read holds one run of the limit only.
/// Returns the held, the cooling and the waiting ones.
async fn the_load_ends_as_the_list(url: &str, pool: &CorePool, limit_name: &str) -> [Value; 3] {
    let web = CountedWeb::on(url).await;
    let (_, listed) = web.count("/api/run-limits").await;
    let whole = LoadWindow { drawn: 5, read: 5 };
    let one_run = LoadWindow { drawn: 1, read: 1 };

    let limits = listed["entries"].as_array().expect("the limits");
    let limit = limits
        .iter()
        .find(|limit| limit["name"] == limit_name)
        .expect("the limit");
    let of_the_list = ["held", "cooling", "waiting"].map(|name| limit[name].clone());
    for window in [whole, one_run] {
        let read = read_limit_load(pool, StatementLog::Off, window)
            .await
            .expect("the load");
        let LoadView::Newest { limits, .. } = load_view(&read) else {
            panic!("the window has runs");
        };
        let last = limits[0].points.last().expect("the last instant");
        assert_eq!(last.at, read.as_of);
        let of_the_chart = [last.held, last.cooling, last.waiting].map(|count| json!(count));
        assert_eq!(of_the_chart, of_the_list, "{window:?}");
    }
    of_the_list
}

async fn five_runs_of_two_tenants() -> TaskSendFixture {
    let fx = TaskSendFixture::new().await;
    for tenant in ["acme", "acme", "acme", "globex", "acme"] {
        let _sent = send_of_tenant(&fx, &json!(tenant), &json!({"tenant": tenant})).await;
    }
    fx
}

#[tokio::test]
async fn the_load_ends_at_the_counts_of_the_limit() {
    let fx = five_runs_of_two_tenants().await;

    assert_eq!(
        the_load_ends_as_the_list(fx.pool.url(), &fx.core, "wait_per_field").await,
        [json!(2), json!(0), json!(3)]
    );
}

/// An operator changes the bound of `wait_per_field` twice. The read gives both
/// changes with the bound before each, and no change of another limit.
#[tokio::test]
async fn the_load_reads_the_changes_of_the_bound() {
    let fx = five_runs_of_two_tenants().await;
    for (limit_name, max_open) in [
        ("wait_per_field", 3),
        ("wait_whole", 9),
        ("wait_per_field", 2),
    ] {
        let request = SetMaxOpenRequest {
            limit_name: limit_name.to_owned(),
            new_max_open: max_open,
            command_id: fx.mint_id_at_db_now().await,
            operator_reason: "test".to_owned(),
        };
        let _changed = set_max_open(&fx.core, StatementLog::Off, &request)
            .await
            .expect("the change");
    }

    let window = LoadWindow { drawn: 5, read: 5 };
    let read = read_limit_load(&fx.core, StatementLog::Off, window)
        .await
        .expect("the load");

    let limit = read
        .limits
        .iter()
        .find(|limit| limit.limit_name == "wait_per_field")
        .expect("the limit");
    let previous: Vec<i32> = limit
        .changes
        .iter()
        .map(|change| change.previous_max_open)
        .collect();
    assert_eq!((previous, limit.max_open), (vec![1, 3], 2));
}

/// One place cools down with its next holder, and one with no holder.
#[tokio::test]
async fn the_load_ends_at_the_cooling_places_of_the_limit() {
    let fx = five_runs_of_two_tenants().await;
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    client
        .batch_execute(
            "UPDATE perennial.perennial_run_limits SET place_reuse_after = interval '1 hour', \
                    place_reuse_from = 1 \
              WHERE name = 'wait_per_field'; \
             UPDATE perennial.perennial_run_limit_places p \
                SET taken_from = perennial.perennial_now() + interval '30 minutes' \
               FROM perennial.perennial_run_limit_keys k \
              WHERE k.key_digest = p.key_digest AND k.waiters > 0; \
             UPDATE perennial.perennial_run_limit_places p \
                SET holder_id = NULL, holder_kind = NULL, taken_from = NULL, \
                    reuse_from = perennial.perennial_now() + interval '30 minutes' \
               FROM perennial.perennial_run_limit_keys k \
              WHERE k.key_digest = p.key_digest AND k.waiters = 0; \
             UPDATE perennial.perennial_run_limit_keys \
                SET holders = 0, idle_from = perennial.perennial_now() + interval '30 minutes' \
              WHERE waiters = 0",
        )
        .await
        .expect("the places cool down");

    assert_eq!(
        the_load_ends_as_the_list(fx.pool.url(), &fx.core, "wait_per_field").await,
        [json!(0), json!(2), json!(3)]
    );
}

fn sends_a_step(ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move {
        let _step = ctx
            .run_task(DurableTaskRequest::new("t.step", b"1".to_vec()))
            .await?;
        Ok(DurableBodyResult::Completed(b"null".to_vec()))
    })
}

fn completes(_ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
    Box::pin(async move { Ok(DurableBodyResult::Completed(b"null".to_vec())) })
}

/// A database with one task run, sent by a step, and with the limit `flows` of
/// one place, which the workflow `dur.limited` has.
async fn harness_with_a_limited_workflow() -> GraphTestHarness {
    let binding = RunLimitBinding {
        limit_name: "flows".to_owned(),
        scope: RunLimitScope::WholeLimit,
    };
    let config = HarnessConfig::default()
        .with_run_limit(RunLimitDeclaration {
            name: "flows".to_owned(),
            initial_max_open: 1,
            place_reuse: None,
            when_full: RunLimitWhenFull::Wait,
            key_field: None,
            scope: RunLimitScope::WholeLimit,
        })
        .with_task("t.step", None)
        .with_workflow(
            durable_spec("dur.sender")
                .with_step_definitions(vec![WaitTarget::Task("t.step".to_owned())]),
        )
        .with_workflow(durable_spec("dur.limited").with_run_limit(binding));
    let h = GraphTestHarness::new(config).await;
    let _sender = h.start_graph("dur.sender", 1, b"{}").await;
    let _turn = h.durable_turn_of("dur.sender", sends_a_step).await;
    h
}

async fn start_limited(h: &GraphTestHarness) {
    let mut item =
        WorkflowStartItem::new("dur.limited", Some(1), h.workflow_class_id, b"{}".to_vec());
    item.declared_run_limit = Some(DeclaredRunLimitBinding::whole("flows"));
    let prepared = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
        .expect("a valid start");
    let _started = start_workflow(
        &h.pool,
        StatementLog::Off,
        NoticeDrain::LeaveInOutbox,
        &prepared,
        StartMode::Fresh,
    )
    .await
    .expect("the start");
}

/// The first of three workflow runs ends, and the second one gets its place. The
/// load has the first run while it held the place, and ends at the counts of now.
#[tokio::test]
async fn the_load_counts_an_ended_workflow_run_and_ends_at_the_counts_of_now() {
    let h = harness_with_a_limited_workflow().await;
    for _ in 0..3 {
        start_limited(&h).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    let _end = h.durable_turn_of("dur.limited", completes).await;

    assert_eq!(
        the_load_ends_as_the_list(h.db.url(), &h.pool, "flows").await,
        [json!(1), json!(0), json!(1)]
    );
    let window = LoadWindow { drawn: 5, read: 5 };
    let read = read_limit_load(&h.pool, StatementLog::Off, window)
        .await
        .expect("the load");
    let LoadView::Newest { limits, .. } = load_view(&read) else {
        panic!("a task run gives the time");
    };
    let flows = &limits[0];
    assert_eq!(
        (flows.name.as_str(), flows.runs, flows.workflow_runs),
        ("flows", 0, 3)
    );
    let before_the_end = flows
        .points
        .iter()
        .filter(|point| (point.held, point.waiting) == (1, 2))
        .count();
    assert!(before_the_end > 0, "{:?}", flows.points);
    h.teardown().await;
}

/// Three runs of a workflow with one place: the turn of the first one runs, and
/// the other two are in the line of the limit. The queues, the caps and the
/// seats have one moment.
#[tokio::test]
async fn the_fleet_has_the_turns_that_run_and_the_ones_that_wait_for_a_limit_place() {
    let h = harness_with_a_limited_workflow().await;
    for _ in 0..3 {
        start_limited(&h).await;
    }
    let turn = h.begin_next_wake_up_of("dur.limited").await;

    let web = CountedWeb::on(h.db.url()).await;
    let (_, fleet) = web.count("/api/fleet").await;

    let turns = |name: &str| {
        let counts = fleet["wake_ups"]["value"][name].as_array();
        let counts = counts.unwrap_or_else(|| panic!("the turns: {fleet}"));
        counts
            .iter()
            .map(|class| class["count"].as_u64())
            .collect::<Vec<_>>()
    };
    assert_eq!(turns("held"), [Some(1)]);
    assert_eq!(turns("waits_for_limit_place"), [Some(2)]);
    let busy = &fleet["busy_seats"]["value"];
    assert_eq!(busy[0]["worker_id"], json!(h.ids.worker_id), "{fleet}");
    assert_eq!((&busy[0]["busy"], &busy[1]), (&json!(1), &Value::Null));
    assert!(!turn.workflow_run_id.is_nil());
    h.teardown().await;
}

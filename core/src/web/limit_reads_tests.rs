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
use crate::broker::core_rows::StatementLog;
use crate::broker::enqueue_task::{send_task, NoticeDrain, SendItemOutcome, SendMode};
use crate::broker::ops::limit_load::{LimitLoadRead, LimitSpans, LimitedSpan};
use crate::core::history::enqueue::{
    prepare_task_send, DeclaredRunLimitBinding, PrepareSendConfig, TaskSendItem,
};
use crate::test_support::task_send_fixture::TaskSendFixture;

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

fn span(key: u128, due: i64, claimed: Option<i64>, ended: Option<i64>) -> LimitedSpan {
    LimitedSpan {
        key_digest: Uuid::from_u128(key),
        due_at: at(due),
        claimed_at: claimed.map(at),
        ended_at: ended.map(at),
    }
}

/// A run counts as waiting, then as held, then its place cools down until the
/// reuse time after its take.
#[test]
fn a_run_waits_holds_and_cools_over_the_time_of_the_window() {
    let read = LimitLoadRead {
        runs: 9,
        oldest_sent_at: Some(at(0)),
        as_of: at(120),
        limits: vec![LimitSpans {
            limit_name: "per_domain".to_owned(),
            max_open: 2,
            place_reuse: Duration::from_secs(50),
            spans: vec![
                span(1, 0, Some(10), Some(30)),
                span(2, 20, Some(80), None),
                span(2, 100, None, None),
                span(3, 100, None, Some(110)),
            ],
        }],
    };

    let LoadView::Newest { limits, .. } = load_view(&read) else {
        panic!("the window has runs");
    };

    // One instant for each second.
    let counts = |second: usize| {
        let point = &limits[0].points[second];
        (point.held, point.cooling, point.waiting, point.ceiling)
    };
    assert_eq!(counts(5), (0, 0, 1, 2));
    assert_eq!(counts(25), (1, 0, 1, 4));
    assert_eq!(counts(59), (0, 1, 1, 4));
    assert_eq!(counts(60), (0, 0, 1, 2));
    assert_eq!(counts(105), (1, 0, 2, 4));
    assert_eq!(counts(120), (1, 0, 1, 2));
    assert_eq!(
        limits[0].wait,
        WaitView::Measured {
            p50_ms: 10_000,
            p99_ms: 60_000
        }
    );
}

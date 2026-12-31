//! The fires of a schedule over the web: a fired run, a refused fire time, the
//! coming fire times, and the statements of the read.

use std::time::Duration;

use serde_json::json;

use super::db_tests::{get, send_plain_task};
use super::read_count_tests::CountedWeb;
use super::StatusCode;
use perennial_core_model::core::config::{IntervalSchedule, SchedulePattern};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::schedules::{
    create_data_schedule, fire_schedule_slot, CreateDataScheduleOutcome, CreateDataScheduleRequest,
    ScheduleTarget,
};
use perennial_core_store::test_support::task_send_fixture::TaskSendFixture;

const SINCE: &str = "since=2020-01-01T00:00:00Z";

/// `BEGIN`, the schedule name, the period leaves and the classes of both run
/// families, the refused fires, and `ROLLBACK`.
const FIXED_STATEMENTS: u64 = 8;
/// A savepoint, the read of the leaf, and the release of the savepoint.
const STATEMENTS_PER_LEAF: u64 = 3;

/// The run leaves that a window with an old start meets: every open period of
/// the two run families, and the one leaf of each class kept forever. Their
/// number follows the calendar.
async fn run_leaves(fx: &TaskSendFixture) -> u64 {
    let client = perennial_core_store::test_support::connect(fx.pool.url()).await;
    let leaves: i64 = client
        .query_one(
            "SELECT (SELECT count(*) FROM perennial.perennial_partition_ranges p \
                      JOIN perennial.perennial_retention_classes c USING (retention_class_id) \
                     WHERE c.family IN (1, 2) AND c.kind = 1 AND p.state IN (1, 2, 5)) \
                  + (SELECT count(*) FROM perennial.perennial_retention_classes \
                      WHERE family IN (1, 2) AND kind <> 1)",
            &[],
        )
        .await
        .expect("count the run leaves")
        .get(0);
    u64::try_from(leaves).expect("a count")
}

/// A schedule `name` that sends `task_name` each minute; its id.
async fn each_minute(fx: &TaskSendFixture, name: &str, task_name: &str) -> i32 {
    let request = CreateDataScheduleRequest {
        name: name.to_owned(),
        command_id: fx.mint_id_at_db_now().await,
        operator_reason: "test".to_owned(),
        pattern: SchedulePattern::Interval(IntervalSchedule {
            every: Duration::from_secs(60),
        }),
        timezone: "UTC".to_owned(),
        target: ScheduleTarget::Task {
            task_name: task_name.to_owned(),
            priority: None,
            deadline_after: None,
        },
        plain_input: b"{}".to_vec(),
        retention_class_id: fx.period_14d_class,
        catch_up: 1,
    };
    let created = create_data_schedule(&fx.core, StatementLog::Off, &request, None)
        .await
        .expect("create the schedule");
    match created {
        CreateDataScheduleOutcome::Applied {
            schedule_name_id, ..
        } => schedule_name_id,
        other => panic!("expected a new schedule, got {other:?}"),
    }
}

async fn fire_after_a_minute(fx: &TaskSendFixture, schedule: i32) {
    let _now = fx.advance_clock(Duration::from_secs(65)).await;
    let _fired = fire_schedule_slot(&fx.core, StatementLog::Off, None, schedule, 32)
        .await
        .expect("fire the schedule");
}

#[tokio::test]
async fn a_fired_run_is_listed_with_its_state_and_a_steady_count() {
    let fx = TaskSendFixture::new().await;
    let schedule = each_minute(&fx, "minutely", "plain_task").await;
    fire_after_a_minute(&fx, schedule).await;
    let web = CountedWeb::on(fx.pool.url()).await;
    let path = format!("/api/schedules/minutely/fires?{SINCE}");

    let (one_fire, body) = web.count(&path).await;
    fire_after_a_minute(&fx, schedule).await;
    let _other = send_plain_task(&fx).await;
    let (two_fires, both) = web.count(&path).await;

    let fire = &body["entries"][0];
    assert_eq!(fire["kind"], "FIRED", "{body}");
    assert_eq!(fire["target_name"], "plain_task", "{body}");
    assert_eq!(fire["fired_by"], "SCHEDULER", "{body}");
    assert_eq!(fire["run"], json!({"kind": "OPEN", "state": "WAITING"}));
    assert_eq!(both["entries"].as_array().map(Vec::len), Some(2), "{both}");
    let expected = FIXED_STATEMENTS + STATEMENTS_PER_LEAF * run_leaves(&fx).await;
    assert_eq!((one_fire, two_fires), (expected, expected));
}

#[tokio::test]
async fn a_refused_fire_time_is_listed_with_its_cause() {
    let fx = TaskSendFixture::new().await;
    let schedule = each_minute(&fx, "refused", "wait_per_field_task").await;
    fire_after_a_minute(&fx, schedule).await;
    let web = CountedWeb::on(fx.pool.url()).await;

    let (_, body) = web
        .count(&format!("/api/schedules/refused/fires?{SINCE}"))
        .await;

    let fire = &body["entries"][0];
    assert_eq!(fire["kind"], "REFUSED", "{body}");
    assert_eq!(fire["cause"], "LIMIT_KEY_INVALID", "{body}");
}

#[tokio::test]
async fn a_fire_list_needs_a_start_and_a_known_schedule() {
    let fx = TaskSendFixture::new().await;
    let web = CountedWeb::on(fx.pool.url()).await;

    let (no_start, _) = get(&web.handler, "/api/schedules/nowhere/fires").await;
    let (no_time, _) = get(&web.handler, "/api/schedules/nowhere/fires?since=today").await;
    let unknown = format!("/api/schedules/nowhere/fires?{SINCE}");
    let (not_registered, body) = get(&web.handler, &unknown).await;

    assert_eq!(no_start, StatusCode::BAD_REQUEST);
    assert_eq!(no_time, StatusCode::BAD_REQUEST);
    assert_eq!(not_registered, StatusCode::NOT_FOUND, "{body}");
}

#[tokio::test]
async fn the_schedule_list_gives_the_coming_fire_times_that_a_request_asks_for() {
    let fx = TaskSendFixture::new().await;
    let _schedule = each_minute(&fx, "minutely", "plain_task").await;
    let web = CountedWeb::on(fx.pool.url()).await;

    let (statements, three) = web.count("/api/schedules?next_fires=3").await;
    let (same_statements, none) = web.count("/api/schedules").await;
    let (too_many, _) = get(&web.handler, "/api/schedules?next_fires=51").await;

    let schedule = &three["entries"][0];
    let times = schedule["next_fires"].as_array().expect("the fire times");
    assert_eq!(times.len(), 3, "{three}");
    assert_eq!(times[0], schedule["next_fire_at"]);
    assert_eq!(none["entries"][0]["next_fires"], json!([]), "{none}");
    assert_eq!(statements, same_statements);
    assert_eq!(too_many, StatusCode::BAD_REQUEST);
}

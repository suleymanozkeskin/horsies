//! The schedule fire of a step of a test runtime, on PostgreSQL.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, NaiveTime, Utc};
use serde_json::json;
use uuid::Uuid;

use super::tests::{app_call, definitions, end_outcome, idle, runtime_with, ECHO};
use super::*;
use crate::check::{
    DeclaredCodeSchedule, DeclaredNumber, DeclaredQueue, DeclaredQueueCap, DeclaredRetention,
    DeclaredRunLimit, DeclaredScheduleTarget, DeclaredTargetRetention, DeclaredTaskPlacement,
    DefinitionSite,
};
use crate::client::operation_tests::wire_support::answered;
use perennial_core_model::core::declarations::AppCodec;
use perennial_core_model::core::declarations::{RunLimitBinding, RunLimitScope, RunLimitWhenFull};
use perennial_core_model::core::value_codec::{CodecContext, ValueCodec};
use perennial_core_model::core::{IntervalSchedule, SchedulePattern};
use perennial_core_store::test_support::TestDatabase;

const SCHEDULE_NAME: &str = "every.minute";
const SCHEDULE_INPUT: &[u8] = b"\"scheduled\"";
const ONE_MINUTE: Duration = Duration::from_secs(60);
const ONE_HOUR: Duration = Duration::from_secs(3_600);

fn every_minute_schedule() -> DeclaredCodeSchedule {
    DeclaredCodeSchedule {
        name: SCHEDULE_NAME.to_owned(),
        target: DeclaredScheduleTarget::Task {
            task_name: ECHO.to_owned(),
            priority: None,
            deadline_after_micros: None,
            retention: DeclaredTargetRetention::Resolved(DeclaredRetention::Days(14.into())),
        },
        pattern_text: r#"{"kind":"interval","every":"PT1M"}"#.to_owned(),
        time_zone: "UTC".to_owned(),
        catch_up: 1.into(),
        input: SCHEDULE_INPUT.to_vec(),
        site: DefinitionSite::NotCaptured,
    }
}

async fn task_run_ids(database: &TestDatabase) -> Vec<Uuid> {
    database
        .client()
        .query(
            "SELECT id FROM perennial.perennial_task_runs ORDER BY id",
            &[],
        )
        .await
        .expect("read the task runs")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// A schedule that is not due on the test clock fires nothing; once the
/// clock passes its next fire time, the next step fires it and the same
/// steps run the fired task to its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_schedule_that_is_due_on_the_test_clock_fires_at_the_next_step_and_its_task_run_ends() {
    let database = TestDatabase::create_empty().await;
    let mut inputs = definitions();
    inputs.definitions.code_schedules =
        crate::check::DeclaredCodeSchedules::test_set(vec![every_minute_schedule()]);
    let runtime = runtime_with(inputs, &database).await;

    idle(&runtime).await;
    assert!(
        task_run_ids(&database).await.is_empty(),
        "no slot is due before the clock moves"
    );

    runtime
        .clock()
        .advance(ONE_MINUTE * 2)
        .await
        .expect("the clock advances");
    idle(&runtime).await;
    let runs = task_run_ids(&database).await;
    assert_eq!(runs.len(), 1, "one slot fires (catch up 1): {runs:?}");
    assert!(
        end_outcome(&database, runs[0]).await.is_some(),
        "the task run of the fire ended"
    );
    runtime.close().await.expect("close");
}

/// A runtime on `database` with one schedule of the pattern `pattern_text`,
/// which catches up on `catch_up` fire times.
async fn runtime_with_schedule(
    database: &TestDatabase,
    pattern_text: &str,
    catch_up: i64,
) -> TestRuntime {
    let mut inputs = definitions();
    inputs.definitions.code_schedules =
        crate::check::DeclaredCodeSchedules::test_set(vec![DeclaredCodeSchedule {
            pattern_text: pattern_text.to_owned(),
            catch_up: catch_up.into(),
            ..every_minute_schedule()
        }]);
    runtime_with(inputs, database).await
}

/// The causes of the refused fires, the oldest fire time first.
async fn refused_fires(database: &TestDatabase) -> Vec<i16> {
    database
        .client()
        .query(
            "SELECT refusal_cause FROM perennial.perennial_schedule_fire_refusals ORDER BY fire_time",
            &[],
        )
        .await
        .expect("read the refused fires")
        .iter()
        .map(|row| row.get(0))
        .collect()
}

/// A move over a week passes one fire time on each day. A schedule that catches
/// up on them fires each one, as on a worker that opened each day.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_schedule_fires_on_each_day_that_a_clock_move_passed() {
    let database = TestDatabase::create_empty().await;
    let every_day = r#"{"kind":"interval","every":"P1D"}"#;
    let runtime = runtime_with_schedule(&database, every_day, 7).await;
    runtime
        .clock()
        .advance(7 * 24 * ONE_HOUR)
        .await
        .expect("the clock advances");
    idle(&runtime).await;
    let runs = task_run_ids(&database).await;
    assert_eq!(
        (runs.len(), refused_fires(&database).await),
        (7, Vec::new()),
        "each day of the week has its run"
    );
    runtime.close().await.expect("close");
}

/// The time from `now` to the noon of the next day.
fn to_the_next_noon(now: DateTime<Utc>) -> Duration {
    let noon = NaiveTime::from_hms_opt(12, 0, 0).expect("noon is a time of day");
    let day = now.date_naive() + chrono::Duration::days(1);
    (day.and_time(noon).and_utc() - now)
        .to_std()
        .expect("the noon is ahead")
}

/// Pauses or resumes the schedule with the call `op`.
async fn command_the_schedule(runtime: &TestRuntime, op: &str) {
    let args = json!({"name": SCHEDULE_NAME, "reason": "the test asks for it"});
    let _answer = answered(app_call(runtime, op, args, &[]).await);
}

/// Pauses a schedule that fires at 20:00 at a noon, resumes it `pause` later, and
/// gives the count of its new runs and the causes of its refused fires.
async fn fires_of_a_pause_from_noon(pause: Duration) -> (usize, Vec<i16>) {
    let database = TestDatabase::create_empty().await;
    let at_20 = r#"{"kind":"daily","time":"20:00:00"}"#;
    let runtime = runtime_with_schedule(&database, at_20, 1).await;
    let clock = runtime.clock();
    let now = clock.now().await.expect("read the clock");
    let _noon = clock
        .advance(to_the_next_noon(now))
        .await
        .expect("the clock advances to a noon");
    idle(&runtime).await;
    let runs_before = task_run_ids(&database).await.len();

    command_the_schedule(&runtime, "pause_schedule").await;
    let _resumed_at = clock
        .advance(pause)
        .await
        .expect("the clock advances over the pause");
    command_the_schedule(&runtime, "resume_schedule").await;
    idle(&runtime).await;
    let runs = task_run_ids(&database).await.len();
    let refused = refused_fires(&database).await;
    runtime.close().await.expect("close");
    (runs - runs_before, refused)
}

/// A worker closes a day at night. A fire time that passed in a pause fires on its
/// day, and also after it: the fire opens the day again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fire_time_that_passed_in_a_pause_fires_on_its_day_and_after_it() {
    assert_eq!(
        fires_of_a_pause_from_noon(9 * ONE_HOUR).await,
        (1, Vec::new()),
        "resumed at 21:00 of the same day"
    );
    assert_eq!(
        fires_of_a_pause_from_noon(20 * ONE_HOUR).await,
        (1, Vec::new()),
        "resumed at 08:00 of the next day"
    );
}

/// The refusal that `create` answers for `inputs`: the codes of its check
/// problems. The runtime is never built.
async fn refused_codes(
    inputs: TestRuntimeInputs,
    database: &TestDatabase,
) -> Vec<crate::check::CheckProblemCode> {
    use crate::testing::refusal::CreateRefusal;

    let Err(error) = TestRuntime::create(inputs, database.url()).await else {
        panic!("the definitions are refused");
    };
    let CreateRefusal::InvalidConfig(invalid) = error.into_refusal() else {
        panic!("the check refuses the definitions as InvalidConfig");
    };
    invalid
        .problems
        .problems()
        .iter()
        .map(|problem| problem.code)
        .collect()
}

/// A schedule time zone that is no IANA name is refused by `create` as
/// `TIME_ZONE_UNKNOWN`; the core never panics at registration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_schedule_time_zone_that_is_no_iana_name_is_refused_by_create() {
    use crate::check::CheckProblemCode;

    let database = TestDatabase::create_empty().await;
    for time_zone in ["Nope/Zone", "+05:00", "europe/berlin", ""] {
        let mut inputs = definitions();
        let mut schedule = every_minute_schedule();
        schedule.time_zone = time_zone.to_owned();
        inputs.definitions.code_schedules =
            crate::check::DeclaredCodeSchedules::test_set(vec![schedule]);
        let codes = refused_codes(inputs, &database).await;
        assert!(
            codes.contains(&CheckProblemCode::TimeZoneUnknown),
            "time zone {time_zone:?}: {codes:?}"
        );
    }
}

/// A queue priority outside 1 to 100 is refused by `create` as
/// `VALUE_OUT_OF_BOUND`, also a priority that no 16-bit or 64-bit integer
/// holds and a number with a fraction; the core never panics at
/// registration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queue_priority_outside_1_to_100_is_refused_by_create() {
    use crate::check::CheckProblemCode;

    let database = TestDatabase::create_empty().await;
    let priorities = [
        DeclaredNumber::Whole(-1),
        DeclaredNumber::Whole(0),
        DeclaredNumber::Whole(101),
        DeclaredNumber::Whole(i64::from(i16::MAX) + 1),
        DeclaredNumber::Whole(i64::MAX),
        DeclaredNumber::WholeOutside64Bits {
            sign: crate::check::DeclaredSign::Positive,
            text: "18446744073709551616".to_owned(),
        },
        DeclaredNumber::NotWhole {
            text: "1.5".to_owned(),
        },
    ];
    for priority in priorities {
        let mut inputs = definitions();
        inputs.definitions.queues = vec![DeclaredQueue {
            name: "default".to_owned(),
            priority: priority.clone(),
            cap: DeclaredQueueCap::Unlimited,
            site: DefinitionSite::NotCaptured,
        }];
        let codes = refused_codes(inputs, &database).await;
        assert_eq!(
            codes,
            vec![CheckProblemCode::ValueOutOfBound],
            "priority {priority}: one problem for one cause"
        );
    }
}

/// A queue that names no priority of its own (the one default queue) has the
/// default queue priority, which the check accepts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_default_queue_has_the_default_queue_priority() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_with(definitions(), &database).await;
    let stored: i16 = database
        .client()
        .query_one(
            "SELECT priority FROM perennial.perennial_queues WHERE name = 'default'",
            &[],
        )
        .await
        .expect("read the default queue")
        .get(0);
    assert_eq!(
        stored, 50,
        "the API model fixes the default queue priority at 50"
    );
    runtime.close().await.expect("close");
}

/// A codec that masks every byte: the encoded schedule input has the 0x01
/// header, so the test runtime scheduler decodes it only with the app codec.
struct MaskCodec;

impl ValueCodec for MaskCodec {
    fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
        data.iter().map(|byte| byte ^ 0x5a).collect()
    }

    fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
        Some(data.iter().map(|byte| byte ^ 0x5a).collect())
    }
}

/// The test runtime scheduler uses the app codec: a schedule whose target
/// task has an input-field run limit fires its stored coded input.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_test_runtime_scheduler_decodes_its_stored_input_with_the_app_codec() {
    let database = TestDatabase::create_empty().await;
    let mut inputs = definitions();
    const KEYED_LIMIT: &str = "test.lim.tenant";
    inputs.definitions.run_limits.push(DeclaredRunLimit {
        name: KEYED_LIMIT.to_owned(),
        initial_max_open: 1.into(),
        place_reuse: None,
        when_full: RunLimitWhenFull::Wait,
        key_field: Some("tenant".to_owned()),
        scope: RunLimitScope::InputField,
        site: DefinitionSite::NotCaptured,
    });
    let echo = inputs
        .definitions
        .tasks
        .iter_mut()
        .find(|task| task.name == ECHO)
        .expect("the echo task");
    let DeclaredTaskPlacement::Queued { run_limit, .. } = &mut echo.placement else {
        panic!("the echo task is a queued task");
    };
    *run_limit = Some(RunLimitBinding {
        limit_name: KEYED_LIMIT.to_owned(),
        scope: RunLimitScope::InputField,
    });
    let mut schedule = every_minute_schedule();
    schedule.input = br#"{"tenant":"acme"}"#.to_vec();
    inputs.definitions.code_schedules =
        crate::check::DeclaredCodeSchedules::test_set(vec![schedule]);
    inputs.code.codec = AppCodec::Codec(Arc::new(MaskCodec) as Arc<dyn ValueCodec>);
    let runtime = runtime_with(inputs, &database).await;

    runtime
        .clock()
        .advance(ONE_MINUTE * 2)
        .await
        .expect("the clock advances");
    idle(&runtime).await;
    let runs = task_run_ids(&database).await;
    assert_eq!(runs.len(), 1, "the keyed schedule fires one slot: {runs:?}");
    let stored_digest: Option<Uuid> = database
        .client()
        .query_one(
            "SELECT limit_key_digest FROM perennial.perennial_task_runs WHERE id = $1",
            &[&runs[0]],
        )
        .await
        .expect("read the limit key digest")
        .get(0);
    assert_eq!(
        stored_digest,
        Some(
            perennial_core_store::history::enqueue::DeclaredRunLimitBinding::input_field(
                KEYED_LIMIT,
                "tenant",
                br#""acme""#,
            )
            .limit_key_digest
        )
    );
    runtime.close().await.expect("close");
}

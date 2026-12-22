//! The worker facts and the run limit names of the worker and run limit
//! views. The worker facts come from the operations read
//! (`broker::ops::worker_facts`); this module gives them their JSON form: a
//! worker's liveness, drain request, seats and child processes as closed
//! types, so a view never decodes a smallint code.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::broker::core_rows::{checkout_batch, column, query_on, StatementLog};
use crate::broker::ops::worker_facts as ops;
use crate::broker::BrokerError;
use crate::core::task::ExecutionMode;
use crate::db::{CorePool, ParameterType, TypedStatement};
use crate::worker::worker_state as stored;

use super::time_text::utc;

static LIST_RUN_LIMIT_NAMES: TypedStatement = TypedStatement::new(
    "web_list_run_limit_names",
    "SELECT name FROM horsies.horsies_run_limits \
      WHERE name > $1 ORDER BY name LIMIT $2",
    &[ParameterType::Text, ParameterType::Int8],
);

/// Where a worker stands, from its row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum WorkerLiveness {
    /// Beating, and no drain was asked.
    Live,
    /// Beating; a drain was requested.
    Draining {
        #[serde(serialize_with = "utc")]
        requested_at: DateTime<Utc>,
    },
    /// It finished a clean drain and wrote its own stop; it holds nothing.
    Stopped {
        #[serde(serialize_with = "utc")]
        stopped_at: DateTime<Utc>,
    },
    /// The reaper declared it dead; entries of it may still wait for the
    /// reaper.
    Dead {
        #[serde(serialize_with = "utc")]
        dead_at: DateTime<Utc>,
    },
}

impl From<ops::WorkerStateOfRow> for WorkerLiveness {
    fn from(state: ops::WorkerStateOfRow) -> Self {
        match state {
            ops::WorkerStateOfRow::Live => Self::Live,
            ops::WorkerStateOfRow::DrainRequested { requested_at } => {
                Self::Draining { requested_at }
            }
            ops::WorkerStateOfRow::Stopped { stopped_at } => Self::Stopped { stopped_at },
            ops::WorkerStateOfRow::DeclaredDead { dead_at } => Self::Dead { dead_at },
        }
    }
}

/// What one child process of a worker is doing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum ChildState {
    Serving,
    /// Closed with healthy occupants finishing; no drain clock runs.
    Closing,
    /// Closed with a stuck occupant; the drain clock runs to its deadline.
    Draining,
    /// Killed; its exit is not seen yet.
    Killed,
}

impl From<stored::ChildState> for ChildState {
    fn from(state: stored::ChildState) -> Self {
        match state {
            stored::ChildState::Serving => Self::Serving,
            stored::ChildState::Closing => Self::Closing,
            stored::ChildState::Draining => Self::Draining,
            stored::ChildState::Killed => Self::Killed,
        }
    }
}

/// The drain clock of a child process: a draining child has its running
/// clock, every other child has none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum ChildDrain {
    NoDrainClock,
    /// The clock runs since `started_at`; the worker kills the child at
    /// `deadline` at the latest.
    Running {
        #[serde(serialize_with = "utc")]
        started_at: DateTime<Utc>,
        #[serde(serialize_with = "utc")]
        deadline: DateTime<Utc>,
    },
}

impl From<stored::ChildDrainClock> for ChildDrain {
    fn from(drain: stored::ChildDrainClock) -> Self {
        match drain {
            stored::ChildDrainClock::NoDrainClock => Self::NoDrainClock,
            stored::ChildDrainClock::Running {
                started_at,
                deadline,
            } => Self::Running {
                started_at,
                deadline,
            },
        }
    }
}

/// The state of the worker's metrics endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum TelemetryState {
    Off,
    Binding,
    Serving,
    Down,
}

impl From<stored::TelemetryState> for TelemetryState {
    fn from(state: stored::TelemetryState) -> Self {
        match state {
            stored::TelemetryState::Off => Self::Off,
            stored::TelemetryState::Binding => Self::Binding,
            stored::TelemetryState::Serving => Self::Serving,
            stored::TelemetryState::Down => Self::Down,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ChildFacts {
    pub pid: i32,
    pub mode: ExecutionMode,
    pub state: ChildState,
    pub occupants: i16,
    pub stuck: i16,
    pub drain: ChildDrain,
}

/// The seats of a worker by mode, and the seats out of service.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct SeatFacts {
    pub isolated: u32,
    pub shared_async: u32,
    pub shared_thread: u32,
    pub down: u32,
}

/// What the worker's last snapshot says.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct SnapshotFacts {
    #[serde(serialize_with = "utc")]
    pub snapshot_at: DateTime<Utc>,
    pub hostname: String,
    pub pid: i32,
    pub memory_bytes: Option<i64>,
    pub children_memory_bytes: Option<i64>,
    pub cpu_millicores: Option<i32>,
    pub attempts_running: u32,
    pub attempts_claimed: u32,
    pub wake_ups_running: u32,
    pub seats: SeatFacts,
    pub telemetry: TelemetryState,
    pub profile_name: Option<String>,
    pub queues: Vec<String>,
    pub child_process_count: u32,
    pub children: Vec<ChildFacts>,
    pub tasks_without_body: Vec<String>,
    pub tasks_without_body_count: u32,
}

/// One worker: its row, and its last snapshot when it wrote one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct WorkerFacts {
    pub worker_id: i32,
    #[serde(serialize_with = "utc")]
    pub started_at: DateTime<Utc>,
    #[serde(serialize_with = "utc")]
    pub last_beat_at: DateTime<Utc>,
    pub liveness: WorkerLiveness,
    pub snapshot: Option<SnapshotFacts>,
}

/// The workers, by worker id, with the database time of the read.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct WorkerFactsRead {
    pub workers: Vec<WorkerFacts>,
    #[serde(serialize_with = "utc")]
    pub database_time: DateTime<Utc>,
    /// How long the web server waited for the answer to the read of the clock,
    /// with the checkout of its connection.
    pub database_round_trip_ms: f64,
}

/// Whether the list holds the workers that the reaper declared dead.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeadWorkers {
    Included,
    Left,
}

fn snapshot_view(snapshot: &ops::SnapshotFacts) -> SnapshotFacts {
    SnapshotFacts {
        snapshot_at: snapshot.snapshot_at,
        hostname: snapshot.hostname.clone(),
        pid: snapshot.pid,
        memory_bytes: snapshot.memory_bytes,
        children_memory_bytes: snapshot.children_memory_bytes,
        cpu_millicores: snapshot.cpu_millicores,
        attempts_running: snapshot.attempts_running,
        attempts_claimed: snapshot.attempts_claimed,
        wake_ups_running: snapshot.wake_ups_running,
        seats: SeatFacts {
            isolated: snapshot.seats.isolated,
            shared_async: snapshot.seats.shared_async,
            shared_thread: snapshot.seats.shared_thread,
            down: snapshot.seats.down,
        },
        telemetry: snapshot.telemetry.into(),
        profile_name: snapshot.profile.clone(),
        queues: snapshot.queues.clone(),
        child_process_count: snapshot.child_process_count,
        children: snapshot
            .child_processes
            .iter()
            .map(|child| ChildFacts {
                pid: child.pid,
                mode: child.mode,
                state: child.state.into(),
                occupants: child.occupants,
                stuck: child.stuck_occupants,
                drain: child.drain.into(),
            })
            .collect(),
        tasks_without_body: snapshot.tasks_without_body.clone(),
        tasks_without_body_count: snapshot.tasks_without_body_count,
    }
}

fn is_listed(liveness: WorkerLiveness, dead: DeadWorkers) -> bool {
    match (liveness, dead) {
        (WorkerLiveness::Dead { .. } | WorkerLiveness::Stopped { .. }, DeadWorkers::Left) => false,
        (WorkerLiveness::Dead { .. } | WorkerLiveness::Stopped { .. }, DeadWorkers::Included)
        | (WorkerLiveness::Live | WorkerLiveness::Draining { .. }, _) => true,
    }
}

/// The JSON form of the operations read, by worker id. Pure.
pub(crate) fn worker_facts_view(
    read: &ops::WorkerFactsRead,
    dead: DeadWorkers,
    database_time: DateTime<Utc>,
    database_round_trip: Duration,
) -> WorkerFactsRead {
    let mut workers: Vec<WorkerFacts> = read
        .workers
        .iter()
        .map(|entry| match entry {
            ops::WorkerEntry::Reported(worker) => WorkerFacts {
                worker_id: worker.worker_id,
                started_at: worker.started_at,
                last_beat_at: worker.last_beat_at,
                liveness: worker.state.into(),
                snapshot: Some(snapshot_view(&worker.snapshot)),
            },
            ops::WorkerEntry::NotYetReported(worker) => WorkerFacts {
                worker_id: worker.worker_id,
                started_at: worker.started_at,
                last_beat_at: worker.last_beat_at,
                liveness: worker.state.into(),
                snapshot: None,
            },
        })
        .filter(|worker| is_listed(worker.liveness, dead))
        .collect();
    workers.sort_by_key(|worker| worker.worker_id);
    WorkerFactsRead {
        workers,
        database_time,
        database_round_trip_ms: database_round_trip.as_secs_f64() * 1_000.0,
    }
}

/// The row limit of the statement that lists `size` names: one more than
/// `size`, so that the caller sees whether another page follows. Pure.
///
/// Errors: [`BrokerError::HistoryReadContract`] for a size that the statement
/// cannot count; the web bounds a page far below that, so no size is cut to
/// the largest limit.
fn names_statement_limit(size: usize) -> Result<i64, BrokerError> {
    size.checked_add(1)
        .and_then(|limit| i64::try_from(limit).ok())
        .ok_or_else(|| {
            BrokerError::HistoryReadContract(format!(
                "a page of {size} run limit names does not fit the statement limit"
            ))
        })
}

/// The names of up to `size` run limits after `after`, in name order.
///
/// Errors: a failed statement or a row that does not decode.
pub(crate) async fn list_run_limit_names(
    pool: &CorePool,
    log: StatementLog,
    after: &str,
    size: usize,
) -> Result<Vec<String>, BrokerError> {
    let limit = names_statement_limit(size)?;
    let deadline = pool.caller_work_deadline();
    let mut conn = checkout_batch(pool, &LIST_RUN_LIMIT_NAMES, deadline).await?;
    let rows = query_on(
        &mut conn,
        log,
        &LIST_RUN_LIMIT_NAMES
            .bind()
            .value(&after)
            .value(&limit)
            .finish(),
        deadline,
    )
    .await?;
    let mut names = Vec::with_capacity(rows.len());
    for row in &rows {
        names.push(column(row, &LIST_RUN_LIMIT_NAMES, "name")?);
    }
    Ok(names)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::python_text::pydantic_json_utc;

    const ROUND_TRIP: Duration = Duration::from_micros(800);

    /// When the drain clock of the draining child of the test snapshot
    /// started, in seconds after the base time of [`at`].
    const DRAIN_STARTED_AT_SECONDS: i64 = 100;

    /// The deadline of that drain clock, in seconds after the base time.
    const DRAIN_DEADLINE_SECONDS: i64 = 400;

    /// The statement lists one name more than the page; a size that the
    /// statement cannot count is refused, never cut to the largest limit.
    #[test]
    fn a_page_size_that_the_statement_cannot_count_is_refused_and_never_cut() {
        assert_eq!(names_statement_limit(0).expect("a page"), 1);
        assert_eq!(names_statement_limit(100).expect("a page"), 101);
        assert!(matches!(
            names_statement_limit(usize::MAX),
            Err(BrokerError::HistoryReadContract(_))
        ));
    }

    #[test]
    fn a_liveness_serializes_with_its_kind_and_its_time() {
        let at = DateTime::from_timestamp(1_800_000_000, 0).expect("a time");
        let live = serde_json::to_string(&WorkerLiveness::Live).expect("json");
        assert_eq!(live, r#"{"kind":"live"}"#);
        let draining =
            serde_json::to_string(&WorkerLiveness::Draining { requested_at: at }).expect("json");
        assert!(
            draining.starts_with(r#"{"kind":"draining","requested_at":"#),
            "{draining}"
        );
    }

    fn unreported(worker_id: i32, state: ops::WorkerStateOfRow) -> ops::UnreportedWorker {
        let at = DateTime::from_timestamp(1_800_000_000, 0).expect("a time");
        ops::UnreportedWorker {
            worker_id,
            state,
            started_at: at,
            last_beat_at: at,
        }
    }

    #[test]
    fn a_worker_with_no_snapshot_lists_without_one_and_the_dead_follow_the_flag() {
        let at = DateTime::from_timestamp(1_800_000_000, 0).expect("a time");
        let read = ops::WorkerFactsRead {
            workers: vec![
                ops::WorkerEntry::NotYetReported(unreported(
                    2,
                    ops::WorkerStateOfRow::DeclaredDead { dead_at: at },
                )),
                ops::WorkerEntry::NotYetReported(unreported(1, ops::WorkerStateOfRow::Live)),
            ],
        };
        let left = worker_facts_view(&read, DeadWorkers::Left, at, ROUND_TRIP);
        assert_eq!(left.workers.len(), 1);
        assert_eq!(left.workers[0].worker_id, 1);
        assert!(left.workers[0].snapshot.is_none());
        let included = worker_facts_view(&read, DeadWorkers::Included, at, ROUND_TRIP);
        let ids: Vec<i32> = included.workers.iter().map(|w| w.worker_id).collect();
        assert_eq!(ids, vec![1, 2]);
    }

    fn at(seconds: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000 + seconds, 0).expect("a time")
    }

    fn snapshot() -> ops::SnapshotFacts {
        ops::SnapshotFacts {
            snapshot_at: at(5),
            hostname: "host-a".to_owned(),
            pid: 4_242,
            profile: Some("profile_a".to_owned()),
            memory_bytes: Some(1_000),
            children_memory_bytes: Some(2_000),
            cpu_millicores: Some(750),
            attempts_running: 3,
            attempts_claimed: 5,
            wake_ups_running: 1,
            seats: ops::SeatFacts {
                isolated: 4,
                shared_async: 2,
                shared_thread: 1,
                down: 3,
            },
            telemetry: stored::TelemetryState::Serving,
            handler_child: stored::HandlerChildSnapshotState::Off,
            queues: vec!["default".to_owned(), "capped".to_owned()],
            tasks_without_body: vec!["lost_task".to_owned()],
            tasks_without_body_count: 9,
            child_processes: vec![ops::ChildProcessFacts {
                pid: 77,
                mode: ExecutionMode::SharedAsync,
                state: stored::ChildState::Draining,
                occupants: 2,
                stuck_occupants: 1,
                drain: stored::ChildDrainClock::Running {
                    started_at: at(DRAIN_STARTED_AT_SECONDS),
                    deadline: at(DRAIN_DEADLINE_SECONDS),
                },
            }],
            child_process_count: 4,
        }
    }

    fn reported_read() -> ops::WorkerFactsRead {
        ops::WorkerFactsRead {
            workers: vec![ops::WorkerEntry::Reported(ops::WorkerFacts {
                worker_id: 6,
                state: ops::WorkerStateOfRow::Live,
                started_at: at(0),
                last_beat_at: at(8),
                snapshot: snapshot(),
            })],
        }
    }

    #[test]
    fn worker_list_ages_are_measured_to_the_read_time() {
        let read_at = at(20);

        let view = worker_facts_view(&reported_read(), DeadWorkers::Left, read_at, ROUND_TRIP);

        let json = serde_json::to_value(&view).expect("json");
        assert_eq!(view.database_time, read_at);
        let worker = &json["workers"][0];
        let parse = |value: &serde_json::Value| {
            DateTime::parse_from_rfc3339(value.as_str().expect("a time text"))
                .expect("a time")
                .with_timezone(&Utc)
        };
        let beat_age = parse(&json["database_time"]) - parse(&worker["last_beat_at"]);
        let snapshot_age =
            parse(&json["database_time"]) - parse(&worker["snapshot"]["snapshot_at"]);
        assert_eq!(beat_age.num_seconds(), 12);
        assert_eq!(snapshot_age.num_seconds(), 15);
    }

    #[test]
    fn worker_list_carries_the_profile_of_each_worker() {
        let view = worker_facts_view(&reported_read(), DeadWorkers::Left, at(20), ROUND_TRIP);

        let json = serde_json::to_value(&view).expect("json");
        let snapshot = &json["workers"][0]["snapshot"];
        assert_eq!(snapshot["profile_name"], "profile_a");
        assert_eq!(snapshot["hostname"], "host-a");
        assert_eq!(snapshot["pid"], 4_242);
        assert_eq!(snapshot["queues"], serde_json::json!(["default", "capped"]));
        assert_eq!(snapshot["memory_bytes"], 1_000);
        assert_eq!(snapshot["cpu_millicores"], 750);
    }

    #[test]
    fn a_worker_without_a_profile_lists_a_null_profile() {
        let mut read = reported_read();
        match &mut read.workers[0] {
            ops::WorkerEntry::Reported(worker) => worker.snapshot.profile = None,
            ops::WorkerEntry::NotYetReported(_) => panic!("the fixture reports a snapshot"),
        }

        let json = serde_json::to_value(worker_facts_view(
            &read,
            DeadWorkers::Left,
            at(20),
            ROUND_TRIP,
        ))
        .expect("json");

        assert_eq!(
            json["workers"][0]["snapshot"]["profile_name"],
            serde_json::Value::Null
        );
    }

    #[test]
    fn worker_list_carries_the_slot_health() {
        let view = worker_facts_view(&reported_read(), DeadWorkers::Left, at(20), ROUND_TRIP);

        let json = serde_json::to_value(&view).expect("json");
        let snapshot = &json["workers"][0]["snapshot"];
        assert_eq!(
            snapshot["seats"],
            serde_json::json!({
                "isolated": 4, "shared_async": 2, "shared_thread": 1, "down": 3
            })
        );
        assert_eq!(snapshot["attempts_running"], 3);
        assert_eq!(snapshot["attempts_claimed"], 5);
        assert_eq!(snapshot["wake_ups_running"], 1);
        assert_eq!(snapshot["telemetry"], "SERVING");
        assert_eq!(snapshot["child_process_count"], 4);
        assert_eq!(
            snapshot["tasks_without_body"],
            serde_json::json!(["lost_task"])
        );
        assert_eq!(snapshot["tasks_without_body_count"], 9);
        assert_eq!(
            snapshot["children"],
            serde_json::json!([{
                "pid": 77, "mode": "SHARED_ASYNC", "state": "DRAINING",
                "occupants": 2, "stuck": 1,
                "drain": {
                    "kind": "running",
                    "started_at": pydantic_json_utc(at(DRAIN_STARTED_AT_SECONDS)),
                    "deadline": pydantic_json_utc(at(DRAIN_DEADLINE_SECONDS)),
                },
            }])
        );
    }
}

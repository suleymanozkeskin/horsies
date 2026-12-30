//! The worker state snapshots: a service loop that writes one row of
//! `perennial_worker_states` at each snapshot interval, with the seats, the
//! child processes, the held work and the state of the metrics endpoint, and
//! gives the same values to the snapshot gauges of the worker.
//!
//! One snapshot reads the slot board once ([`ChildrenView::board_facts`]),
//! the held work of the worker once, and the process table once; the row and
//! the gauges hold the same values. A snapshot that cannot be written is
//! logged with its cause, and the next interval writes again. The loop writes
//! one snapshot at its start and one more after its stop request, so the
//! last row shows the worker as it stopped.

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

use tokio::time::Instant;

use chrono::{DateTime, Utc};
use sysinfo::{Pid, System};
use tokio_util::sync::CancellationToken;

use super::child_exits::Dispatched;
use super::claimed_ahead::ClaimedAhead;
use crate::worker::children::{BoardFacts, ChildrenView};
use crate::worker::claim_skips::MissingBodySnapshot;
use crate::worker::executor::handler_child::{HandlerChildState, HandlerChildView};
use crate::worker::liveness::LivenessState;
use crate::worker::metrics_endpoint::WorkerEndpoint;
use crate::worker::telemetry::{PinnedReading, WorkerTelemetry};
use crate::worker::worker::WorkerCoordinator;
use perennial_core_db::db::{CorePool, OversizedEvictions};
use perennial_core_model::core::config::worker_profile::is_valid_profile_name;
use perennial_core_model::core::config::worker_profile::WorkerProfile;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::worker_state::{
    collect_resource_metrics, write_worker_state_snapshot, AppDatabaseWithoutListen, ChildrenRss,
    ClassCounts, HandlerChildSnapshotState, ParentRss, ResourceMetrics, TelemetryState,
    WorkerStateSnapshot,
};
use perennial_core_store::history::purge::read_pinned_ranges;

/// What the snapshot loop of a worker holds.
pub(super) struct SnapshotLoop {
    pub(super) coordinator: Arc<WorkerCoordinator>,
    pub(super) children: ChildrenView,
    pub(super) dispatched: Arc<Dispatched>,
    /// The attempts that the worker claimed beyond its free seats.
    pub(super) ahead: Arc<ClaimedAhead>,
    pub(super) telemetry: WorkerTelemetry,
    pub(super) endpoint: WorkerEndpoint,
    /// The handler child of the event handlers.
    pub(super) handler_child: HandlerChildView,
    pub(super) facts: StaticFacts,
    pub(super) every: Duration,
    /// The pool of the pinned range read.
    pub(super) pool: Arc<CorePool>,
    pub(super) log: StatementLog,
    /// The tally of the connections that the pools took out for a payload
    /// above the limit.
    pub(super) pool_evictions: Arc<OversizedEvictions>,
    /// The liveness of the worker: the source of the failed beats.
    pub(super) liveness: LivenessState,
}

/// The time between two reads of the pinned ranges. The read is the
/// retention read of the operator health surface: a few rows, and a range
/// stays pinned for days, so a minute is fine grained.
const PINNED_READ_INTERVAL: Duration = Duration::from_secs(60);

/// What the snapshot loop remembers between two snapshots.
struct SnapshotMemory {
    /// The pool evictions counted by the last snapshot.
    evictions_seen: u64,
    /// The failed beats counted by the last snapshot.
    failed_beats_seen: u64,
    /// When the pinned ranges were last read.
    pinned_read_at: Option<Instant>,
}

/// The facts of a worker that do not change while it runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct StaticFacts {
    pub(super) started_at: DateTime<Utc>,
    pub(super) pid: i32,
    pub(super) hostname: String,
    /// The profile name when it fits the column, else none.
    pub(super) profile_name: Option<String>,
    pub(super) queue_ids: Vec<i16>,
}

/// The seats that `profile` declares, by execution mode: one per isolated
/// child and the seats of each shared child. Pure.
pub(super) fn declared_seats_of(profile: &WorkerProfile) -> ClassCounts {
    ClassCounts {
        isolated: profile.isolated.child_count(),
        shared_async: profile.shared_async.seat_count(),
        shared_thread: profile.shared_thread.seat_count(),
    }
}

/// Writes the first snapshot of a worker after its first coverage pass: its
/// profile's seats are declared, no child process has started yet and no
/// work is held. A failed write is logged; the snapshot loop writes again.
pub(super) async fn write_first_snapshot(
    pool: &CorePool,
    log: StatementLog,
    worker_id: i32,
    facts: &StaticFacts,
    profile: &WorkerProfile,
    telemetry_state: TelemetryState,
    handler_child_state: HandlerChildSnapshotState,
) {
    let board = BoardFacts {
        seats: declared_seats_of(profile),
        seats_down: ClassCounts::default(),
        slots_down: ClassCounts::default(),
        children: Vec::new(),
    };
    let held = HeldWork {
        attempts: ClassCounts::default(),
        wake_ups: 0,
        claimed_ahead: 0,
    };
    let snapshot = snapshot_of(
        worker_id,
        facts,
        &board,
        held,
        &MissingBodySnapshot::default(),
        parent_resource_metrics(facts.pid),
        ServiceStates {
            telemetry: telemetry_state,
            handler_child: handler_child_state,
            // The relays start after the first snapshot.
            app_databases_without_listen: Vec::new(),
        },
    );
    if let Err(error) = write_worker_state_snapshot(pool, log, &snapshot).await {
        tracing::warn!(
            worker_id = snapshot.worker_id,
            %error,
            "the worker state snapshot was not written ({error}); the next interval writes again"
        );
    }
}

/// The resource readings of the worker parent process `pid`, with no child
/// processes started yet.
fn parent_resource_metrics(pid: i32) -> ResourceMetrics {
    match (System::new(), u32::try_from(pid)) {
        (Ok(mut system), Ok(pid)) => collect_resource_metrics(&mut system, Pid::from_u32(pid), &[]),
        (Err(_), _) | (Ok(_), Err(_)) => ResourceMetrics::default(),
    }
}

impl StaticFacts {
    /// The facts of the worker process of `profile` that serves
    /// `queue_ids`, started at `started_at`.
    pub(super) fn of_process(
        profile: &str,
        queue_ids: Vec<i16>,
        started_at: DateTime<Utc>,
    ) -> Self {
        Self {
            started_at,
            pid: i32::try_from(std::process::id()).unwrap_or(i32::MAX),
            hostname: gethostname::gethostname().to_string_lossy().into_owned(),
            profile_name: match is_valid_profile_name(profile) {
                true => Some(profile.to_owned()),
                false => None,
            },
            queue_ids,
        }
    }
}

/// What a snapshot reads of the held work of the worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct HeldWork {
    /// The dispatched attempts, by the class of their row.
    pub(super) attempts: ClassCounts,
    pub(super) wake_ups: usize,
    /// The attempts that are claimed, not begun, and wait for a seat.
    pub(super) claimed_ahead: usize,
}

/// The children RSS of the row: the sum that the row holds, so the gauge and
/// the column have one source. A snapshot that read no child leaves the last
/// gauge value. Pure.
fn children_rss_of_row(resources: ResourceMetrics) -> ChildrenRss {
    // A negative byte count is no reading: no child has a readable value.
    match resources.children_memory_bytes.map(u64::try_from) {
        Some(Ok(bytes)) => ChildrenRss::Summed {
            bytes,
            unreadable: Vec::new(),
        },
        Some(Err(_)) | None => ChildrenRss::NoReadableChild {
            unreadable: Vec::new(),
        },
    }
}

/// The stage of the handler child that the snapshot stores. Pure.
pub(super) fn handler_child_snapshot_state(state: &HandlerChildState) -> HandlerChildSnapshotState {
    match state {
        HandlerChildState::Off => HandlerChildSnapshotState::Off,
        HandlerChildState::Starting => HandlerChildSnapshotState::Starting,
        HandlerChildState::Up { .. } => HandlerChildSnapshotState::Up,
        HandlerChildState::Down(_) => HandlerChildSnapshotState::Down,
    }
}

/// The states of the services of a worker that its snapshot stores.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ServiceStates {
    pub(super) telemetry: TelemetryState,
    pub(super) handler_child: HandlerChildSnapshotState,
    /// The app databases whose relay should listen and has no LISTEN now.
    pub(super) app_databases_without_listen: Vec<AppDatabaseWithoutListen>,
}

/// The snapshot of the worker `worker_id` from what one round read. Pure.
pub(super) fn snapshot_of(
    worker_id: i32,
    facts: &StaticFacts,
    board: &BoardFacts,
    held: HeldWork,
    without_body: &MissingBodySnapshot,
    resources: ResourceMetrics,
    services: ServiceStates,
) -> WorkerStateSnapshot {
    let to_i32 = |count: u32| i32::try_from(count).unwrap_or(i32::MAX);
    WorkerStateSnapshot {
        worker_id,
        snapshot_at: None,
        worker_started_at: facts.started_at,
        memory_bytes: resources.memory_bytes,
        children_memory_bytes: resources.children_memory_bytes,
        pid: facts.pid,
        cpu_millicores: resources.cpu_millicores,
        children_cpu_millicores: resources.children_cpu_millicores,
        attempts_running: to_i32(held.attempts.total()),
        attempts_claimed: i32::try_from(held.claimed_ahead).unwrap_or(i32::MAX),
        wake_ups_running: i32::try_from(held.wake_ups).unwrap_or(i32::MAX),
        seats_isolated: to_i32(board.seats.isolated),
        seats_shared_async: to_i32(board.seats.shared_async),
        seats_shared_thread: to_i32(board.seats.shared_thread),
        seats_down: to_i32(board.seats_down.total()),
        child_process_count: i32::try_from(board.children.len()).unwrap_or(i32::MAX),
        tasks_without_body_count: i32::try_from(without_body.total_count).unwrap_or(i32::MAX),
        telemetry_state: services.telemetry,
        handler_child_state: services.handler_child,
        queue_ids: facts.queue_ids.clone(),
        children: board.children.clone(),
        tasks_without_body: without_body.ids.clone(),
        hostname: facts.hostname.clone(),
        profile_name: facts.profile_name.clone(),
        app_databases_without_listen: services.app_databases_without_listen,
    }
}

impl SnapshotLoop {
    /// Writes a snapshot at the start and at each interval until `stop`,
    /// then one more. Returns at the stop.
    pub(super) async fn run(self, stop: CancellationToken) {
        let mut system = match System::new() {
            Ok(system) => Some(system),
            Err(cause) => {
                tracing::warn!(
                    %cause,
                    "the process table is not readable ({cause}); the worker state snapshots hold \
                     no memory or cpu reading"
                );
                None
            }
        };
        let mut memory = SnapshotMemory {
            evictions_seen: self.pool_evictions.total(),
            failed_beats_seen: self.liveness.failed_beats(),
            pinned_read_at: None,
        };
        loop {
            self.snapshot_once(system.as_mut(), &mut memory).await;
            tokio::select! {
                () = stop.cancelled() => break,
                () = tokio::time::sleep(self.every) => {}
            }
        }
        self.snapshot_once(system.as_mut(), &mut memory).await;
    }

    /// One snapshot: the gauges, then the row.
    async fn snapshot_once(&self, system: Option<&mut System>, memory: &mut SnapshotMemory) {
        let board = self.children.board_facts();
        let held = HeldWork {
            attempts: self.dispatched.attempts.counts_by_class(),
            wake_ups: self.dispatched.wake_ups.held_count(),
            claimed_ahead: self.ahead.len(),
        };
        // A process id below zero is no process: log it and read nothing for it.
        let pid = match u32::try_from(self.facts.pid) {
            Ok(pid) => Some(Pid::from_u32(pid)),
            Err(_negative) => {
                tracing::error!(
                    pid = self.facts.pid,
                    "the worker process id is negative; process and child resource metrics are \
                     not read"
                );
                None
            }
        };
        let child_pids: Vec<Pid> = board
            .children
            .iter()
            .filter_map(|child| match u32::try_from(child.pid) {
                Ok(pid) => Some(Pid::from_u32(pid)),
                Err(_negative) => {
                    tracing::error!(
                        pid = child.pid,
                        "a child process id is negative; its resource metrics are not read"
                    );
                    None
                }
            })
            .collect();
        let resources = match (system, pid) {
            (Some(system), Some(pid)) => collect_resource_metrics(system, pid, &child_pids),
            (Some(_), None) | (None, _) => ResourceMetrics::default(),
        };
        self.record_gauges(&board, held, resources);
        let evictions_now = self.pool_evictions.total();
        self.telemetry
            .pool_evictions_read(evictions_now.saturating_sub(memory.evictions_seen));
        memory.evictions_seen = evictions_now;
        let failed_beats_now = self.liveness.failed_beats();
        self.telemetry
            .beats_failed_read(failed_beats_now.saturating_sub(memory.failed_beats_seen));
        memory.failed_beats_seen = failed_beats_now;
        self.read_pinned_ranges(memory).await;
        let snapshot = snapshot_of(
            self.coordinator.worker_id(),
            &self.facts,
            &board,
            held,
            &self.coordinator.tasks_without_body(),
            resources,
            ServiceStates {
                telemetry: self.endpoint.telemetry_state(),
                handler_child: handler_child_snapshot_state(&self.handler_child.state()),
                app_databases_without_listen: self.coordinator.app_databases_without_listen(),
            },
        );
        if let Err(error) = self.coordinator.write_worker_state(&snapshot).await {
            tracing::warn!(
                worker_id = snapshot.worker_id,
                %error,
                "the worker state snapshot was not written ({error}); the next interval writes \
                 again"
            );
        }
    }

    /// Reads the pinned ranges when [`PINNED_READ_INTERVAL`] passed since the
    /// last read, and gives them to the telemetry. A failed read is logged
    /// and leaves the gauges; the next interval reads again.
    async fn read_pinned_ranges(&self, memory: &mut SnapshotMemory) {
        let due = memory
            .pinned_read_at
            .is_none_or(|at| at.elapsed() >= PINNED_READ_INTERVAL);
        if !due {
            return;
        }
        memory.pinned_read_at = Some(Instant::now());
        match read_pinned_ranges(&self.pool, self.log).await {
            Ok(ranges) => self
                .telemetry
                .pinned_ranges_read(PinnedReading::of(&ranges, Utc::now())),
            Err(error) => tracing::warn!(
                %error,
                "the pinned ranges were not read ({error}); the retention gauges keep their last \
                 values"
            ),
        }
    }

    /// The snapshot gauges with the values of the row.
    fn record_gauges(&self, board: &BoardFacts, held: HeldWork, resources: ResourceMetrics) {
        self.telemetry
            .slots_read(board.seats_in_service(), board.slots_down);
        self.telemetry
            .held_rows_read(crate::worker::telemetry::SeatsInUse::Counted(held.attempts));
        self.telemetry
            .parent_rss_read(match resources.memory_bytes {
                // A negative byte count is no reading.
                Some(bytes) => match u64::try_from(bytes) {
                    Ok(bytes) => ParentRss::Bytes(bytes),
                    Err(_negative) => {
                        tracing::error!(
                            bytes,
                            "the parent RSS reading is negative; the gauge keeps its last value"
                        );
                        ParentRss::Unreadable
                    }
                },
                None => ParentRss::Unreadable,
            });
        if let Some(bytes) = resources.children_memory_bytes.filter(|&bytes| bytes < 0) {
            tracing::error!(
                bytes,
                "the children RSS reading is negative; the gauge keeps its last value"
            );
        }
        self.telemetry
            .children_rss_read(&children_rss_of_row(resources));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_model::core::task::ExecutionMode;
    use perennial_core_store::broker::worker_state::{
        ChildDrainClock, ChildProcessFact, ChildState,
    };

    fn facts() -> StaticFacts {
        StaticFacts::of_process("default", vec![1, 2], Utc::now())
    }

    /// A negative byte count of the children is no reading: it is not the sum
    /// of zero bytes.
    #[test]
    fn a_negative_children_byte_count_is_no_readable_child_and_never_zero_bytes() {
        let read = |bytes| {
            children_rss_of_row(ResourceMetrics {
                children_memory_bytes: bytes,
                ..ResourceMetrics::default()
            })
        };
        assert!(matches!(
            read(Some(4096)),
            ChildrenRss::Summed { bytes: 4096, .. }
        ));
        assert!(matches!(
            read(Some(-1)),
            ChildrenRss::NoReadableChild { .. }
        ));
        assert!(matches!(read(None), ChildrenRss::NoReadableChild { .. }));
    }

    #[test]
    fn a_snapshot_holds_the_seats_the_children_the_held_work_and_the_endpoint_state() {
        let counts = |isolated, shared_async| ClassCounts {
            isolated,
            shared_async,
            shared_thread: 0,
        };
        let board = BoardFacts {
            seats: counts(2, 8),
            seats_down: counts(1, 0),
            slots_down: counts(1, 0),
            children: vec![ChildProcessFact {
                pid: 4242,
                mode: ExecutionMode::SharedAsync,
                state: ChildState::Draining,
                occupants: 3,
                stuck: 0,
                drain: ChildDrainClock::Running {
                    started_at: chrono::DateTime::from_timestamp(1_800_000_100, 0).expect("a time"),
                    deadline: chrono::DateTime::from_timestamp(1_800_000_400, 0).expect("a time"),
                },
            }],
        };
        let held = HeldWork {
            attempts: counts(1, 2),
            wake_ups: 4,
            claimed_ahead: 2,
        };

        let without_listen = vec![AppDatabaseWithoutListen {
            name: "orders".to_owned(),
            since: Utc::now(),
        }];
        let snapshot = snapshot_of(
            9,
            &facts(),
            &board,
            held,
            &MissingBodySnapshot {
                ids: vec![7, 9],
                total_count: 2,
            },
            ResourceMetrics {
                memory_bytes: Some(1_000),
                children_memory_bytes: None,
                cpu_millicores: Some(250),
                children_cpu_millicores: Some(1_500),
            },
            ServiceStates {
                telemetry: TelemetryState::Serving,
                handler_child: HandlerChildSnapshotState::Up,
                app_databases_without_listen: without_listen.clone(),
            },
        );

        assert_eq!(snapshot.worker_id, 9);
        assert_eq!(snapshot.attempts_running, 3);
        assert_eq!(snapshot.wake_ups_running, 4);
        assert_eq!(snapshot.attempts_claimed, 2);
        assert_eq!(snapshot.tasks_without_body_count, 2);
        assert_eq!(snapshot.tasks_without_body, vec![7, 9]);
        assert_eq!(snapshot.app_databases_without_listen, without_listen);
        assert_eq!(snapshot.seats_isolated, 2);
        assert_eq!(snapshot.seats_shared_async, 8);
        assert_eq!(snapshot.seats_down, 1);
        assert_eq!(snapshot.child_process_count, 1);
        assert_eq!(snapshot.children, board.children);
        assert_eq!(snapshot.telemetry_state, TelemetryState::Serving);
        assert_eq!(snapshot.handler_child_state, HandlerChildSnapshotState::Up);
        assert_eq!(snapshot.queue_ids, vec![1, 2]);
        assert_eq!(snapshot.memory_bytes, Some(1_000));
        assert!(snapshot.validated_and_normalized().is_ok());
    }

    #[test]
    fn each_state_of_the_handler_child_has_its_own_stored_stage() {
        use crate::worker::executor::handler_child::{
            AfterDown, HandlerChildDown, HandlerDownCause,
        };
        use crate::worker::executor::protocol::ProcessId;
        let down = HandlerChildState::Down(HandlerChildDown {
            cause: HandlerDownCause::StartHookFailed,
            detail: String::new(),
            since: Utc::now(),
            next: AfterDown::StaysDown,
        });
        let pid = ProcessId::new(4242).expect("a process id");
        let cases = [
            (HandlerChildState::Off, HandlerChildSnapshotState::Off),
            (
                HandlerChildState::Starting,
                HandlerChildSnapshotState::Starting,
            ),
            (HandlerChildState::Up { pid }, HandlerChildSnapshotState::Up),
            (down, HandlerChildSnapshotState::Down),
        ];
        for (state, stored) in cases {
            assert_eq!(handler_child_snapshot_state(&state), stored);
        }
    }

    #[test]
    fn a_profile_name_outside_the_column_rule_is_no_profile_name() {
        let facts = StaticFacts::of_process("bad\0name", Vec::new(), Utc::now());
        assert_eq!(facts.profile_name, None);
        let facts = StaticFacts::of_process("default", Vec::new(), Utc::now());
        assert_eq!(facts.profile_name.as_deref(), Some("default"));
    }
}

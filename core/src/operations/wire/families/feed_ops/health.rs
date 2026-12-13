//! The health report on the wire (v9 `ops.health`): the worker facts, the
//! child process exits and the checks. And the memory of the sequencer check
//! that a health read keeps between calls.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::{Arc, Mutex, PoisonError};

use chrono::{DateTime, Utc};
use serde_json::Value;

use super::kit::{
    bounded_text, catalog_choice, closed_choice, count, cut_text, raise_unwritable, SignedNumber,
    UnsignedCount,
};
use crate::broker::installation::InstallationId;
use crate::broker::ops::child_exits::{WorkerChildExits, CHILD_EXIT_GROUPS_MAXIMUM};
use crate::broker::ops::health::{HealthCheck, HealthCheckName, HealthReport, HealthStatus};
use crate::broker::ops::health_facts::FeedSequencerWatch;
use crate::broker::ops::worker_facts::{
    ChildProcessFacts, SeatFacts, SnapshotFacts, UnreportedWorker, WorkerFacts, WorkerFactsRead,
    WorkerStateOfRow, WORKER_FACTS_MAXIMUM,
};
use crate::broker::repeat::WorkerIdText;
use crate::catalog::ChildProcessExitKind;
use crate::client::{Connected, ConnectedScope};
use crate::core::defaults::{
    DEFINITION_NAME_MAX_BYTES, MONITORING_LIST_CAP, QUEUE_NAME_MAX_BYTES, TEXT_FORM_MAX_WORKER_ID,
    WORKER_SNAPSHOT_QUEUES_MAXIMUM,
};
use crate::core::lifecycle::attempt::ExitFacts;
use crate::operations::wire::read::{ReadFailure, ReadWire, Reader};
use crate::operations::wire::scalars::{Decimal, Int, Items, Text};
use crate::operations::wire::shape::{WireShape, WireType};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::worker::worker_state::{
    ChildMode, ChildState, HandlerChildSnapshotState, TelemetryState, MAX_CHILD_OCCUPANTS,
    MAX_HOSTNAME_BYTES, MAX_PROFILE_NAME_BYTES,
};
use crate::{wire_answer, wire_union};

/// The checks of a health report: one of each [`HealthCheckName`].
const HEALTH_CHECKS_MAXIMUM: usize = 7;

/// The most bytes of the detail of a check on the wire. A longer detail is
/// cut with the truncation mark.
pub const HEALTH_DETAIL_WIRE_MAXIMUM: usize = 64 * 1024;

/// The most occupants of a child process on the wire.
const OCCUPANTS_MAXIMUM: i64 = MAX_CHILD_OCCUPANTS as i64;

/// The largest byte count of a memory reading on the wire.
const MEMORY_BYTES_MAXIMUM: i64 = i64::MAX;

/// The most databases whose sequencer memory one process keeps. A process
/// that reads the health of more databases forgets the database it read
/// first.
const SEQUENCER_WATCH_DATABASES_MAXIMUM: usize = 64;

/// The sequencer memory of each database that this process read the health
/// of, oldest first. The memory belongs to the database: two clients of one
/// database see one pending group, so they share it.
static SEQUENCER_WATCHES: Mutex<Vec<(InstallationId, Arc<FeedSequencerWatch>)>> =
    Mutex::new(Vec::new());

/// The sequencer memory of the database of `connected`, kept for the life of
/// the process. A scope with no installation (the pools of a wake-up child)
/// gets a memory for this call only.
pub fn sequencer_watch_of(connected: &Connected) -> Arc<FeedSequencerWatch> {
    let installation = match connected.scope() {
        ConnectedScope::Client(connection) => connection.installation(),
        ConnectedScope::WakeUpChild { .. } => return Arc::new(FeedSequencerWatch::new()),
    };
    let mut watches = SEQUENCER_WATCHES
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    if let Some((_, watch)) = watches.iter().find(|(id, _)| *id == installation) {
        return Arc::clone(watch);
    }
    if watches.len() >= SEQUENCER_WATCH_DATABASES_MAXIMUM {
        let _forgotten = watches.remove(0);
    }
    let watch = Arc::new(FeedSequencerWatch::new());
    watches.push((installation, Arc::clone(&watch)));
    watch
}

impl WireShape for WorkerIdText {
    const SHAPE: WireType = WireType::Text {
        max_bytes: TEXT_FORM_MAX_WORKER_ID,
    };
}

impl ReadWire for WorkerIdText {
    /// The text form of a worker id. Errors: the code of the text form
    /// refusal.
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = Text::<TEXT_FORM_MAX_WORKER_ID>::read(from)?;
        WorkerIdText::parse(&text.0)
            .map_err(|error| from.refuse(error.invalid_call_code(), error.to_string()))
    }
}

impl WriteWire for WorkerIdText {
    fn write(&self, _out: &mut WireOut) -> Value {
        match self.to_text() {
            Ok(text) => Value::String(text),
            Err(_) => raise_unwritable(),
        }
    }
}

catalog_choice!(
    /// How a child process exited.
    ExitKindWire(ChildProcessExitKind)
);

closed_choice!(
    /// A built-in check of the health report.
    CheckNameWire(HealthCheckName) {
        HealthCheckName::Schema => "SCHEMA",
        HealthCheckName::FutureIdRanges => "FUTURE_ID_RANGES",
        HealthCheckName::FeedReaderLag => "FEED_READER_LAG",
        HealthCheckName::TaskBodyMissing => "TASK_BODY_MISSING",
        HealthCheckName::FeedSequencerLag => "FEED_SEQUENCER_LAG",
        HealthCheckName::PinnedRanges => "PINNED_RANGES",
        HealthCheckName::EndingRuns => "ENDING_RUNS",
    }
);

closed_choice!(
    /// The outcome of one check.
    CheckStatusWire(HealthStatus) {
        HealthStatus::Passing => "PASSING",
        HealthStatus::Failing => "FAILING",
    }
);

closed_choice!(
    /// The execution mode of a child process.
    ChildModeWire(ChildMode) {
        ChildMode::Isolated => "ISOLATED",
        ChildMode::SharedAsync => "SHARED_ASYNC",
        ChildMode::SharedThread => "SHARED_THREAD",
    }
);

closed_choice!(
    /// The state of a child process in a snapshot.
    ChildStateWire(ChildState) {
        ChildState::Serving => "SERVING",
        ChildState::Draining => "DRAINING",
        ChildState::Killed => "KILLED_EXIT_NOT_SEEN",
    }
);

closed_choice!(
    /// The state of the metrics endpoint of a worker.
    TelemetryStateWire(TelemetryState) {
        TelemetryState::Off => "OFF",
        TelemetryState::Binding => "BINDING",
        TelemetryState::Serving => "SERVING",
        TelemetryState::Down => "DOWN",
    }
);

closed_choice!(
    /// The stage of the handler child process of a worker.
    HandlerChildWire(HandlerChildSnapshotState) {
        HandlerChildSnapshotState::Off => "OFF",
        HandlerChildSnapshotState::Starting => "STARTING",
        HandlerChildSnapshotState::Up => "UP",
        HandlerChildSnapshotState::Down => "DOWN",
    }
);

wire_union!(WorkerStateOfRow, "kind", {
    WorkerStateOfRow::Live => "live" {},
    WorkerStateOfRow::DrainRequested { requested_at } => "drain_requested" {
        requested_at: DateTime<Utc> = *requested_at,
    },
    WorkerStateOfRow::DeclaredDead { dead_at } => "declared_dead" {
        dead_at: DateTime<Utc> = *dead_at,
    },
});

wire_answer!(ChildProcessFacts {
    pid: SignedNumber = |child| Int(i64::from(child.pid)),
    mode: ChildModeWire = |child| ChildModeWire(child.mode),
    state: ChildStateWire = |child| ChildStateWire(child.state),
    occupants: Int<0, OCCUPANTS_MAXIMUM> = |child| Int(i64::from(child.occupants)),
    stuck_occupants: Int<0, OCCUPANTS_MAXIMUM> = |child| Int(i64::from(child.stuck_occupants)),
});

wire_answer!(SeatFacts {
    isolated: UnsignedCount = |seats| count(seats.isolated),
    shared_async: UnsignedCount = |seats| count(seats.shared_async),
    shared_thread: UnsignedCount = |seats| count(seats.shared_thread),
    down: UnsignedCount = |seats| count(seats.down),
});

/// A memory reading in bytes: decimal text, since it can pass `2^53 - 1`.
type MemoryBytes = Decimal<0, MEMORY_BYTES_MAXIMUM>;

wire_answer!(SnapshotFacts {
    snapshot_at: DateTime<Utc> = |snapshot| snapshot.snapshot_at,
    hostname: Text<MAX_HOSTNAME_BYTES> = |snapshot| bounded_text(&snapshot.hostname),
    pid: SignedNumber = |snapshot| Int(i64::from(snapshot.pid)),
    profile: Option<Text<MAX_PROFILE_NAME_BYTES>> = |snapshot| {
        snapshot.profile.as_deref().map(bounded_text)
    },
    memory_bytes: Option<MemoryBytes> = |snapshot| snapshot.memory_bytes.map(Decimal),
    children_memory_bytes: Option<MemoryBytes> = |snapshot| {
        snapshot.children_memory_bytes.map(Decimal)
    },
    cpu_millicores: Option<SignedNumber> = |snapshot| {
        snapshot.cpu_millicores.map(|millicores| Int(i64::from(millicores)))
    },
    attempts_running: UnsignedCount = |snapshot| count(snapshot.attempts_running),
    attempts_claimed: UnsignedCount = |snapshot| count(snapshot.attempts_claimed),
    wake_ups_running: UnsignedCount = |snapshot| count(snapshot.wake_ups_running),
    seats: SeatFacts = |snapshot| snapshot.seats,
    telemetry: TelemetryStateWire = |snapshot| TelemetryStateWire(snapshot.telemetry),
    handler_child: HandlerChildWire = |snapshot| HandlerChildWire(snapshot.handler_child),
    queues: Items<Text<QUEUE_NAME_MAX_BYTES>, WORKER_SNAPSHOT_QUEUES_MAXIMUM> = |snapshot| {
        Items(snapshot.queues.iter().map(|queue| bounded_text(queue)).collect())
    },
    tasks_without_body: Items<Text<DEFINITION_NAME_MAX_BYTES>, MONITORING_LIST_CAP> = |snapshot| {
        Items(snapshot.tasks_without_body.iter().map(|task| bounded_text(task)).collect())
    },
    tasks_without_body_count: UnsignedCount = |snapshot| count(snapshot.tasks_without_body_count),
    child_processes: Items<ChildProcessFacts, MONITORING_LIST_CAP> = |snapshot| {
        Items(snapshot.child_processes.clone())
    },
    child_process_count: UnsignedCount = |snapshot| count(snapshot.child_process_count),
});

wire_answer!(WorkerFacts {
    id: WorkerIdText = |worker| WorkerIdText(worker.worker_id),
    state: WorkerStateOfRow = |worker| worker.state,
    started_at: DateTime<Utc> = |worker| worker.started_at,
    last_beat_at: DateTime<Utc> = |worker| worker.last_beat_at,
    snapshot: SnapshotFacts = |worker| worker.snapshot.clone(),
});

wire_answer!(UnreportedWorker {
    id: WorkerIdText = |worker| WorkerIdText(worker.worker_id),
    state: WorkerStateOfRow = |worker| worker.state,
    started_at: DateTime<Utc> = |worker| worker.started_at,
    last_beat_at: DateTime<Utc> = |worker| worker.last_beat_at,
});

wire_answer!(WorkerFactsRead {
    reported: Items<WorkerFacts, WORKER_FACTS_MAXIMUM> = |read| Items(read.reported.clone()),
    not_yet_reported: Items<UnreportedWorker, WORKER_FACTS_MAXIMUM> = |read| {
        Items(read.not_yet_reported.clone())
    },
});

wire_answer!(ExitFacts {
    kind: ExitKindWire = |exit| ExitKindWire(exit.kind),
    value: Option<SignedNumber> = |exit| exit.value.map(|value| Int(i64::from(value))),
});

/// The count of the incidents of a group, at most `i64::MAX`.
type IncidentCount = Decimal<0, { i64::MAX }>;

/// The count of incidents on the wire. A count above `i64::MAX` is the
/// defect of an answer that does not write as its shape.
fn incident_count(incidents: u64) -> IncidentCount {
    match i64::try_from(incidents) {
        Ok(incidents) => Decimal(incidents),
        Err(_) => raise_unwritable(),
    }
}

wire_answer!(WorkerChildExits {
    worker: WorkerIdText = |exits| WorkerIdText(exits.worker_id),
    latest_exit: ExitFacts = |exits| exits.latest_exit,
    incidents: IncidentCount = |exits| incident_count(exits.incidents),
    latest_at: DateTime<Utc> = |exits| exits.latest_at,
});

wire_answer!(HealthCheck {
    name: CheckNameWire = |check| CheckNameWire(check.name),
    status: CheckStatusWire = |check| CheckStatusWire(check.status),
    detail: Text<HEALTH_DETAIL_WIRE_MAXIMUM> = |check| cut_text(&check.detail),
});

wire_answer!(HealthReport {
    workers: WorkerFactsRead = |report| report.workers.clone(),
    child_exits: Items<WorkerChildExits, CHILD_EXIT_GROUPS_MAXIMUM> = |report| {
        Items(report.child_exits.clone())
    },
    checks: Items<HealthCheck, HEALTH_CHECKS_MAXIMUM> = |report| Items(report.checks.clone()),
});

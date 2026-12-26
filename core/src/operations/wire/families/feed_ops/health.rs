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

use crate::core::task::ExecutionMode;
use std::sync::{Arc, Mutex, PoisonError};

use chrono::{DateTime, Utc};
use serde_json::{json, Value};

use super::kit::{
    bounded_text, catalog_choice, closed_choice, count, cut_text, raise_unwritable, SignedNumber,
    UnsignedCount,
};
use crate::broker::installation::InstallationId;
use crate::broker::ops::child_exits::{WorkerChildExits, CHILD_EXIT_GROUPS_MAXIMUM};
use crate::broker::ops::health::{HealthCheck, HealthCheckName, HealthReport, HealthStatus};
use crate::broker::ops::health_facts::FeedSequencerWatch;
use crate::broker::ops::refused_calls::{RefusedCallCount, RefusedHeldCalls};
use crate::broker::ops::worker_facts::{
    ChildProcessFacts, SeatFacts, SnapshotFacts, UnreportedWorker, WorkerEntry, WorkerFacts,
    WorkerFactsRead, WorkerStateOfRow, WORKER_FACTS_MAXIMUM,
};
use crate::broker::repeat::WorkerIdText;
use crate::catalog::ChildProcessExitKind;
use crate::client::{Connected, ConnectedScope};
use crate::core::config::app_databases::{APP_DATABASE_NAME_MAX_BYTES, MAX_APP_DATABASES};
use crate::core::config::worker_profile::PROFILE_NAME_MAX_BYTES;
use crate::core::defaults::{
    DECLARED_ERROR_CODE_MAX_BYTES, DEFINITION_NAME_MAX_BYTES, MONITORING_LIST_CAP,
    QUEUE_NAME_MAX_BYTES, TEXT_FORM_MAX_WORKER_ID, WORKER_SNAPSHOT_QUEUES_MAXIMUM,
};
use crate::core::lifecycle::attempt::ExitFacts;
use crate::feed::refusal_codes::{
    code_text, refusal_of_text, HeldCallRefusalKind, DEPLOY_CODES, INVALID_CALL_CODES, REASON_CODES,
};
use crate::operations::wire::families::sends::answers::{int2_of, int4_of, u32_of};
use crate::operations::wire::families::sends::values::member;
use crate::operations::wire::read::{
    read_answer_member, ReadFailure, ReadWire, Reader, ShapeCause,
};
use crate::operations::wire::scalars::{Decimal, Int, Items, Span, Text};
use crate::operations::wire::shape::{WireShape, WireType, JSON_INTEGER_MAXIMUM};
use crate::operations::wire::shared::count_of_text;
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::worker::worker_state::{
    AppDatabaseWithoutListen, ChildDrainClock, ChildState, HandlerChildSnapshotState,
    TelemetryState, MAX_CHILD_OCCUPANTS, MAX_HOSTNAME_BYTES,
};
use crate::{wire_answer_rw, wire_union_rw};

/// The checks of a health report: one of each [`HealthCheckName`].
const HEALTH_CHECKS_MAXIMUM: usize = HealthCheckName::ALL.len();

/// The codes of the refused held calls: each code that an apply can store.
const REFUSAL_CODES_MAXIMUM: usize =
    REASON_CODES.len() + DEPLOY_CODES.len() + INVALID_CALL_CODES.len();

/// The most bytes of the detail of a check on the wire. A longer detail is
/// cut with the truncation mark.
pub const HEALTH_DETAIL_WIRE_MAXIMUM: usize = 64 * 1024;

/// The most occupants of a child process on the wire.
const OCCUPANTS_MAXIMUM: i64 = MAX_CHILD_OCCUPANTS as i64;

/// The largest byte count of a memory reading on the wire.
const MEMORY_BYTES_MAXIMUM: i64 = i64::MAX;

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
        HealthCheckName::UnservedRoutes => "UNSERVED_ROUTES",
        HealthCheckName::AppDatabaseRelays => "APP_DATABASE_RELAYS",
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
    ChildModeWire(ExecutionMode) {
        ExecutionMode::Isolated => "ISOLATED",
        ExecutionMode::SharedAsync => "SHARED_ASYNC",
        ExecutionMode::SharedThread => "SHARED_THREAD",
    }
);

closed_choice!(
    /// The state of a child process in a snapshot.
    ChildStateWire(ChildState) {
        ChildState::Serving => "SERVING",
        ChildState::Draining => "DRAINING",
        ChildState::Killed => "KILLED_EXIT_NOT_SEEN",
        ChildState::Closing => "CLOSING",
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

wire_union_rw!(WorkerStateOfRow, "kind", {
    WorkerStateOfRow::Live => "live" {} => WorkerStateOfRow::Live,
    WorkerStateOfRow::DrainRequested { requested_at } => "drain_requested" {
        requested_at: DateTime<Utc> = *requested_at,
    } => WorkerStateOfRow::DrainRequested { requested_at },
    WorkerStateOfRow::Stopped { stopped_at } => "stopped" {
        stopped_at: DateTime<Utc> = *stopped_at,
    } => WorkerStateOfRow::Stopped { stopped_at },
    WorkerStateOfRow::DeclaredDead { dead_at } => "declared_dead" {
        dead_at: DateTime<Utc> = *dead_at,
    } => WorkerStateOfRow::DeclaredDead { dead_at },
});

wire_union_rw!(ChildDrainClock, "kind", {
    ChildDrainClock::NoDrainClock => "no_drain_clock" {} => ChildDrainClock::NoDrainClock,
    ChildDrainClock::Running { started_at, deadline } => "running" {
        started_at: DateTime<Utc> = *started_at,
        deadline: DateTime<Utc> = *deadline,
    } => ChildDrainClock::Running { started_at, deadline },
});

wire_answer_rw!(ChildProcessFacts {
    pid: SignedNumber = |child| Int(i64::from(child.pid)),
    mode: ChildModeWire = |child| ChildModeWire(child.mode),
    state: ChildStateWire = |child| ChildStateWire(child.state),
    occupants: Int<0, OCCUPANTS_MAXIMUM> = |child| Int(i64::from(child.occupants)),
    stuck_occupants: Int<0, OCCUPANTS_MAXIMUM> = |child| Int(i64::from(child.stuck_occupants)),
    drain: ChildDrainClock = |child| child.drain,
} reads ChildProcessFacts { pid: int4_of(pid), mode: mode.0, state: state.0, occupants: int2_of(occupants), stuck_occupants: int2_of(stuck_occupants), drain });

wire_answer_rw!(SeatFacts {
    isolated: UnsignedCount = |seats| count(seats.isolated),
    shared_async: UnsignedCount = |seats| count(seats.shared_async),
    shared_thread: UnsignedCount = |seats| count(seats.shared_thread),
    down: UnsignedCount = |seats| count(seats.down),
} reads SeatFacts { isolated: u32_of(isolated), shared_async: u32_of(shared_async), shared_thread: u32_of(shared_thread), down: u32_of(down) });

/// A memory reading in bytes: decimal text, since it can pass `2^53 - 1`.
type MemoryBytes = Decimal<0, MEMORY_BYTES_MAXIMUM>;

wire_answer_rw!(AppDatabaseWithoutListen {
    name: Text<APP_DATABASE_NAME_MAX_BYTES> = |database| bounded_text(&database.name),
    since: DateTime<Utc> = |database| database.since,
} reads AppDatabaseWithoutListen { name: name.0, since });

wire_answer_rw!(SnapshotFacts {
    snapshot_at: DateTime<Utc> = |snapshot| snapshot.snapshot_at,
    hostname: Text<MAX_HOSTNAME_BYTES> = |snapshot| bounded_text(&snapshot.hostname),
    pid: SignedNumber = |snapshot| Int(i64::from(snapshot.pid)),
    profile: Option<Text<PROFILE_NAME_MAX_BYTES>> = |snapshot| {
        snapshot.profile.as_deref().map(bounded_text)
    },
    memory_bytes: Option<MemoryBytes> = |snapshot| snapshot.memory_bytes.map(Decimal),
    children_memory_bytes: Option<MemoryBytes> = |snapshot| {
        snapshot.children_memory_bytes.map(Decimal)
    },
    cpu_millicores: Option<SignedNumber> = |snapshot| {
        snapshot.cpu_millicores.map(|millicores| Int(i64::from(millicores)))
    },
    children_cpu_millicores: Option<SignedNumber> = |snapshot| {
        snapshot
            .children_cpu_millicores
            .map(|millicores| Int(i64::from(millicores)))
    },
    attempts_running: UnsignedCount = |snapshot| count(snapshot.attempts_running),
    attempts_claimed: UnsignedCount = |snapshot| count(snapshot.attempts_claimed),
    wake_ups_running: UnsignedCount = |snapshot| count(snapshot.wake_ups_running),
    seats_busy: UnsignedCount = |snapshot| count(snapshot.seats_busy()),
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
    app_databases_without_listen: Items<AppDatabaseWithoutListen, MAX_APP_DATABASES> = |snapshot| {
        Items(snapshot.app_databases_without_listen.clone())
    },
} reads {
    let _sum_of_the_running_counts = seats_busy;
    SnapshotFacts {
        snapshot_at,
        hostname: hostname.0,
        pid: int4_of(pid),
        profile: profile.map(|text| text.0),
        memory_bytes: memory_bytes.map(|bytes| bytes.0),
        children_memory_bytes: children_memory_bytes.map(|bytes| bytes.0),
        cpu_millicores: cpu_millicores.map(int4_of),
        children_cpu_millicores: children_cpu_millicores.map(int4_of),
        attempts_running: u32_of(attempts_running),
        attempts_claimed: u32_of(attempts_claimed),
        wake_ups_running: u32_of(wake_ups_running),
        seats,
        telemetry: telemetry.0,
        handler_child: handler_child.0,
        queues: queues.0.into_iter().map(|queue| queue.0).collect(),
        tasks_without_body: tasks_without_body.0.into_iter().map(|task| task.0).collect(),
        tasks_without_body_count: u32_of(tasks_without_body_count),
        child_processes: child_processes.0,
        child_process_count: u32_of(child_process_count),
        app_databases_without_listen: app_databases_without_listen.0,
    }
});

wire_answer_rw!(WorkerFacts {
    id: WorkerIdText = |worker| WorkerIdText(worker.worker_id),
    state: WorkerStateOfRow = |worker| worker.state,
    started_at: DateTime<Utc> = |worker| worker.started_at,
    last_beat_at: DateTime<Utc> = |worker| worker.last_beat_at,
    snapshot: SnapshotFacts = |worker| worker.snapshot.clone(),
} reads WorkerFacts { worker_id: id.0, state, started_at, last_beat_at, snapshot });

wire_answer_rw!(UnreportedWorker {
    id: WorkerIdText = |worker| WorkerIdText(worker.worker_id),
    state: WorkerStateOfRow = |worker| worker.state,
    started_at: DateTime<Utc> = |worker| worker.started_at,
    last_beat_at: DateTime<Utc> = |worker| worker.last_beat_at,
} reads UnreportedWorker { worker_id: id.0, state, started_at, last_beat_at });

wire_union_rw!(WorkerEntry, "kind", {
    WorkerEntry::Reported(worker) => "reported" {
        worker: WorkerFacts = worker.clone(),
    } => WorkerEntry::Reported(worker),
    WorkerEntry::NotYetReported(worker) => "not_yet_reported" {
        worker: UnreportedWorker = *worker,
    } => WorkerEntry::NotYetReported(worker),
});

wire_answer_rw!(WorkerFactsRead {
    workers: Items<WorkerEntry, WORKER_FACTS_MAXIMUM> = |read| Items(read.workers.clone()),
} reads WorkerFactsRead { workers: workers.0 });

wire_answer_rw!(ExitFacts {
    kind: ExitKindWire = |exit| ExitKindWire(exit.kind),
    value: Option<SignedNumber> = |exit| exit.value.map(|value| Int(i64::from(value))),
} reads ExitFacts { kind: kind.0, value: value.map(int4_of) });

/// A count of rows, at most `i64::MAX`.
type RowCount = Decimal<0, { i64::MAX }>;

/// A count of rows on the wire. A count above `i64::MAX` is the
/// defect of an answer that does not write as its shape.
fn row_count(rows: u64) -> RowCount {
    match i64::try_from(rows) {
        Ok(rows) => Decimal(rows),
        Err(_) => raise_unwritable(),
    }
}

wire_answer_rw!(WorkerChildExits {
    worker: WorkerIdText = |exits| WorkerIdText(exits.worker_id),
    latest_exit: ExitFacts = |exits| exits.latest_exit,
    incidents: RowCount = |exits| row_count(exits.incidents),
    latest_at: DateTime<Utc> = |exits| exits.latest_at,
} reads WorkerChildExits { worker_id: worker.0, latest_exit, incidents: count_of_text(incidents), latest_at });

wire_answer_rw!(HealthCheck {
    name: CheckNameWire = |check| CheckNameWire(check.name),
    status: CheckStatusWire = |check| CheckStatusWire(check.status),
    detail: Text<HEALTH_DETAIL_WIRE_MAXIMUM> = |check| cut_text(&check.detail),
} reads HealthCheck { name: name.0, status: status.0, detail: detail.0 });

closed_choice!(
    /// What the refusal of a held call says about its cause.
    RefusalKindWire(HeldCallRefusalKind) {
        HeldCallRefusalKind::Reason => "REASON",
        HeldCallRefusalKind::Deploy => "DEPLOY",
        HeldCallRefusalKind::InvalidCall => "INVALID_CALL",
    }
);

impl WireShape for RefusedCallCount {
    const SHAPE: WireType = WireType::Record(&[
        member::<RefusalKindWire>("kind"),
        member::<Text<DECLARED_ERROR_CODE_MAX_BYTES>>("code"),
        member::<RowCount>("calls"),
    ]);
}

impl WriteWire for RefusedCallCount {
    fn write(&self, out: &mut WireOut) -> Value {
        let kind = RefusalKindWire(HeldCallRefusalKind::of(self.refusal));
        let code: Text<DECLARED_ERROR_CODE_MAX_BYTES> = bounded_text(code_text(self.refusal));
        json!({
            "kind": kind.write(out),
            "code": code.write(out),
            "calls": row_count(self.calls).write(out),
        })
    }
}

impl ReadWire for RefusedCallCount {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.only_members(&["kind", "code", "calls"])?;
        let kind: RefusalKindWire = read_answer_member(from, "kind")?;
        let code: Text<DECLARED_ERROR_CODE_MAX_BYTES> = read_answer_member(from, "code")?;
        let calls: RowCount = read_answer_member(from, "calls")?;
        let refusal = refusal_of_text(kind.0, &code.0)
            .ok_or_else(|| from.shape(ShapeCause::VariantUnknown))?;
        Ok(Self {
            refusal,
            calls: count_of_text(calls),
        })
    }
}

/// The window of a count on the wire.
type WindowSpan = Span<JSON_INTEGER_MAXIMUM>;

wire_answer_rw!(RefusedHeldCalls {
    window: WindowSpan = |refused| match Span::new(refused.window) {
        Ok(window) => window,
        Err(_) => raise_unwritable(),
    },
    by_code: Items<RefusedCallCount, REFUSAL_CODES_MAXIMUM> = |refused| {
        Items(refused.by_code.clone())
    },
} reads RefusedHeldCalls { window: window.get(), by_code: by_code.0 });

wire_answer_rw!(HealthReport {
    workers: WorkerFactsRead = |report| report.workers.clone(),
    child_exits: Items<WorkerChildExits, CHILD_EXIT_GROUPS_MAXIMUM> = |report| {
        Items(report.child_exits.clone())
    },
    refused_held_calls: RefusedHeldCalls = |report| report.refused_held_calls.clone(),
    checks: Items<HealthCheck, HEALTH_CHECKS_MAXIMUM> = |report| Items(report.checks.clone()),
} reads HealthReport { workers, child_exits: child_exits.0, refused_held_calls, checks: checks.0 });

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operations::wire::shape::WireShape;
    use crate::operations::wire::write::{WireOut, WriteWire};

    /// Health names the two drain states apart: a closed child with healthy
    /// occupants is `CLOSING` (no drain clock), and a stuck child is
    /// `DRAINING` (its drain clock and deadline run).
    #[test]
    fn the_child_state_choice_names_the_two_drain_states() {
        let mut out = WireOut::new();
        let cases = [
            (ChildState::Serving, "SERVING"),
            (ChildState::Closing, "CLOSING"),
            (ChildState::Draining, "DRAINING"),
            (ChildState::Killed, "KILLED_EXIT_NOT_SEEN"),
        ];
        for (state, text) in cases {
            assert_eq!(
                ChildStateWire(state).write(&mut out),
                serde_json::Value::String(text.to_owned())
            );
        }
        assert_eq!(
            ChildStateWire::SHAPE,
            WireType::Choice(&["SERVING", "DRAINING", "KILLED_EXIT_NOT_SEEN", "CLOSING"])
        );
    }
}

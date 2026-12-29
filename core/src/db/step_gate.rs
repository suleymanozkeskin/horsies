//! The step gate: a stop before each statement of the core, for the tests
//! that walk the orders of the statements of several sessions (the
//! interleaving explorer, `sql_tests::v57::races::explore`). Compiled for
//! tests only.
//!
//! - A gate is a task-local value of the task that runs one session of the
//!   explorer ([`with_step_gate`]). A task with no gate pays one task-local
//!   read at each statement, and nothing else.
//! - Before a [`super::PooledConnection`] sends a statement (a query, a
//!   transaction command, a script or a DDL), it reports the statement name
//!   and the server process id of its connection to the gate
//!   ([`StepArrival`]) and waits until the explorer releases it.
//! - A task that the session spawns has no gate unless its spawn site passes
//!   the gate on: the statements of such a task are not steps.
//! - Statements that bypass [`super::PooledConnection`] (the raw client of a
//!   worker registration, the listener, the pool's own pings and checks) are
//!   not steps.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;

use tokio::sync::{mpsc, oneshot};
use tokio_postgres::Client;

/// The SQL that reads the server process id of a connection.
const BACKEND_PID_SQL: &str = "SELECT pg_backend_pid()";

tokio::task_local! {
    static STEP_GATE: StepGate;
}

/// The index of one session of a walk: its place in the list of the
/// sessions of the walk.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct SessionIndex(pub(crate) usize);

/// The gate of one session: where its statements report their arrival.
#[derive(Clone, Debug)]
pub(crate) struct StepGate {
    session: SessionIndex,
    arrivals: mpsc::Sender<StepArrival>,
}

impl StepGate {
    /// The gate of `session`, whose arrivals go to `arrivals`.
    pub(crate) fn new(session: SessionIndex, arrivals: mpsc::Sender<StepArrival>) -> Self {
        Self { session, arrivals }
    }
}

/// One statement of a session that waits at its gate until the explorer
/// sends on `release`.
#[derive(Debug)]
pub(crate) struct StepArrival {
    pub(crate) session: SessionIndex,
    /// The static name of the statement that waits to be sent.
    pub(crate) statement: &'static str,
    /// The server process id of the connection that sends it.
    pub(crate) backend_pid: i32,
    pub(crate) release: oneshot::Sender<()>,
}

/// The server process id of a checked-out connection, as its first gate
/// read it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GateBackend {
    /// No gate of this checkout ran yet.
    NotRead,
    /// The process id that the first gate of this checkout read.
    Read(i32),
}

/// Runs `future` with `gate` as the step gate of its task.
pub(crate) async fn with_step_gate<F: Future>(gate: StepGate, future: F) -> F::Output {
    STEP_GATE.scope(gate, future).await
}

/// Whether the running task has a step gate.
pub(crate) fn has_step_gate() -> bool {
    STEP_GATE.try_with(|_gate| ()).is_ok()
}

/// Reports `statement` on the connection `backend_pid` to the gate of the
/// running task and waits until the explorer releases it. With no gate, it
/// returns at once.
///
/// # Panics
///
/// When the explorer is gone, or drops the release without sending it while
/// the session still runs: a defect of the explorer, which ends a session by
/// aborting its task.
pub(crate) async fn wait_at_step_gate(statement: &'static str, backend_pid: i32) {
    let Ok(gate) = STEP_GATE.try_with(StepGate::clone) else {
        return;
    };
    let (release, released) = oneshot::channel();
    let arrival = StepArrival {
        session: gate.session,
        statement,
        backend_pid,
        release,
    };
    if let Err(error) = gate.arrivals.send(arrival).await {
        panic!(
            "session {:?}: the explorer is gone before statement `{statement}`: {error}",
            gate.session
        );
    }
    if let Err(error) = released.await {
        panic!(
            "session {:?}: the explorer dropped the release of statement `{statement}`: {error}",
            gate.session
        );
    }
}

/// Reads the server process id of the connection of `client`. A gate runs it
/// on the first statement of a checkout, before that statement: no
/// transaction of the checkout is open then (a transaction starts with a
/// `BEGIN` that passes the gate first), so the read takes no snapshot and no
/// lock of a transaction.
///
/// # Panics
///
/// When the read fails or gives no integer: the explorer cannot place the
/// session's statements, and the test stops.
pub(crate) async fn read_backend_pid(client: &Client) -> i32 {
    let row = client
        .query_one(BACKEND_PID_SQL, &[])
        .await
        .unwrap_or_else(|error| panic!("the step gate could not read the backend pid: {error}"));
    row.try_get::<_, i32>(0)
        .unwrap_or_else(|error| panic!("`{BACKEND_PID_SQL}` gave no int4: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A task with no gate passes at once; a task with a gate reports the
    /// statement and waits for its release.
    #[tokio::test]
    async fn a_gated_task_waits_for_its_release_and_an_ungated_task_does_not() {
        assert!(!has_step_gate());
        wait_at_step_gate("ungated", 1).await;
        let (arrivals, mut arrived) = mpsc::channel(1);
        let gate = StepGate::new(SessionIndex(3), arrivals);
        let session = tokio::spawn(with_step_gate(gate, async {
            assert!(has_step_gate());
            wait_at_step_gate("first", 42).await;
            "ended"
        }));
        let arrival = arrived.recv().await.expect("the session arrives");
        assert_eq!(
            (arrival.session, arrival.statement, arrival.backend_pid),
            (SessionIndex(3), "first", 42)
        );
        assert!(!session.is_finished(), "the session waits at its gate");
        arrival.release.send(()).expect("the session waits");
        assert_eq!(session.await.expect("the session ends"), "ended");
    }
}

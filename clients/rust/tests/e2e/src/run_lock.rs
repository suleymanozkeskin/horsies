//! The lock of a workflow run, held by the test.
//!
//! Every change of a run takes one lock of the run. While the test holds it, a call or a wake-up that needs it stands
//! at the lock, and the test sees it wait in `pg_stat_activity`. PostgreSQL gives the lock in the order in which the
//! waiters asked.

use perennial::{Client as App, StepKind, StepStateCode, WorkflowRef, WorkflowRunEvent};
use perennial_core::text_forms::WorkflowRunIdText;
use tokio_postgres::Client;
use uuid::Uuid;

use crate::harness::wait_until;
use crate::invariants;
use crate::ledger;
use crate::liveness::STEP_BOUND;

/// Opens a transaction of the test that may stand idle while the test waits for a timer. A scenario database ends a
/// session that is idle in its transaction for 2 s (`IDLE_IN_TRANSACTION_SESSION_TIMEOUT` of
/// `perennial-program-test-support`).
const BEGIN_AND_STAND_IDLE: &str = "BEGIN; SET LOCAL idle_in_transaction_session_timeout = '0'";

/// Lock X of a workflow run until the end of the transaction, as a command, a signal and a wake-up take it
/// (`LOCK_NS_WORKFLOW_RUN` of the core).
const TAKE_THE_LOCK: &str =
    "SELECT pg_advisory_xact_lock(1213354823, perennial.perennial_workflow_run_lock_key($1))";

/// Whether one session of the test holds the lock. It takes no other advisory lock.
const HOLDS_THE_LOCK: &str =
    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid = $1 AND locktype = 'advisory' AND granted)";

/// The sessions that wait at the lock for one backend, or behind it.
const WAITERS_BEHIND: &str = "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' \
     AND wait_event = 'advisory' AND $1 = ANY(pg_blocking_pids(pid))";

/// The sessions that one waiting backend waits for: the holder of the lock, and each waiter that asked before it.
const STANDING_BEFORE: &str = "SELECT cardinality(pg_blocking_pids($1))::bigint";

/// The id of `run` as its rows hold it.
pub fn run_uuid<W: WorkflowRef>(run: &W) -> Uuid {
    let text = run.id().to_string();
    WorkflowRunIdText::parse(&text)
        .unwrap_or_else(|cause| panic!("the run id text {text:?}: {cause}"))
        .0
}

/// Wait until the last step of `kind` in `run` is open, and the wake-up that opened it has ended: no transaction of the
/// run is on its way to the lock. The history shows both; the counts of the health report can be 30 s old.
pub async fn wait_for_step_at_rest<W: WorkflowRef>(app: &App, run: &W, kind: StepKind, what: &str) {
    wait_until(
        async || {
            let events = invariants::history(app, run).await;
            let recorded = events.iter().rposition(|row| {
                matches!(row.event, WorkflowRunEvent::StepRecorded { kind: recorded, .. } if recorded == kind)
            })?;
            let is_open = matches!(
                events[recorded].event,
                WorkflowRunEvent::StepRecorded {
                    state: StepStateCode::Started,
                    ..
                }
            );
            let wake_up_ended = events
                .iter()
                .rposition(|row| matches!(row.event, WorkflowRunEvent::WakeUpEnded { .. }))?;
            (is_open && wake_up_ended > recorded).then_some(())
        },
        STEP_BOUND,
        what,
    )
    .await;
}

/// One session of the test whose open transaction has the lock, or waits for it. The lock goes with the session.
struct Session {
    client: Client,
    pid: i32,
}

impl Session {
    async fn begin(url: &str) -> Session {
        let client = ledger::connect(url)
            .await
            .unwrap_or_else(|error| panic!("a session of the test: {error}"));
        client
            .batch_execute(BEGIN_AND_STAND_IDLE)
            .await
            .unwrap_or_else(|error| panic!("a transaction of the test: {error}"));
        let pid = client
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap_or_else(|error| panic!("the backend pid of the test: {error}"))
            .get(0);
        Session { client, pid }
    }

    async fn take_the_lock(self, run: Uuid) -> Session {
        let _locked = self
            .client
            .query(TAKE_THE_LOCK, &[&run])
            .await
            .unwrap_or_else(|error| panic!("the lock of run {run}: {error}"));
        self
    }
}

/// The lock of one run while the test holds it. The lock is free when the value drops.
pub struct HeldRunLock {
    url: String,
    run: Uuid,
    holder: Session,
}

impl HeldRunLock {
    pub async fn take<W: WorkflowRef>(url: &str, run: &W) -> HeldRunLock {
        let run = run_uuid(run);
        HeldRunLock {
            url: url.to_owned(),
            run,
            holder: Session::begin(url).await.take_the_lock(run).await,
        }
    }

    /// Counts sessions at the lock. The count has a meaning only while the test holds the lock: a lost lock fails.
    async fn count(&self, sql: &str, backend_pid: i32) -> i64 {
        let probe = ledger::connect(&self.url)
            .await
            .unwrap_or_else(|error| panic!("a session of the test: {error}"));
        let holder = self.holder.pid;
        let held: bool = probe
            .query_one(HOLDS_THE_LOCK, &[&holder])
            .await
            .unwrap_or_else(|error| panic!("the lock of a run: {error}"))
            .get(0);
        assert!(
            held,
            "the test lost the lock of run {}: its session {holder} holds it no more",
            self.run
        );
        probe
            .query_one(sql, &[&backend_pid])
            .await
            .unwrap_or_else(|error| panic!("the sessions at the lock of a run: {error}"))
            .get(0)
    }

    /// Wait until `count` transactions or more stand at the lock.
    pub async fn wait_for_waiters(&self, count: i64, what: &str) {
        wait_until(
            async || (self.count(WAITERS_BEHIND, self.holder.pid).await >= count).then_some(()),
            STEP_BOUND,
            &format!("{what} at the lock of the run"),
        )
        .await;
    }

    /// Make `call`, which needs the lock, behind the transactions that wait already, and then free the lock. Gives the
    /// answer of the call.
    pub async fn free_behind<A>(self, call: impl Future<Output = A>, what: &str) -> A {
        let standing = self.count(WAITERS_BEHIND, self.holder.pid).await;
        let freed = async {
            self.wait_for_waiters(standing + 1, what).await;
            drop(self);
        };
        let (answer, ()) = tokio::join!(call, freed);
        answer
    }

    /// Make two calls that need the lock behind the transactions that wait already, `first` before `second`, and then
    /// free the lock. Gives both answers.
    pub async fn free_behind_both<A, B>(
        self,
        first: impl Future<Output = A>,
        second: impl Future<Output = B>,
    ) -> (A, B) {
        let standing = self.count(WAITERS_BEHIND, self.holder.pid).await;
        let (first_stands, start_second) = tokio::sync::oneshot::channel();
        let freed = async {
            self.wait_for_waiters(standing + 1, "the first call").await;
            first_stands.send(()).expect("start the second call");
            self.wait_for_waiters(standing + 2, "the second call").await;
            drop(self);
        };
        let second = async {
            start_second.await.expect("the first call waits");
            second.await
        };
        let (first, second, ()) = tokio::join!(first, second, freed);
        (first, second)
    }

    /// Let the one transaction that waits have the lock, and hold the lock again as soon as it ends.
    pub async fn let_one_pass(self, what: &str) -> HeldRunLock {
        self.wait_for_waiters(1, what).await;
        let behind = Session::begin(&self.url).await;
        let behind_pid = behind.pid;
        let taken = tokio::spawn(behind.take_the_lock(self.run));
        let before = wait_until(
            async || {
                let standing = self.count(STANDING_BEFORE, behind_pid).await;
                (standing > 0).then_some(standing)
            },
            STEP_BOUND,
            &format!("{what}: the test behind it at the lock of the run"),
        )
        .await;
        assert_eq!(
            before, 2,
            "{what}: the holder and one transaction stood before the test"
        );
        let HeldRunLock { url, run, holder } = self;
        drop(holder);
        let holder = taken
            .await
            .unwrap_or_else(|error| panic!("the session behind {what}: {error}"));
        HeldRunLock { url, run, holder }
    }
}

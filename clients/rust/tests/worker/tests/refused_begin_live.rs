//! A begin that the database refuses on a live Rust worker, in each execution mode. For a missing permission (42501) it
//! charges no attempt and holds back no other task. For a value of the row of its run (23514) it counts beside a run that
//! begins, and it ends the run.

use std::fmt::Debug;
use std::time::Duration;

use perennial::{
    BlockingTask, NoError, NotCompleted, PerennialError, Task, TaskCall, TaskRunRef, Value,
    WaitError,
    sets::{TaskRunEndFailure, TaskRunEndReason},
};
use perennial_test_support::poll;
use perennial_test_support::tokio_postgres::Client as Connection;
use perennial_test_worker::harness::{Must, Suite, failed, succeeded};
use perennial_test_worker::instance::{Instance, Profile};
use perennial_test_worker::tasks::basic::{Pid, PidInput};
use perennial_test_worker::tasks::classes::{MillisInput, SharedSleep, ThreadSleep};
use serial_test::serial;

const BIN: &str = env!("CARGO_BIN_EXE_perennial-test-worker");
const RESULT_WAIT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    Isolated,
    SharedAsync,
    SharedThread,
}

const MODES: [Mode; 3] = [Mode::Isolated, Mode::SharedAsync, Mode::SharedThread];

impl Mode {
    /// The name of the task of this mode.
    fn task_name(self) -> &'static str {
        match self {
            Self::Isolated => Pid::NAME,
            Self::SharedAsync => SharedSleep::NAME,
            Self::SharedThread => ThreadSleep::NAME,
        }
    }
}

/// A run of the task of a mode: the task of an isolated child has other types than the two shared ones.
enum SentRun {
    Isolated(TaskRunRef<PidInput, u32, NoError>),
    Shared(TaskRunRef<MillisInput, String, NoError>),
}

impl SentRun {
    async fn of(suite: &Suite, mode: Mode) -> SentRun {
        let no_sleep = MillisInput { milliseconds: 0 };
        match mode {
            Mode::Isolated => {
                let sent = suite.app.send(Pid::call(PidInput { sleep_ms: 0 })).await;
                SentRun::Isolated(sent.must("send the isolated task").run)
            }
            Mode::SharedAsync => {
                let sent = suite.app.send(SharedSleep::call(no_sleep)).await;
                SentRun::Shared(sent.must("send the shared async task").run)
            }
            Mode::SharedThread => {
                let sent = suite.app.send(ThreadSleep::call(no_sleep)).await;
                SentRun::Shared(sent.must("send the shared thread task").run)
            }
        }
    }

    /// Waits until the run completes. Panics on any other end.
    async fn completed(&self, suite: &Suite) {
        match self {
            Self::Isolated(run) => {
                let _pid = succeeded(&suite.app, run, RESULT_WAIT).await;
            }
            Self::Shared(run) => {
                let _stamp = succeeded(&suite.app, run, RESULT_WAIT).await;
            }
        }
    }

    async fn attempt_count(&self, suite: &Suite) -> usize {
        match self {
            Self::Isolated(run) => suite.app.attempts(run).await.must("attempts").len(),
            Self::Shared(run) => suite.app.attempts(run).await.must("attempts").len(),
        }
    }
}

/// The database refuses each begin of the task `task_name` with an error that no resend clears (42501).
async fn refuse_the_begins_of(connection: &Connection, task_name: &str) {
    connection
        .batch_execute(&format!(
            "CREATE FUNCTION public.refuse_the_begin() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             IF EXISTS (SELECT 1 FROM perennial.perennial_task_names n \
                        WHERE n.task_name_id = NEW.task_name_id AND n.name = TG_ARGV[0]) THEN \
             RAISE EXCEPTION 'the begin is refused' USING ERRCODE = '42501'; END IF; RETURN NEW; END $$; \
             CREATE TRIGGER refuse_the_begins BEFORE UPDATE ON perennial.perennial_attempt_queue FOR EACH ROW \
             WHEN (OLD.state = 2 AND NEW.state = 3) EXECUTE FUNCTION public.refuse_the_begin('{task_name}')"
        ))
        .await
        .must("refuse the begins");
}

/// What the queue row of a waiting run says about its claims and its charges.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct QueuedAttempt {
    claims: i64,
    attempt: i64,
    failed_begins: i64,
}

/// The queue row of the one run of the task `task_name`.
async fn queued_attempt(connection: &Connection, task_name: &str) -> QueuedAttempt {
    let row = connection
        .query_one(
            "SELECT q.claims::int8, q.attempt::int8, q.failed_begins::int8 FROM perennial.perennial_attempt_queue q \
             JOIN perennial.perennial_task_names n ON n.task_name_id = q.task_name_id WHERE n.name = $1",
            &[&task_name],
        )
        .await
        .must("the refused run stays in the queue");
    QueuedAttempt {
        claims: row.get(0),
        attempt: row.get(1),
        failed_begins: row.get(2),
    }
}

/// The refused task waits and is claimed again after the release delay, with no attempt charged. The tasks beside it, one
/// of each other mode, complete. When the refusal ends, the task completes in its first attempt.
///
/// The worker can claim the tasks one by one here. That a refused begin holds back no attempt of the same claim is proved
/// in the core: `an_attempt_whose_begin_is_refused_does_not_hold_back_the_tasks_claimed_with_it`.
async fn a_refused_begin_charges_nothing(refused: Mode) {
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(Profile::SplitAll1x4).await;
    let connection = suite.client().await;
    refuse_the_begins_of(&connection, refused.task_name()).await;

    let run = SentRun::of(&suite, refused).await;
    let mut beside = Vec::new();
    for mode in MODES.into_iter().filter(|mode| *mode != refused) {
        beside.push(SentRun::of(&suite, mode).await);
    }
    for other in &beside {
        // guarantee: X1
        other.completed(&suite).await;
    }

    let claimed_again = poll::poll_until(
        RESULT_WAIT,
        "a second claim of the refused run",
        async || {
            let queued = queued_attempt(&connection, refused.task_name()).await;
            (queued.claims >= 2).then_some(queued)
        },
    )
    .await;
    // guarantee: R15
    assert_eq!(
        (claimed_again.attempt, claimed_again.failed_begins),
        (1, 0),
        "a refused begin charges nothing"
    );
    connection
        .batch_execute("DROP TRIGGER refuse_the_begins ON perennial.perennial_attempt_queue")
        .await
        .must("end the refusal");

    // guarantee: X1
    run.completed(&suite).await;
    // guarantee: R15
    assert_eq!(run.attempt_count(&suite).await, 1);
}

#[tokio::test]
#[serial]
async fn a_begin_that_the_database_refuses_is_not_charged_and_holds_back_no_other_task_isolated() {
    a_refused_begin_charges_nothing(Mode::Isolated).await;
}

#[tokio::test]
#[serial]
async fn a_begin_that_the_database_refuses_is_not_charged_and_holds_back_no_other_task_shared_async()
 {
    a_refused_begin_charges_nothing(Mode::SharedAsync).await;
}

#[tokio::test]
#[serial]
async fn a_begin_that_the_database_refuses_is_not_charged_and_holds_back_no_other_task_shared_thread()
 {
    a_refused_begin_charges_nothing(Mode::SharedThread).await;
}

/// The priority that marks the refused run: no other run of this file has it.
const REFUSED_PRIORITY: u8 = 7;

/// The database refuses each begin of a run of [`REFUSED_PRIORITY`], with a code that a value of its row gives (23514).
async fn refuse_the_begins_with_the_marked_priority(connection: &Connection) {
    connection
        .batch_execute(&format!(
            "CREATE FUNCTION public.refuse_the_marked_run() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             RAISE EXCEPTION 'the row of the run is refused' USING ERRCODE = '23514'; END $$; \
             CREATE TRIGGER refuse_the_marked_run BEFORE UPDATE ON perennial.perennial_attempt_queue FOR EACH ROW \
             WHEN (OLD.state = 2 AND NEW.state = 3 AND NEW.priority = {REFUSED_PRIORITY}) \
             EXECUTE FUNCTION public.refuse_the_marked_run()"
        ))
        .await
        .must("refuse the begins of the marked run");
}

/// A batch commits as one, so one claim pass takes both runs. The begin of the other run shows that the cause belongs to the
/// refused run: the refusal counts, and the run ends at its maximum of one attempt with no attempt made.
///
/// The worker of `profile` has two free seats for the task of `call`.
async fn a_counted_refusal_ends_the_run<In, T, E>(
    profile: Profile,
    call: impl Fn() -> TaskCall<In, T, E>,
) where
    In: Value,
    T: Value + Debug,
    E: PerennialError + Debug,
{
    let suite = Suite::start(BIN, Instance::Default).await;
    let _worker = suite.worker(profile).await;
    let first = suite.app.send(call()).await.must("send the first run");
    // guarantee: X1
    let _ready = succeeded(&suite.app, &first.run, RESULT_WAIT).await;
    let connection = suite.client().await;
    refuse_the_begins_with_the_marked_priority(&connection).await;

    let batch = suite
        .app
        .send_batch(vec![call().priority(REFUSED_PRIORITY), call()])
        .await
        .must("send the batch");
    let [refused, beside] = batch.answers.as_slice() else {
        panic!("one answer for each item, got {}", batch.answers.len());
    };

    // guarantee: X1
    let _completed = succeeded(&suite.app, &beside.run, RESULT_WAIT).await;
    let end = failed(&suite.app, &refused.run, RESULT_WAIT).await;
    let WaitError::NotCompleted(NotCompleted {
        reason: TaskRunEndReason::BuiltInFailure(failure),
        ..
    }) = &end
    else {
        panic!("the refused run ended in another way: {end:?}");
    };
    assert_eq!(failure.code, TaskRunEndFailure::TaskRunBeginRefused);
    let detail = failure.detail.as_deref().unwrap_or_default();
    assert!(
        detail.contains("SQLSTATE 23514: the row of the run is refused"),
        "{detail}"
    );
    // guarantee: R15
    let attempts = suite.app.attempts(&refused.run).await.must("attempts");
    assert!(attempts.is_empty(), "{attempts:?}");
}

#[tokio::test]
#[serial]
async fn a_begin_that_the_row_of_its_run_refuses_ends_the_run_and_the_run_beside_it_completes_isolated()
 {
    a_counted_refusal_ends_the_run(Profile::Isolated2, || Pid::call(PidInput { sleep_ms: 0 }))
        .await;
}

#[tokio::test]
#[serial]
async fn a_begin_that_the_row_of_its_run_refuses_ends_the_run_and_the_run_beside_it_completes_shared_async()
 {
    a_counted_refusal_ends_the_run(Profile::SplitAll1x4, || {
        SharedSleep::call(MillisInput { milliseconds: 0 })
    })
    .await;
}

#[tokio::test]
#[serial]
async fn a_begin_that_the_row_of_its_run_refuses_ends_the_run_and_the_run_beside_it_completes_shared_thread()
 {
    a_counted_refusal_ends_the_run(Profile::SplitAll1x4, || {
        ThreadSleep::call(MillisInput { milliseconds: 0 })
    })
    .await;
}

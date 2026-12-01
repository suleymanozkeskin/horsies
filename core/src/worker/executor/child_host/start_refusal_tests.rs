//! A start refused for good in a Rust child, on the test database. A trigger
//! of the test refuses the RUNNING write of one task with `P0001`, an error
//! that no resend clears. In a shared child (async and thread) only that run
//! ends, with the stop `START_REFUSED`, no start and `serves_on`; the other
//! run of the child keeps running, reports its own result, and the serve
//! loop serves on until the stop frame. An isolated child sends the stop
//! with `ends_itself`, then exits with the code of a child defect (the real
//! child host, in a probe process).

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::mpsc;
use uuid::Uuid;

use super::cancel_tests::{
    async_task, async_work, blocking_task, context_with, dispatch, returns_one, shared_run_frame,
    thread_work, ChildFrames, LONG_TIMEOUT_MS,
};
use super::claim_lease_tests::run_child_host_to_its_end;
use super::run::CHILD_DEFECT_EXIT_CODE;
use super::seats::{
    refused_start_frame, serve_shared_async, serve_shared_thread, PollWatch, TaskServeEnd,
};
use super::start_tests::{remove_task, seed_claimed};
use crate::core::task::fn_trait::{AsyncTaskFn, BlockingTaskFn, RawTaskResult};
use crate::events::AttemptStart;
use crate::test_support::migrated_pool;
use crate::test_support::sql::{self, TestPool};
use crate::worker::executor::protocol::{
    ChildAfterFrame, ChildFrame, ClaimLease, NoLeftWork, ParentFrame, ResultFrame, RunEnd, RunRef,
    SeatEnd, SharedWork, StopReason,
};

/// The polls of a wait for a body, and the time between two: about 10 s.
const POLLS: u32 = 400;
const POLL_INTERVAL: Duration = Duration::from_millis(25);

/// The gate that holds the running body until the refused run reported.
#[derive(Clone, Default)]
struct Gate {
    started: Arc<AtomicU32>,
    open: Arc<AtomicBool>,
}

impl Gate {
    fn note_start(&self) {
        let _earlier = self.started.fetch_add(1, Ordering::AcqRel);
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::Acquire)
    }

    fn open(&self) {
        self.open.store(true, Ordering::Release);
    }

    /// Return once a body started.
    async fn until_started(&self) {
        for _ in 0..POLLS {
            match self.started.load(Ordering::Acquire) {
                0 => tokio::time::sleep(POLL_INTERVAL).await,
                _ => return,
            }
        }
        panic!("no body started");
    }
}

/// An async body that waits, at most [`POLLS`] times, until its gate opens.
struct AsyncWaitsForGate {
    gate: Gate,
}

impl AsyncTaskFn for AsyncWaitsForGate {
    fn execute(&self, _args: &[u8]) -> Pin<Box<dyn Future<Output = RawTaskResult> + Send + '_>> {
        Box::pin(async move {
            self.gate.note_start();
            for _ in 0..POLLS {
                match self.gate.is_open() {
                    true => break,
                    false => tokio::time::sleep(POLL_INTERVAL).await,
                }
            }
            returns_one()
        })
    }
}

/// A blocking body that waits, at most [`POLLS`] times, until its gate
/// opens.
struct BlockingWaitsForGate {
    gate: Gate,
}

impl BlockingTaskFn for BlockingWaitsForGate {
    fn execute(&self, _args: &[u8]) -> RawTaskResult {
        self.gate.note_start();
        for _ in 0..POLLS {
            match self.gate.is_open() {
                true => break,
                false => std::thread::sleep(POLL_INTERVAL),
            }
        }
        returns_one()
    }
}

/// Refuses the RUNNING write of `task_id` for good (`P0001`) with a trigger
/// whose name is returned.
async fn refuse_the_start_of(pool: &TestPool, task_id: Uuid) -> String {
    let function = format!("test_refuse_start_{}", task_id.simple());
    for statement in [
        format!(
            "CREATE FUNCTION {function}() RETURNS trigger LANGUAGE plpgsql AS $body$
             BEGIN
                 RAISE EXCEPTION 'the start is refused by the test';
             END
             $body$"
        ),
        format!(
            "CREATE TRIGGER {function} BEFORE UPDATE ON horsies_tasks
             FOR EACH ROW WHEN (OLD.id = '{task_id}'::uuid AND NEW.status = 'RUNNING')
             EXECUTE FUNCTION {function}()"
        ),
    ] {
        let _created = sql::raw_sql(&statement)
            .execute(pool)
            .await
            .expect("create the refusal of the start");
    }
    function
}

async fn drop_refusal(pool: &TestPool, function: &str) {
    let _dropped = sql::raw_sql(&format!(
        "DROP TRIGGER {function} ON horsies_tasks; DROP FUNCTION {function}()"
    ))
    .execute(pool)
    .await
    .expect("drop the refusal of the start");
}

/// The status of the live row of `task_id`.
async fn status_of(pool: &TestPool, task_id: Uuid) -> String {
    sql::query_scalar("SELECT status FROM horsies_tasks WHERE id = $1")
        .bind(task_id)
        .fetch_one(pool)
        .await
        .expect("read the status")
}

/// The shared child kind of one case.
#[derive(Debug, Clone, Copy)]
enum SharedKind {
    Async,
    Thread,
}

/// One case: the run `running` starts and waits at its gate; the run
/// `refused` meets the refusal of its start and reports `START_REFUSED`
/// while `running` is still RUNNING; then the gate opens and `running`
/// reports its result, and the serve loop serves on to the stop frame.
async fn refused_next_to_a_running_seat(kind: SharedKind) {
    let pool = migrated_pool().await;
    let (running_id, running_generation) = seed_claimed(&pool, false).await;
    let (refused_id, refused_generation) = seed_claimed(&pool, false).await;
    let refusal = refuse_the_start_of(&pool, refused_id).await;
    let gate = Gate::default();
    let (task, work): (_, fn(u64) -> SharedWork) = match kind {
        SharedKind::Async => (
            async_task(AsyncWaitsForGate { gate: gate.clone() }),
            async_work as fn(u64) -> SharedWork,
        ),
        SharedKind::Thread => (
            blocking_task(BlockingWaitsForGate { gate: gate.clone() }),
            thread_work as fn(u64) -> SharedWork,
        ),
    };
    let (context, mut child): (_, ChildFrames) = context_with(&pool, task);
    let running = RunRef {
        dispatch: dispatch(1),
        task_id: running_id,
    };
    let refused = RunRef {
        dispatch: dispatch(2),
        task_id: refused_id,
    };
    let (parent, mut frames) = mpsc::channel(16);
    let serve = async {
        match kind {
            SharedKind::Async => {
                serve_shared_async(
                    context,
                    PollWatch::without_thread(Instant::now()),
                    &mut frames,
                    2,
                )
                .await
            }
            SharedKind::Thread => serve_shared_thread(context, &mut frames, 2).await,
        }
    };
    let script = async {
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(running, running_generation, work(LONG_TIMEOUT_MS)),
                claim_lease: ClaimLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        gate.until_started().await;
        parent
            .send(ParentFrame::SharedRun {
                run: shared_run_frame(refused, refused_generation, work(LONG_TIMEOUT_MS)),
                claim_lease: ClaimLease::NotEnforced,
            })
            .await
            .expect("the serve loop reads");
        let first = child.next().await;
        let still_running = status_of(&pool, running_id).await;
        gate.open();
        let second = child.next().await;
        parent
            .send(ParentFrame::Stop)
            .await
            .expect("the serve loop reads");
        (first, still_running, second)
    };
    let (end, (first, still_running, second)) = tokio::join!(serve, script);

    assert_eq!(end, TaskServeEnd::Stopped, "{kind:?}: the child serves on");
    match first {
        ChildFrame::SharedResult(result) => {
            assert_eq!(result.run, refused, "{kind:?}");
            assert_eq!(
                result.end,
                SeatEnd::Finished(RunEnd::StoppedBeforeRunning(StopReason::StartRefused)),
                "{kind:?}"
            );
            assert_eq!(result.started_at, AttemptStart::NotReported, "{kind:?}");
            assert_eq!(result.child, ChildAfterFrame::ServesOn, "{kind:?}");
        }
        other => panic!("{kind:?}: expected the end of the refused run, got {other:?}"),
    }
    assert_eq!(
        still_running, "RUNNING",
        "{kind:?}: the other run is not touched"
    );
    match second {
        ChildFrame::SharedResult(result) => {
            assert_eq!(result.run, running, "{kind:?}");
            assert!(
                matches!(result.end, SeatEnd::Finished(RunEnd::Result(_))),
                "{kind:?}: {:?}",
                result.end
            );
            assert!(
                matches!(result.started_at, AttemptStart::Reported { .. }),
                "{kind:?}"
            );
            assert_eq!(result.child, ChildAfterFrame::ServesOn, "{kind:?}");
        }
        other => panic!("{kind:?}: expected the end of the running run, got {other:?}"),
    }
    assert_eq!(status_of(&pool, refused_id).await, "CLAIMED", "{kind:?}");
    drop_refusal(&pool, &refusal).await;
    remove_task(&pool, running_id).await;
    remove_task(&pool, refused_id).await;
}

/// A shared async child ends only the refused run; its other seat runs on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_async_child_ends_only_the_refused_run() {
    refused_next_to_a_running_seat(SharedKind::Async).await;
}

/// A shared thread child ends only the refused run; its other seat runs on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shared_thread_child_ends_only_the_refused_run() {
    refused_next_to_a_running_seat(SharedKind::Thread).await;
}

/// The frame of an isolated run whose start was refused for good: the stop
/// `START_REFUSED`, no start, and `ends_itself`, so the worker sends the
/// child no other run before it exits.
#[test]
fn an_isolated_refused_start_says_that_the_child_ends_itself() {
    let task_id = Uuid::new_v4();
    let ChildFrame::Result(ResultFrame {
        task_id: framed,
        end,
        started_at,
        task_loop,
        child,
        ..
    }) = refused_start_frame(task_id)
    else {
        panic!("an isolated run ends with a result frame");
    };
    assert_eq!(framed, task_id);
    assert_eq!(end, RunEnd::StoppedBeforeRunning(StopReason::StartRefused));
    assert_eq!(started_at, AttemptStart::NotReported);
    assert_eq!(task_loop, NoLeftWork::NoTaskLoop);
    assert_eq!(child, ChildAfterFrame::EndsItself);
}

/// The real child host of an isolated Rust child, whose start is refused
/// for good: it sends the end `START_REFUSED` with `ends_itself`, then
/// exits with the code of a child defect, which the worker reads as a
/// child that died. The row stays CLAIMED for the worker's charge.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_child_exits_after_the_frame_of_its_refused_start() {
    let pool = migrated_pool().await;
    let (task_id, claimed_at) = seed_claimed(&pool, false).await;
    let refusal = refuse_the_start_of(&pool, task_id).await;
    let url = pool.url().to_owned();

    let ended =
        tokio::task::spawn_blocking(move || run_child_host_to_its_end(&url, task_id, claimed_at))
            .await
            .expect("the probe runner does not panic");

    let results: Vec<&ResultFrame> = ended
        .frames
        .iter()
        .filter_map(|frame| match frame {
            ChildFrame::Result(result) => Some(result),
            _ => None,
        })
        .collect();
    let [result] = results.as_slice() else {
        panic!("one result frame, not {:?}", ended.frames);
    };
    assert_eq!(result.task_id, task_id);
    assert_eq!(
        result.end,
        RunEnd::StoppedBeforeRunning(StopReason::StartRefused)
    );
    assert_eq!(result.child, ChildAfterFrame::EndsItself);
    assert_eq!(ended.code, Some(CHILD_DEFECT_EXIT_CODE));
    assert_eq!(status_of(&pool, task_id).await, "CLAIMED");
    drop_refusal(&pool, &refusal).await;
    remove_task(&pool, task_id).await;
}

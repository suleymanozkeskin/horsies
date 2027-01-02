//! The wait of a walk for the end of a warm-up task. It has a bound, and it
//! names what kept the task from its end.

use std::fmt;
use std::time::Duration;

use uuid::Uuid;

use super::run::Bench;
use crate::worker::from_manifest::serve_tests::RunningWorker;

/// The queue entry of the task run `$1` and the workers of its database.
const FACTS_SQL: &str = "\
    SELECT pg_catalog.jsonb_build_object( \
        'entry', (SELECT pg_catalog.to_jsonb(q) FROM perennial.perennial_attempt_queue q WHERE task_run_id = $1), \
        'workers', (SELECT pg_catalog.jsonb_agg(pg_catalog.to_jsonb(w)) FROM perennial.perennial_workers w), \
        'now', now())::text";

/// Why a warm-up task did not end.
#[derive(Debug)]
pub(super) enum WarmUpFailed {
    /// The run of the worker ended before the task did.
    WorkerEnded { how: String },
    /// The worker still ran, and the task did not end within the bound.
    NotEnded { bound: Duration, facts: String },
}

impl fmt::Display for WarmUpFailed {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WorkerEnded { how } => {
                write!(formatter, "the worker ended before the task: {how}")
            }
            Self::NotEnded { bound, facts } => {
                write!(formatter, "no end within {bound:?}: {facts}")
            }
        }
    }
}

/// Waits for the end of the task run `run` on `worker`, at most `bound`.
///
/// Errors: [`WarmUpFailed`]. The task run and the worker stay as they are.
pub(super) async fn end_of_warm_up(
    bench: &Bench,
    worker: &mut RunningWorker,
    run: Uuid,
    bound: Duration,
) -> Result<(), WarmUpFailed> {
    tokio::select! {
        biased;
        _end = bench.task_end(run) => Ok(()),
        how = worker.ended() => Err(WarmUpFailed::WorkerEnded { how }),
        () = tokio::time::sleep(bound) => Err(WarmUpFailed::NotEnded {
            bound,
            facts: facts_of(bench, run).await,
        }),
    }
}

/// The rows that say where the task run `run` waits.
async fn facts_of(bench: &Bench, run: Uuid) -> String {
    bench
        .database
        .client()
        .query_one(FACTS_SQL, &[&run])
        .await
        .expect("read the facts of the warm-up task")
        .get(0)
}

mod tests {
    use std::time::Duration;

    use super::super::run::Served;
    use super::super::scenarios::GRAPH;
    use super::{end_of_warm_up, WarmUpFailed};
    use crate::worker::from_manifest::test_child::{ECHO_TASK, PAUSE_TASK};
    use crate::worker::from_manifest::tests::{until, STOP_WAIT};
    use perennial_core_db::db::statement_sites::WatchWork;

    /// The wait of the tests for an answer: a wait with no bound fails here.
    const ANSWER_WAIT: Duration = Duration::from_secs(30);

    /// A task that waits for a worker that ended has no end. The wait says how
    /// the worker ended, and it does not wait for its bound.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_warm_up_task_of_a_worker_that_ended_fails_with_the_end_of_the_worker() {
        let mut served = Served::start(&GRAPH, WatchWork::Record, WatchWork::Record).await;
        served.worker.request_stop();
        let worker = &served.worker;
        until("the worker ended", STOP_WAIT, || async move {
            worker.has_ended()
        })
        .await;
        let run = served.bench.send(ECHO_TASK, b"{}").await;

        let waited = tokio::time::timeout(
            ANSWER_WAIT,
            end_of_warm_up(&served.bench, &mut served.worker, run, STOP_WAIT),
        )
        .await
        .expect("the wait ends when the worker ended");
        match waited {
            Err(WarmUpFailed::WorkerEnded { how }) => assert!(how.contains("Stopped"), "{how}"),
            other => panic!("expected the end of the worker, got {other:?}"),
        }
    }

    /// A task that does not end within the bound fails with its queue entry and
    /// the workers of its database.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_warm_up_task_that_does_not_end_fails_at_its_bound_with_its_entry() {
        let mut served = Served::start(&GRAPH, WatchWork::Record, WatchWork::Record).await;
        let pause = br#"{"micros":3000000}"#;
        let run = served.bench.send(PAUSE_TASK, pause).await;

        let bound = Duration::from_millis(500);
        let waited = tokio::time::timeout(
            ANSWER_WAIT,
            end_of_warm_up(&served.bench, &mut served.worker, run, bound),
        )
        .await
        .expect("the wait ends at its bound");
        match waited {
            Err(WarmUpFailed::NotEnded { facts, .. }) => {
                assert!(facts.contains(&run.to_string()), "{facts}");
                assert!(facts.contains("beat_count"), "{facts}");
            }
            other => panic!("expected no end, got {other:?}"),
        }
        let _end = served.bench.task_end(run).await;
        let _children = served.stop().await.expect("the worker stops clean");
    }
}

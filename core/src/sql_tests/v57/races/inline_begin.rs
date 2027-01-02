//! A command that comes between two tries of a wake-up to begin one attempt of
//! an inline step. The first try commits, and its reply is lost. The command
//! waits for the run behind that try, so it applies before the next one. The
//! attempt is in flight in the record by then: its body runs, once, as after a
//! begin whose reply came.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use super::harness::{wait_until_blocked_by, Holder, LockWait};
use super::support::durable;
use perennial_core_durable::durable::{
    run_durable_wake_up, DurableBodyResult, DurableContext, DurableRunOptions, InlineStepConfig,
};
use perennial_core_durable::durable_test_support::graph_harness::{
    DurableBodyFuture, GraphTestHarness, HarnessConfig,
};
use perennial_core_model::catalog::{EndingTaskPolicy, RunEndKind};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::session_core_pool_for_test_url;
use perennial_core_store::test_support::fault_proxy::{TaskFaultProxy, WireFaultRule};
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;

/// A durable function of one inline step.
const ONE_INLINE_STEP: &str = "dur.one_inline_step";

/// The code of [`ONE_INLINE_STEP`], with what the test needs of it.
struct Code {
    /// Holds each writer of the feed: the first try to begin the attempt waits
    /// for it with the row of the run locked.
    gate: Arc<Holder>,
    proxy: Arc<TaskFaultProxy>,
    /// How often the body of the step ran.
    bodies: Arc<AtomicUsize>,
}

impl Code {
    /// Shuts the gate, arms the loss of the reply to the next commit, and makes the
    /// call of the step.
    fn body(self, ctx: &mut DurableContext) -> DurableBodyFuture<'_> {
        Box::pin(async move {
            self.gate.begin().await;
            self.gate
                .batch("LOCK TABLE perennial.perennial_feed_pending IN SHARE MODE")
                .await;
            self.proxy.arm(WireFaultRule::ResetOnNextCommitReply);
            let (bodies, config) = (self.bodies, InlineStepConfig::default());
            let _step = ctx
                .inline_step("t.a", b"1".to_vec(), config, &[], move |_input| {
                    let _before = bodies.fetch_add(1, Ordering::SeqCst);
                    async { Ok(b"1".to_vec()) }
                })
                .await?;
            Ok(DurableBodyResult::Completed(b"null".to_vec()))
        })
    }
}

/// What the wake-up left of its step.
#[derive(Debug, PartialEq, Eq)]
struct Left {
    /// The commits whose reply was lost.
    lost_replies: usize,
    /// How often the body ran.
    bodies: usize,
    /// The outcome and the last attempt of each ended task run of the run.
    ends: Vec<(i16, Option<i16>)>,
}

/// Runs the wake-up of a run of [`ONE_INLINE_STEP`] with `command` applied between
/// the two tries of its begin.
async fn begin_around(command: WorkflowRunCommandAction) -> Left {
    let cfg = HarnessConfig::default().with_workflow(durable(ONE_INLINE_STEP));
    let h = GraphTestHarness::new(cfg).await;
    let run = h.start_graph(ONE_INLINE_STEP, 1, b"{}").await;
    let begun = h.begin_next_wake_up_of(ONE_INLINE_STEP).await;
    let observer = h.db.connect().await;
    let gate = Arc::new(Holder::connect(h.db.url()).await);
    let proxy = Arc::new(TaskFaultProxy::start_for_url(h.db.url()).await);
    let bodies = Arc::new(AtomicUsize::new(0));
    let code = Code {
        gate: Arc::clone(&gate),
        proxy: Arc::clone(&proxy),
        bodies: Arc::clone(&bodies),
    };
    let one_connection = session_core_pool_for_test_url(&proxy.plaintext_url_for(h.db.url()), 1);
    let options = DurableRunOptions::for_test_url(h.db.url());
    let wake_up = Box::pin(run_durable_wake_up(
        Arc::new(one_connection),
        StatementLog::Off,
        &begun,
        &options,
        move |ctx| code.body(ctx),
    ));
    let between_the_tries = async {
        let first_try = wait_until_blocked_by(&observer, gate.pid(), LockWait::Relation).await;
        let open_the_gate = async {
            let _command = wait_until_blocked_by(&observer, first_try, LockWait::AnyLock).await;
            gate.commit().await;
        };
        tokio::join!(h.command_applies(run, command), open_the_gate);
    };
    let (_ended, ()) = tokio::join!(wake_up, between_the_tries);
    let ends = observer
        .query(
            "SELECT e.outcome, e.final_attempt FROM perennial.perennial_task_runs t \
             JOIN perennial.perennial_task_run_ends e \
               ON e.task_run_id = t.id AND e.retention_class_id = t.retention_class_id \
             WHERE t.workflow_run_id = $1",
            &[&run],
        )
        .await
        .expect("read the ends of the task runs");
    let left = Left {
        lost_replies: proxy.fired().0,
        bodies: bodies.load(Ordering::SeqCst),
        ends: ends.iter().map(|end| (end.get(0), end.get(1))).collect(),
    };
    h.teardown().await;
    left
}

#[tokio::test]
async fn an_inline_attempt_whose_begin_lost_its_reply_runs_once_when_a_command_comes_before_the_next_try(
) {
    let cancel = WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    };
    for command in [WorkflowRunCommandAction::Pause, cancel] {
        assert_eq!(
            begin_around(command).await,
            Left {
                lost_replies: 1,
                bodies: 1,
                ends: vec![(RunEndKind::Completed.to_db_code(), Some(1))],
            },
            "{command:?}"
        );
    }
}

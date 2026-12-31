//! The first wake-up of a workflow run that is not due yet, on PostgreSQL: a
//! delayed start, or a run that holds a place of its run limit and may use it
//! only later. What reaches the run before that time waits with it; only a
//! command that ends the run runs it at once.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use serde_json::json;
use uuid::Uuid;

use super::tests::{
    app_call, class_of, definitions, idle, runtime_with, start_args, start_flow, workflow_state,
    APPROVAL, SLEEP_FLOW,
};
use super::*;
use crate::check::{
    DeclaredNumber, DeclaredPlaceReuse, DeclaredRunDeadline, DeclaredRunLimit, DefinitionSite,
};
use crate::client::operation_tests::wire_sends_test_support::run_of;
use crate::client::operation_tests::wire_support::answered;
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState};
use perennial_core_model::core::declarations::{
    PlaceReuseStart, RetentionFamily, RunLimitBinding, RunLimitScope, RunLimitWhenFull,
};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::identity::uuid7::mint_workflow_id;
use perennial_core_store::test_support::TestDatabase;
use perennial_core_store::workflow_engine::lifecycle::{
    run_workflow_run_command, CommandAnswer, CommandIssuer, WorkflowRunCommand,
    WorkflowRunCommandAction,
};
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, send_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
};

/// The time between a start and its first wake-up.
const NOT_BEFORE: Duration = Duration::from_secs(3_600);
/// The run deadline that a limited workflow needs: no test here reaches it.
const RUN_DEADLINE: Duration = Duration::from_secs(172_800);
const HOURLY_LIMIT: &str = "limit.hourly";

/// A test runtime with one run of [`SLEEP_FLOW`] that is not due for an hour.
struct NotDue {
    database: TestDatabase,
    runtime: TestRuntime,
    run: Uuid,
}

impl NotDue {
    /// A run started with a delay of an hour.
    async fn by_its_delay() -> Self {
        let database = TestDatabase::create_empty().await;
        let runtime = runtime_with(definitions(), &database).await;
        let mut args = start_args(SLEEP_FLOW, None);
        args["item"]["due"] = json!({"kind": "after", "delay": 3_600_000_000_i64});
        let (answer, _) = answered(app_call(&runtime, "start_workflow", args, b"{}").await);
        let run = run_of(&answer["answer"]["item"]);
        let not_due = Self {
            database,
            runtime,
            run,
        };
        idle(&not_due.runtime).await;
        assert!(!not_due.began().await, "a delayed start waits");
        not_due
    }

    /// A run whose limit has one place, used again an hour after its take: a
    /// first run took and freed it.
    async fn by_its_limit() -> Self {
        let database = TestDatabase::create_empty().await;
        let runtime = runtime_with(hourly_limited_sleep(), &database).await;
        let first = start_limited(&runtime).await;
        idle(&runtime).await;
        let first = Self {
            database,
            runtime,
            run: first,
        };
        let _cancelled = first.command(end_now()).await;
        idle(&first.runtime).await;
        let run = start_limited(&first.runtime).await;
        let not_due = Self { run, ..first };
        idle(&not_due.runtime).await;
        assert!(!not_due.began().await, "a place in its reuse delay waits");
        not_due
    }

    async fn began(&self) -> bool {
        self.database
            .client()
            .query_one(
                "SELECT wake_up_generation IS NOT NULL FROM perennial.perennial_workflow_runs \
                 WHERE id = $1",
                &[&self.run],
            )
            .await
            .expect("read the run")
            .get(0)
    }

    /// Whether the wake-up entry is on a route of the version that `column` of
    /// the run row names.
    async fn entry_is_on_the_route_of(&self, column: &str) -> bool {
        let sql = format!(
            "SELECT coalesce(r.workflow_version_id = w.{column}, false) \
             FROM perennial.perennial_wake_up_queue q \
             JOIN perennial.perennial_claim_routes r USING (route_id) \
             JOIN perennial.perennial_workflow_runs w ON w.id = q.workflow_run_id \
             WHERE q.workflow_run_id = $1"
        );
        self.database
            .client()
            .query_one(&sql, &[&self.run])
            .await
            .expect("read the route of the entry")
            .get(0)
    }

    async fn location(&self) -> WorkflowRunLocation {
        WorkflowRunLocation {
            workflow_run_id: self.run,
            retention_class_id: class_of(&self.runtime, RetentionFamily::Workflow).await,
        }
    }

    async fn signal(&self) {
        let request = SignalSendRequest {
            target: self.location().await,
            expected:
                perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                    SLEEP_FLOW.to_owned(),
                ),
            signal_name: APPROVAL.to_owned(),
            payload: b"1".to_vec(),
            match_key: SignalMatchKey::NoKey,
            dedup: SignalDedup::ByKey("before-the-start".to_owned()),
            request_id: mint_workflow_id().expect("an id"),
        };
        let prepared = prepare_signal(request, SignalSender::Caller).expect("a valid signal");
        let pools = self.runtime.control_pools().expect("pools");
        let _sent = send_signal(
            pools.pools().main(),
            StatementLog::Off,
            None,
            None,
            &prepared,
        )
        .await
        .expect("the signal is sent");
    }

    async fn command(&self, action: WorkflowRunCommandAction) -> CommandAnswer {
        let command = WorkflowRunCommand {
            target: self.location().await,
            command_id: mint_workflow_id().expect("an id"),
            operator_reason: "a command before the start".to_owned(),
            issuer: CommandIssuer::Operator,
            action,
        };
        let pools = self.runtime.control_pools().expect("pools");
        run_workflow_run_command(pools.pools().main(), StatementLog::Off, None, &command)
            .await
            .expect("the command is applied")
    }

    async fn close(self) {
        self.runtime.close().await.expect("close");
    }
}

/// The fixture with both versions of [`SLEEP_FLOW`] under a limit of one open
/// run whose place is used again an hour after its take.
fn hourly_limited_sleep() -> TestRuntimeInputs {
    let mut inputs = definitions();
    inputs.definitions.run_limits.push(DeclaredRunLimit {
        name: HOURLY_LIMIT.to_owned(),
        initial_max_open: 1.into(),
        place_reuse: Some(DeclaredPlaceReuse {
            delay_micros: DeclaredNumber::microseconds_of(NOT_BEFORE),
            counts_from: PlaceReuseStart::Take,
        }),
        when_full: RunLimitWhenFull::Wait,
        key_field: None,
        scope: RunLimitScope::WholeLimit,
        site: DefinitionSite::NotCaptured,
    });
    for version in &mut inputs.definitions.workflow_versions {
        if version.workflow_name == SLEEP_FLOW {
            version.run_limit = Some(RunLimitBinding {
                limit_name: HOURLY_LIMIT.to_owned(),
                scope: RunLimitScope::WholeLimit,
            });
            version.run_deadline =
                DeclaredRunDeadline::AfterDueMicros(DeclaredNumber::microseconds_of(RUN_DEADLINE));
        }
    }
    inputs
}

/// Starts one run of [`SLEEP_FLOW`] under [`HOURLY_LIMIT`].
async fn start_limited(runtime: &TestRuntime) -> Uuid {
    let mut args = start_args(SLEEP_FLOW, None);
    args["item"]["run_limit"] = json!({"kind": "whole", "limit": HOURLY_LIMIT});
    let (answer, _) = answered(app_call(runtime, "start_workflow", args, b"{}").await);
    run_of(&answer["answer"]["item"])
}

/// The cancel that stops running steps too.
fn end_now() -> WorkflowRunCommandAction {
    WorkflowRunCommandAction::Cancel {
        running_steps: EndingTaskPolicy::IncludeRunning,
    }
}

/// A signal to a run that is not due buffers: the run begins at its time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signal_does_not_start_a_delayed_run_before_its_time() {
    let not_due = NotDue::by_its_delay().await;
    not_due.signal().await;
    idle(&not_due.runtime).await;
    assert!(!not_due.began().await, "the signal started the run early");

    let clock = not_due.runtime.clock();
    clock.advance(NOT_BEFORE).await.expect("advance");
    idle(&not_due.runtime).await;
    assert!(not_due.began().await, "the run begins at its time");
    not_due.close().await;
}

/// A place of a run limit in its reuse delay: a signal does not start the run
/// before the place may be used again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signal_does_not_start_a_run_before_its_place_may_be_used() {
    let not_due = NotDue::by_its_limit().await;
    not_due.signal().await;
    idle(&not_due.runtime).await;
    assert!(!not_due.began().await, "the signal started the run early");
    not_due.close().await;
}

/// A pause and a resume of a run that is not due leave its time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_pause_and_a_resume_do_not_start_a_delayed_run_before_its_time() {
    let not_due = NotDue::by_its_delay().await;
    for action in [
        WorkflowRunCommandAction::Pause,
        WorkflowRunCommandAction::Resume,
    ] {
        let _applied = not_due.command(action).await;
        idle(&not_due.runtime).await;
        assert!(!not_due.began().await, "the command started the run early");
    }
    let clock = not_due.runtime.clock();
    clock.advance(NOT_BEFORE).await.expect("advance");
    idle(&not_due.runtime).await;
    assert!(not_due.began().await, "the run begins at its time");
    not_due.close().await;
}

/// A cancel of a run that is not due ends it at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_ends_a_delayed_run_at_once() {
    let not_due = NotDue::by_its_delay().await;
    let _applied = not_due.command(end_now()).await;
    idle(&not_due.runtime).await;
    assert_eq!(
        workflow_state(&not_due.database, not_due.run).await,
        WorkflowRunState::Cancelled
    );
    not_due.close().await;
}

/// A cancel clears a pending version move, so the run ends on the route of its
/// own version: no worker of the pending version has to exist.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancel_with_a_pending_version_move_wakes_the_run_on_the_route_of_its_own_version() {
    let delayed = NotDue::by_its_delay().await;
    let _moved = delayed
        .command(WorkflowRunCommandAction::MoveToVersion { version: 2 })
        .await;
    assert!(delayed.entry_is_on_the_route_of("pending_version_id").await);
    let _cancelled = delayed.command(end_now()).await;
    assert!(
        delayed
            .entry_is_on_the_route_of("workflow_version_id")
            .await,
        "the ending waits for a worker of the version that the cancel cleared"
    );
    delayed.close().await;
}

/// A version move of a run in the wait line of its limit takes its entry to
/// the route of the new version: the run gets its place on that route, and a
/// worker that serves only the new version claims it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_version_move_takes_a_run_in_the_wait_line_to_the_route_of_its_version() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_with(hourly_limited_sleep(), &database).await;
    let _holder = start_limited(&runtime).await;
    let run = start_limited(&runtime).await;
    let waiting = NotDue {
        database,
        runtime,
        run,
    };
    let _moved = waiting
        .command(WorkflowRunCommandAction::MoveToVersion { version: 2 })
        .await;
    assert!(
        waiting.entry_is_on_the_route_of("pending_version_id").await,
        "the entry stays on the route of the old version"
    );
    waiting.close().await;
}

/// A run with no delay begins at once: the rule above holds only before the
/// first wake-up is due.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signal_wakes_a_run_that_began() {
    let database = TestDatabase::create_empty().await;
    let runtime = runtime_with(definitions(), &database).await;
    let run = start_flow(&runtime, SLEEP_FLOW).await;
    idle(&runtime).await;
    let began = NotDue {
        database,
        runtime,
        run,
    };
    assert!(began.began().await);
    let wake_ups = || async {
        began
            .database
            .client()
            .query_one(
                "SELECT count(*) FROM perennial.perennial_workflow_run_wake_ups \
                 WHERE workflow_run_id = $1",
                &[&began.run],
            )
            .await
            .expect("count the wake-ups")
            .get::<_, i64>(0)
    };
    let before = wake_ups().await;
    began.signal().await;
    idle(&began.runtime).await;
    assert_eq!(wake_ups().await, before + 1, "the signal wakes the run");
    began.close().await;
}

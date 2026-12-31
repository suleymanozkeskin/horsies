//! The answer of an inline step, a database step and a recorded value on a run that
//! accepted a stop, when the transaction of the call looks for it. PostgreSQL runs the
//! engine.
//!
//! The order of the answers: a lost claim, then the stop, then a run that is paused or in
//! its ending. A run with no row and a stop in its inbox gives the stop, and so does a
//! call that is refused before its transaction. A stop that commits while the call waits
//! for its lock is found too.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use uuid::Uuid;

use super::claim_fence_tests::{database_target, steal_the_claim, written_by};
use super::frontier::refused_input::StepAboveStoredMaximum;
use super::pause_new_work_tests::command;
use super::step_without_body::InProcessStep;
use super::tests::DurableFixture;
use super::*;
use crate::durable_test_support::step_attempts::{long_wake_up, step_end_hook, turn};
use perennial_core_model::catalog::{EndingTaskPolicy, WorkflowRunState};
use perennial_core_model::core::declarations::HookTargetSpec;
use perennial_core_model::core::defaults::{
    DEFAULT_STORED_VALUE_LIMIT_BYTES, LOCK_NS_DATABASE_STEP, LOCK_NS_WORKFLOW_RUN,
};
use perennial_core_model::refusal::BoundedText;
use perennial_core_store::test_support::isolation::answer_after_a_lock_wait;
use perennial_core_store::workflow_engine::lifecycle::WorkflowRunCommandAction;
use perennial_core_store::workflow_engine::port_tests::dropped_leaf::leaf_of;

/// Accepts a cancel for the run `$1`, as the cascade of its parent does: the command is in
/// the inbox, and the state of the run is as before.
pub(super) const ACCEPT_A_STOP: &str = "INSERT INTO perennial.perennial_workflow_run_inbox ( \
         workflow_run_id, seq, kind, command, ending_task_policy \
     ) VALUES ($1, nextval('perennial.perennial_workflow_run_inbox_seq'), 4, 3, 2)";

/// A call whose transaction looks for an accepted stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
    Inline,
    Database,
    Record,
}

impl Call {
    const ALL: [Self; 3] = [Self::Inline, Self::Database, Self::Record];

    /// How often the code of the app runs for a call that its transaction refuses. The
    /// compute function of a record runs before the transaction, and its value is dropped.
    const fn runs_of_the_code_when_refused(self) -> usize {
        match self {
            Self::Inline | Self::Database => 0,
            Self::Record => 1,
        }
    }
}

/// The task, the input and the end hooks of a step call.
#[derive(Debug, Clone)]
struct StepArguments {
    task: &'static str,
    input: CallInput,
    end_hooks: Vec<HookTargetSpec>,
}

impl StepArguments {
    /// The arguments of a call that is not refused before its transaction.
    fn valid(task: &'static str) -> Self {
        Self {
            task,
            input: b"1".to_vec().into(),
            end_hooks: Vec::new(),
        }
    }
}

/// What happens to the run after its wake-up read it, and before the call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Event {
    /// The inbox of the run gets a cancel. The state of the run stays.
    StopInTheInbox,
    DeadlinePasses,
    ClaimIsLost,
    Pause,
    /// A cancel of an operator: the run is in its ending, with the cancel in its inbox.
    Cancel,
    RowIsGone,
    LeafIsGone,
}

impl Event {
    /// Makes the event happen, and checks that it did.
    async fn happens(self, fx: &DurableFixture, run: Uuid) {
        let client = fx.db.client();
        let changes_a_row = |sql: &'static str| async move {
            let changed = client.execute(sql, &[&run]).await.expect("the event");
            assert_eq!(changed, 1, "{self:?} changes one row");
        };
        match self {
            Self::StopInTheInbox => changes_a_row(ACCEPT_A_STOP).await,
            Self::DeadlinePasses => {
                changes_a_row(
                    "UPDATE perennial.perennial_workflow_runs \
                     SET deadline = due_at + interval '1 millisecond' WHERE id = $1",
                )
                .await;
            }
            Self::ClaimIsLost => {
                let _generation = steal_the_claim(fx, run).await;
            }
            Self::Pause => {
                command(&fx.pool, run, fx.wf_rc_id, WorkflowRunCommandAction::Pause).await;
                assert_eq!(
                    state_of(fx, run).await,
                    WorkflowRunState::Paused.to_db_code()
                );
            }
            Self::Cancel => {
                let running_steps = EndingTaskPolicy::IncludeRunning;
                let cancel = WorkflowRunCommandAction::Cancel { running_steps };
                command(&fx.pool, run, fx.wf_rc_id, cancel).await;
                assert_eq!(
                    state_of(fx, run).await,
                    WorkflowRunState::Ending.to_db_code()
                );
            }
            Self::RowIsGone => {
                changes_a_row("DELETE FROM perennial.perennial_workflow_runs WHERE id = $1").await;
            }
            Self::LeafIsGone => {
                let leaf = leaf_of(client, run).await;
                client
                    .batch_execute(&format!("DROP TABLE perennial.{leaf} CASCADE"))
                    .await
                    .expect("drop the leaf of the run");
            }
        }
    }
}

/// The state code of `run`.
async fn state_of(fx: &DurableFixture, run: Uuid) -> i16 {
    fx.db
        .client()
        .query_one(
            "SELECT state FROM perennial.perennial_workflow_runs WHERE id = $1",
            &[&run],
        )
        .await
        .expect("the state of the run")
        .get(0)
}

/// What the body got from the call.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Answer {
    Recorded,
    StopPending,
    LostClaim,
    RunAbsent,
    Other(String),
}

impl Answer {
    fn of(called: &Result<(), DurableBodyError>) -> Self {
        match called {
            Ok(()) => Self::Recorded,
            Err(DurableBodyError::Suspend(signal))
                if signal.reason == DurableSuspendReason::StopPending =>
            {
                Self::StopPending
            }
            Err(DurableBodyError::LostClaim) => Self::LostClaim,
            Err(DurableBodyError::RunAbsent) => Self::RunAbsent,
            Err(other) => Self::Other(format!("{other:?}")),
        }
    }
}

/// One run with a wake-up, and what the code of its call did.
struct Case {
    fx: Arc<DurableFixture>,
    run: Uuid,
    code_runs: Arc<AtomicUsize>,
}

impl Case {
    async fn new() -> Self {
        let fx = Arc::new(DurableFixture::new().await);
        let run = fx.start_parent(b"{}").await;
        Self {
            fx,
            run,
            code_runs: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn code_runs(&self) -> usize {
        self.code_runs.load(Ordering::SeqCst)
    }

    /// The steps and the task runs that the run wrote.
    async fn written(&self) -> (i64, i64) {
        let (steps, task_runs, _ends, _superseded, _state) = written_by(&self.fx, self.run).await;
        (steps, task_runs)
    }

    /// Whether the next wake-up of the run waits and is due.
    async fn next_wake_up_is_due(&self) -> bool {
        self.fx
            .db
            .client()
            .query_one(
                "SELECT due_at <= perennial.perennial_now() FROM perennial.perennial_wake_up_queue \
                 WHERE workflow_run_id = $1 AND state = 1",
                &[&self.run],
            )
            .await
            .expect("the waiting wake-up entry of the run")
            .get(0)
    }

    /// Runs the next wake-up, whose body lets `events` happen and makes `call`. Gives what
    /// the body got.
    async fn answer(&self, call: Call, events: &'static [Event]) -> Answer {
        let arguments = match call {
            Call::Inline => StepArguments::valid("work.inline"),
            Call::Database | Call::Record => StepArguments::valid("work.db"),
        };
        self.answer_with(call, arguments, events).await
    }

    /// As [`Self::answer`], with the arguments `arguments` of a step call.
    async fn answer_with(
        &self,
        call: Call,
        arguments: StepArguments,
        events: &'static [Event],
    ) -> Answer {
        let (fx, run) = (Arc::clone(&self.fx), self.run);
        let code_runs = Arc::clone(&self.code_runs);
        let answer = Arc::new(Mutex::new(None));
        let answered = Arc::clone(&answer);
        // A wake-up whose run is gone cannot write its end, so the outcome of the
        // wake-up is not the subject here.
        let _turn = turn(&self.fx, &long_wake_up(&self.fx), move |ctx| {
            Box::pin(async move {
                for event in events {
                    event.happens(&fx, run).await;
                }
                let called = make(ctx, call, &arguments, &fx, &code_runs).await;
                *answered.lock().expect("the answer") = Some(Answer::of(&called));
                called.map(|()| DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        })
        .await;
        let given = answer.lock().expect("the answer").take();
        given.expect("the body made its call")
    }
}

/// Makes `call`; its code adds 1 to `code_runs`.
async fn make(
    ctx: &mut DurableContext,
    call: Call,
    arguments: &StepArguments,
    fx: &DurableFixture,
    code_runs: &Arc<AtomicUsize>,
) -> Result<(), DurableBodyError> {
    let runs = Arc::clone(code_runs);
    let StepArguments {
        task,
        input,
        end_hooks,
    } = arguments.clone();
    let input = match input {
        CallInput::Json(text) => text,
        CallInput::AboveStoredMaximum => {
            let form = match call {
                Call::Inline => InProcessStep::Inline,
                Call::Database => InProcessStep::Database,
                Call::Record => panic!("a recorded value has no input"),
            };
            let step = StepAboveStoredMaximum {
                task_name: task,
                candidates: &CallCandidates::NotDeclared,
                end_hooks: &end_hooks,
            };
            let ended = ctx.step_above_stored_maximum(form, step).await;
            return ended.map(|_ended| ());
        }
    };
    match call {
        Call::Inline => {
            let config = InlineStepConfig::default();
            ctx.inline_step(task, input, config, &end_hooks, move |given| {
                let _before = runs.fetch_add(1, Ordering::SeqCst);
                async move { Ok(given) }
            })
            .await
            .map(|_ended| ())
        }
        Call::Database => {
            let (target, config) = (database_target(fx), DatabaseStepConfig::default());
            ctx.database_step(&target, task, input, config, &end_hooks, move |_tx| {
                let _before = runs.fetch_add(1, Ordering::SeqCst);
                Box::pin(async { Ok(b"1".to_vec()) })
            })
            .await
            .map(|_ended| ())
        }
        Call::Record => ctx
            .record(move || {
                let _before = runs.fetch_add(1, Ordering::SeqCst);
                b"1".to_vec()
            })
            .await
            .map(|_recorded| ()),
    }
}

/// Each form of a stop suspends the body at its call: nothing is written, and the next
/// wake-up, which applies the stop, is due. The cancel of an operator moves the run into its
/// ending, and the stop comes before the refusal of that state.
#[tokio::test]
async fn a_stop_that_the_run_accepted_suspends_each_call_and_nothing_is_written() {
    const STOPS: [&[Event]; 3] = [
        &[Event::StopInTheInbox],
        &[Event::DeadlinePasses],
        &[Event::Cancel],
    ];
    for call in Call::ALL {
        for events in STOPS {
            let case = Case::new().await;

            let answer = case.answer(call, events).await;

            assert_eq!(answer, Answer::StopPending, "{call:?} after {events:?}");
            assert_eq!(case.written().await, (0, 0), "{call:?} after {events:?}");
            assert_eq!(
                case.code_runs(),
                call.runs_of_the_code_when_refused(),
                "{call:?} after {events:?}"
            );
            assert!(
                case.next_wake_up_is_due().await,
                "{call:?} after {events:?}"
            );
        }
    }
}

/// A wake-up that lost its claim gets that answer first, also when the run accepted a stop.
#[tokio::test]
async fn a_lost_claim_comes_before_an_accepted_stop() {
    for call in Call::ALL {
        let case = Case::new().await;

        let answer = case
            .answer(call, &[Event::StopInTheInbox, Event::ClaimIsLost])
            .await;

        assert_eq!(answer, Answer::LostClaim, "{call:?}");
        assert_eq!(case.written().await, (0, 0), "{call:?}");
        assert_eq!(
            case.code_runs(),
            call.runs_of_the_code_when_refused(),
            "{call:?}"
        );
    }
}

/// The stop comes before the refusal of a paused run, and before the record that a paused
/// run writes.
#[tokio::test]
async fn an_accepted_stop_comes_before_the_pause_of_the_run() {
    const PAUSED_AND_STOPPED: [&[Event]; 2] = [
        &[Event::Pause, Event::DeadlinePasses],
        &[Event::Pause, Event::StopInTheInbox],
    ];
    for call in Call::ALL {
        for events in PAUSED_AND_STOPPED {
            let case = Case::new().await;

            let answer = case.answer(call, events).await;

            assert_eq!(answer, Answer::StopPending, "{call:?} after {events:?}");
            assert_eq!(case.written().await, (0, 0), "{call:?} after {events:?}");
        }
    }
}

/// A run whose row or whose leaf is gone can have a stop in its inbox: the call answers the
/// stop. With an empty inbox the call answers that the run is absent.
#[tokio::test]
async fn a_run_that_is_gone_gives_the_stop_in_its_inbox() {
    const GONE: [(&[Event], Answer); 4] = [
        (
            &[Event::StopInTheInbox, Event::RowIsGone],
            Answer::StopPending,
        ),
        (
            &[Event::StopInTheInbox, Event::LeafIsGone],
            Answer::StopPending,
        ),
        (&[Event::RowIsGone], Answer::RunAbsent),
        (&[Event::LeafIsGone], Answer::RunAbsent),
    ];
    for call in Call::ALL {
        for (events, expected) in GONE {
            let case = Case::new().await;

            let answer = case.answer(call, events).await;

            assert_eq!(answer, expected, "{call:?} after {events:?}");
            assert_eq!(
                case.code_runs(),
                call.runs_of_the_code_when_refused(),
                "{call:?} after {events:?}"
            );
        }
    }
}

/// The step calls that are refused before their transaction, or that write a row before it.
fn step_calls_with_work_before_the_begin() -> Vec<(Call, StepArguments)> {
    let too_large = usize::try_from(DEFAULT_STORED_VALUE_LIMIT_BYTES).expect("a size") + 1;
    [(Call::Inline, "work.inline"), (Call::Database, "work.db")]
        .into_iter()
        .flat_map(|(call, task)| {
            let valid = StepArguments::valid(task);
            [
                (
                    call,
                    StepArguments {
                        input: vec![b'1'; too_large].into(),
                        ..valid.clone()
                    },
                ),
                (
                    call,
                    StepArguments {
                        input: CallInput::AboveStoredMaximum,
                        ..valid.clone()
                    },
                ),
                (
                    call,
                    StepArguments {
                        task: "missing.task",
                        ..valid.clone()
                    },
                ),
                (
                    call,
                    StepArguments {
                        end_hooks: step_end_hook("work.echo").to_vec(),
                        ..valid
                    },
                ),
            ]
        })
        .collect()
}

/// The registered targets of end hooks.
async fn hook_targets(fx: &DurableFixture) -> i64 {
    fx.db
        .client()
        .query_one("SELECT count(*) FROM perennial.perennial_hook_targets", &[])
        .await
        .expect("count the hook targets")
        .get(0)
}

/// A call with a too large input (above the limit, or above the largest stored value), a call
/// of a task that is not listed, and a call with a new end hook target answer the stop, as a
/// valid call does: the run is not quarantined, and no hook target is registered. A lost
/// claim comes first here too.
#[tokio::test]
async fn a_call_with_work_before_its_begin_answers_the_claim_and_the_stop_first() {
    const EVENTS: [(&[Event], Answer); 2] = [
        (&[Event::StopInTheInbox], Answer::StopPending),
        (
            &[Event::StopInTheInbox, Event::ClaimIsLost],
            Answer::LostClaim,
        ),
    ];
    for (call, arguments) in step_calls_with_work_before_the_begin() {
        for (events, expected) in EVENTS {
            let named = (
                call,
                arguments.task,
                arguments.input.replay_bytes().len(),
                events,
            );
            let case = Case::new().await;
            let targets = hook_targets(&case.fx).await;

            let answer = case.answer_with(call, arguments.clone(), events).await;

            assert_eq!(answer, expected, "{named:?}");
            assert_eq!(case.written().await, (0, 0), "{named:?}");
            assert_eq!(case.code_runs(), 0, "{named:?}");
            assert_eq!(hook_targets(&case.fx).await, targets, "{named:?}");
        }
    }
}

/// The statements with which another session begins a transaction and takes the lock of the
/// run `run` in the lock namespace `namespace`. The session keeps the lock until it commits.
pub(super) fn begin_and_take_the_lock_of(namespace: i32, run: Uuid) -> String {
    format!(
        "BEGIN ISOLATION LEVEL READ COMMITTED; \
         SELECT pg_advisory_xact_lock({namespace}, perennial.perennial_workflow_run_lock_key('{run}'))"
    )
}

/// The lock that the transaction of `call` waits for before its look, as another session takes
/// it for the run `run`.
fn lock_before_the_look(call: Call, run: Uuid) -> String {
    let namespace = match call {
        Call::Inline | Call::Record => LOCK_NS_WORKFLOW_RUN,
        Call::Database => LOCK_NS_DATABASE_STEP,
    };
    begin_and_take_the_lock_of(namespace, run)
}

/// Another session holds the lock of the call and accepts a stop for the run. It commits when
/// the call waits for the lock. The statement that waits has a snapshot without the stop; the
/// look is in a later statement, so the call finds the stop and nothing is written.
#[tokio::test]
async fn a_stop_that_commits_while_the_call_waits_for_its_lock_is_found() {
    for call in Call::ALL {
        let case = Case::new().await;
        let (fx, run) = (Arc::clone(&case.fx), case.run);
        let code_runs = Arc::clone(&case.code_runs);
        let holder = case.fx.db.connect().await;
        let answer = Arc::new(Mutex::new(None));
        let answered = Arc::clone(&answer);

        let _turn = turn(&case.fx, &long_wake_up(&case.fx), move |ctx| {
            Box::pin(async move {
                holder
                    .batch_execute(&lock_before_the_look(call, run))
                    .await
                    .expect("the holder takes the lock");
                let accepted = holder
                    .execute(ACCEPT_A_STOP, &[&run])
                    .await
                    .expect("the holder accepts the stop");
                assert_eq!(accepted, 1);
                let task = match call {
                    Call::Inline => "work.inline",
                    Call::Database | Call::Record => "work.db",
                };
                let arguments = StepArguments::valid(task);
                let waits = make(ctx, call, &arguments, &fx, &code_runs);
                let called = answer_after_a_lock_wait(fx.db.client(), &holder, waits).await;
                *answered.lock().expect("the answer") = Some(Answer::of(&called));
                called.map(|()| DurableBodyResult::Completed(b"\"ok\"".to_vec()))
            })
        })
        .await;

        let given = answer.lock().expect("the answer").take();
        assert_eq!(given, Some(Answer::StopPending), "{call:?}");
        assert_eq!(case.written().await, (0, 0), "{call:?}");
        assert_eq!(
            case.code_runs(),
            call.runs_of_the_code_when_refused(),
            "{call:?}"
        );
        assert!(case.next_wake_up_is_due().await, "{call:?}");
    }
}

/// A compute function that raises on a run that accepted a stop does not quarantine the run:
/// the body suspends, and the next wake-up applies the stop.
#[tokio::test]
async fn a_compute_that_raises_on_a_run_that_accepted_a_stop_suspends_the_body() {
    let case = Case::new().await;
    let (fx, run) = (Arc::clone(&case.fx), case.run);
    let answer = Arc::new(Mutex::new(None));
    let answered = Arc::clone(&answer);

    let ended = turn(&case.fx, &long_wake_up(&case.fx), move |ctx| {
        Box::pin(async move {
            let RecordBegun::ComputeNow(slot) = ctx.record_begin().await? else {
                panic!("a new record asks for its compute");
            };
            Event::StopInTheInbox.happens(&fx, run).await;
            let raised = RecordComputed::Raised {
                error_type: BoundedText::new("ValueError"),
                message: BoundedText::new("the compute raised"),
            };
            let called = ctx.record_finish(slot, raised).await.map(|_recorded| ());
            *answered.lock().expect("the answer") = Some(Answer::of(&called));
            called.map(|()| DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;

    let given = answer.lock().expect("the answer").take();
    assert_eq!(given, Some(Answer::StopPending));
    assert!(
        matches!(ended, Ok(DurableTurnOutcome::Suspend { .. })),
        "{ended:?}"
    );
    assert_eq!(
        state_of(&case.fx, run).await,
        WorkflowRunState::Active.to_db_code(),
        "the run is not quarantined"
    );
    assert!(case.next_wake_up_is_due().await);
}

/// A recorded value that the record writer ends as a failed step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TooLargeValue {
    /// The codec refuses the value for its size.
    AboveTheRecordBound,
    /// The host did not give the value: its text is above the stored maximum.
    AboveStoredMaximum,
}

impl TooLargeValue {
    const ALL: [Self; 2] = [Self::AboveTheRecordBound, Self::AboveStoredMaximum];

    /// What the host gives to the finish of the record.
    fn computed(self) -> RecordComputed {
        match self {
            Self::AboveTheRecordBound => {
                let bound =
                    usize::try_from(perennial_core_model::core::defaults::RECORDED_VALUE_MAXIMUM)
                        .expect("a size");
                RecordComputed::Value(vec![b'1'; bound + 1])
            }
            Self::AboveStoredMaximum => RecordComputed::AboveStoredMaximum,
        }
    }
}

/// What the finish of a record gave to the body.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Finish {
    /// The step of the record ended failed with this code.
    StepFailed(String),
    /// Each other end of the call.
    Call(Answer),
}

/// Runs the next wake-up of `case`. Its body begins a record, lets `events` happen, and
/// finishes the record with `value`. Gives what the finish gave to the body.
async fn finish_of_a_record(case: &Case, value: TooLargeValue, events: &'static [Event]) -> Finish {
    let (fx, run) = (Arc::clone(&case.fx), case.run);
    let finish = Arc::new(Mutex::new(None));
    let finished = Arc::clone(&finish);
    // The outcome of the wake-up is not the subject here: the body completes after a
    // failed step, and it suspends after a stop.
    let _turn = turn(&case.fx, &long_wake_up(&case.fx), move |ctx| {
        Box::pin(async move {
            let RecordBegun::ComputeNow(slot) = ctx.record_begin().await? else {
                panic!("a new record asks for its compute");
            };
            for event in events {
                event.happens(&fx, run).await;
            }
            let called = ctx.record_finish(slot, value.computed()).await;
            let failed_with = if let Ok(DurableStepOutcome::Failed { error_code, .. }) = &called {
                Some(error_code.clone())
            } else {
                None
            };
            let called = called.map(|_recorded| ());
            let given = match failed_with {
                Some(code) => Finish::StepFailed(code),
                None => Finish::Call(Answer::of(&called)),
            };
            *finished.lock().expect("the finish") = Some(given);
            called.map(|()| DurableBodyResult::Completed(b"\"ok\"".to_vec()))
        })
    })
    .await;
    let given = finish.lock().expect("the finish").take();
    given.expect("the body finished its record")
}

/// A value that is too large to record ends its step as failed
/// `VALUE_TOO_LARGE_TO_RECORD`. On a run that accepted a stop the record writer ends no
/// step: the body suspends, nothing is written, and the next wake-up is due.
#[tokio::test]
async fn a_value_too_large_to_record_ends_no_step_on_a_run_that_accepted_a_stop() {
    for value in TooLargeValue::ALL {
        let with_no_stop = Case::new().await;
        assert_eq!(
            finish_of_a_record(&with_no_stop, value, &[]).await,
            Finish::StepFailed(ERROR_CODE_VALUE_TOO_LARGE_TO_RECORD.to_owned()),
            "{value:?} with no stop"
        );
        assert_eq!(
            with_no_stop.written().await,
            (1, 0),
            "{value:?} with no stop: the failed step"
        );

        let case = Case::new().await;
        assert_eq!(
            finish_of_a_record(&case, value, &[Event::StopInTheInbox]).await,
            Finish::Call(Answer::StopPending),
            "{value:?} after a stop"
        );
        assert_eq!(case.written().await, (0, 0), "{value:?} after a stop");
        assert!(case.next_wake_up_is_due().await, "{value:?} after a stop");
    }
}

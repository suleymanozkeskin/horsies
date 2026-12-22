//! Scenario SIG-03: expense approval. Graph `expense_approval` waits for a manager signal with the expense id as
//! match key, sleeps, pays, times out on its finance signal (skipping book), and audits after both wait nodes end.
//! Graph `sleep_then_observe` has the sleep node `nap`, then the task `observe`.

use std::convert::Infallible;
use std::time::Duration;

use horsies::{
    AllOf, Attempt, AttemptStop, Definitions, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphSpec, NoError, NodeValue, SharedAsyncProcesses, Signal, StopRequestAnswer, Task, TaskCall,
    TaskSpec, Worker, WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, StoppableGateAnswer};
use crate::liveness::{MAX_DRAIN_TIME, WAKE_UP_CRASH_LIMIT};
use crate::mod_helpers::{scenario_liveness, shared_spec};
use crate::programs::common::{BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, mixed_worker};
use crate::selection::Mode;

pub const MANAGER_WINDOW: Duration = Duration::from_secs(60);
pub const FINANCE_WINDOW: Duration = Duration::from_secs(3);
pub const COOL_OFF: Duration = Duration::from_secs(2);
/// The sleep of the node `nap`: long enough for one send, one claim and one short body on a loaded machine. Measured in
/// the Python client with three test files at a time: that body begins 4.8 s before the sleep ends.
pub const NAP: Duration = Duration::from_secs(5);
pub const ISOLATED_PROCESSES: u32 = 6;

pub const MANAGER_APPROVAL: Signal<ManagerApproval, Infallible> =
    Signal::new("sig03_manager_approval", 2);
pub const FINANCE_APPROVAL: Signal<FinanceApproval, Infallible> =
    Signal::new("sig03_finance_approval", 1);
pub const RACE_SIGNAL: Signal<RaceSignal, Infallible> = Signal::new("sig03_race_signal", 1);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagerApproval {
    pub approver: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FinanceApproval {
    pub approver: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Expense {
    pub expense_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Payment {
    pub expense_id: String,
    pub approver: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditIn {
    pub expense_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Audited {
    pub expense_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaceSignal {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaceIn {
    pub label: String,
    pub timeout_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaceDone {
    pub label: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PayIn {
    pub expense_id: String,
    pub approval: NodeValue<ManagerApproval>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Label {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub stage: String,
    pub label: String,
}

pub fn gate_name(stage: &str, label: &str) -> String {
    format!("{stage}:{label}")
}

fn stopped(attempt: &Attempt) -> bool {
    matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct Submit;

            #[horsies::task]
            impl Task for Submit {
                const NAME: &'static str = "sig03_submit";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(attempt: Attempt, value: Label) -> Result<Done, AttemptStop<NoError>> {
                    let label = value.label;
                    crate::programs::common::start_only("submit", &label, &attempt).await;
                    let gate = gate_name("submit", &label);
                    match ledger::wait_gate_or_stop(&gate, || stopped(&attempt)).await {
                        Ok(StoppableGateAnswer::Open) => {}
                        Ok(StoppableGateAnswer::Stopped(_)) => {
                            return Ok(Done {
                                stage: "submit".to_owned(),
                                label,
                            });
                        }
                        Ok(StoppableGateAnswer::TimedOut(closed)) => {
                            panic!("submit {label}: the gate {} was never opened", closed.gate)
                        }
                        Err(error) => panic!("submit {label}: the ledger failed: {error}"),
                    }
                    crate::programs::common::apply("submit", &label, &attempt).await;
                    Ok(Done {
                        stage: "submit".to_owned(),
                        label,
                    })
                }
            }

            async_effect_task!(
                Pay,
                name = "sig03_pay",
                input = PayIn,
                output = Payment,
                body = "pay",
                key = |input: &PayIn| input.expense_id.clone(),
                result = |input: PayIn| Payment {
                    expense_id: input.expense_id,
                    approver: input.approval.into_inner().approver,
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                Book,
                name = "sig03_book",
                input = Expense,
                output = Done,
                body = "book",
                key = |input: &Expense| input.expense_id.clone(),
                result = |input: Expense| Done {
                    stage: "book".to_owned(),
                    label: input.expense_id,
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                Audit,
                name = "sig03_audit",
                input = AuditIn,
                output = Audited,
                body = "audit",
                key = |input: &AuditIn| input.expense_id.clone(),
                result = |input: AuditIn| Audited {
                    expense_id: input.expense_id,
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                RaceObserve,
                name = "sig03_race_observe",
                input = RaceDone,
                output = RaceDone,
                body = "race_observe",
                key = |input: &RaceDone| input.label.clone(),
                result = |input: RaceDone| input,
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct SignalRace;

            #[horsies::workflow]
            impl Graph for SignalRace {
                const NAME: &'static str = "sig03_signal_race";
                const VERSION: u16 = 1;
                type Input = RaceIn;
                type Output = RaceDone;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        RaceIn {
                            label: "check".to_owned(),
                            timeout_ms: 1000,
                        },
                    )
                    .signal(RACE_SIGNAL)
                }

                fn build(g: &mut GraphBuilder, value: RaceIn) -> GraphEnd<RaceDone> {
                    let wait = g.signal_wait(
                        "wait",
                        RACE_SIGNAL.arrival_matching(&value.label),
                        Duration::from_millis(value.timeout_ms),
                    );
                    let observe = g.task_after(
                        "observe",
                        RaceObserve::call(RaceDone {
                            label: value.label.clone(),
                        }),
                        AllOf::new().ended(&wait),
                    );
                    g.end(&observe, AllOf::new().completed(&observe))
                }
            }

            pub struct SleepThenObserve;

            #[horsies::workflow]
            impl Graph for SleepThenObserve {
                const NAME: &'static str = "sig03_sleep_then_observe";
                const VERSION: u16 = 1;
                type Input = RaceDone;
                type Output = RaceDone;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        RaceDone {
                            label: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: RaceDone) -> GraphEnd<RaceDone> {
                    let nap = g.sleep("nap", NAP);
                    let observe = g.task_after(
                        "observe",
                        RaceObserve::call(value),
                        AllOf::new().completed(&nap),
                    );
                    g.end(&observe, AllOf::new().completed(&observe))
                }
            }

            pub struct ExpenseApproval;

            #[horsies::workflow]
            impl Graph for ExpenseApproval {
                const NAME: &'static str = "sig03_expense_approval";
                const VERSION: u16 = 1;
                type Input = Expense;
                type Output = Payment;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        Expense {
                            expense_id: "check".to_owned(),
                        },
                    )
                    .signal(MANAGER_APPROVAL)
                    .signal(FINANCE_APPROVAL)
                }

                fn build(g: &mut GraphBuilder, value: Expense) -> GraphEnd<Payment> {
                    let submitted = g.task(
                        "submit",
                        Submit::call(Label {
                            label: value.expense_id.clone(),
                        }),
                    );
                    let manager = g.signal_wait_after(
                        "manager",
                        MANAGER_APPROVAL.arrival_matching(&value.expense_id),
                        MANAGER_WINDOW,
                        AllOf::new().completed(&submitted),
                    );
                    let cool_off =
                        g.sleep_after("cool_off", COOL_OFF, AllOf::new().completed(&manager));
                    let paid = g.task_after(
                        "pay",
                        Pay::call(PayIn {
                            expense_id: value.expense_id.clone(),
                            approval: manager.value(),
                        }),
                        AllOf::new().completed(&manager).completed(&cool_off),
                    );
                    let finance = g.signal_wait_after(
                        "finance",
                        FINANCE_APPROVAL.arrival(),
                        FINANCE_WINDOW,
                        AllOf::new().completed(&submitted),
                    );
                    let booked = g.task_after(
                        "book",
                        Book::call(value.clone()),
                        AllOf::new().completed(&finance),
                    );
                    let audited = g.task_after(
                        "audit",
                        Audit::call(AuditIn {
                            expense_id: value.expense_id,
                        }),
                        AllOf::new().ended(&manager).ended(&finance),
                    );
                    g.end(
                        &paid,
                        AllOf::new()
                            .completed(&paid)
                            .completed(&audited)
                            .ended(&booked),
                    )
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<Submit>()
                    .task::<Pay>()
                    .task::<Book>()
                    .task::<Audit>()
                    .task::<RaceObserve>()
                    .graph::<ExpenseApproval>()
                    .graph::<SignalRace>()
                    .graph::<SleepThenObserve>()
            }

            pub fn expense_call(value: Expense) -> GraphCall<Expense, Payment> {
                ExpenseApproval::call(value)
            }

            pub fn race_call(value: RaceIn) -> GraphCall<RaceIn, RaceDone> {
                SignalRace::call(value)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => panic!("SIG-03 runs on isolated and shared_async seats"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::Isolated | Mode::SharedAsync => {
            mixed_worker(&format!("sig03-{}", mode.name()), ISOLATED_PROCESSES)
        }
        Mode::SharedThread => panic!("SIG-03 runs on isolated and shared_async seats"),
    }
}

/// A worker with one shared async seat, for the wake-ups of the graphs and for the tasks.
pub fn one_seat_worker() -> Worker {
    scenario_liveness(
        Worker::new("sig03-one-seat")
            .shared_async(SharedAsyncProcesses::new(shared_spec(1, 1, MAX_DRAIN_TIME)))
            .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT)),
    )
}

/// The graph `sleep_then_observe` on the shared async seats.
pub fn sleep_then_observe_call(input: RaceDone) -> GraphCall<RaceDone, RaceDone> {
    shared_async::SleepThenObserve::call(input)
}

/// The task `observe` as a task run of its own, on the shared async seats.
pub fn observe_call(input: RaceDone) -> TaskCall<RaceDone, RaceDone, NoError> {
    shared_async::RaceObserve::call(input)
}

pub fn expense_call(mode: Mode, input: Expense) -> GraphCall<Expense, Payment> {
    match mode {
        Mode::Isolated => isolated::expense_call(input),
        Mode::SharedAsync => shared_async::expense_call(input),
        Mode::SharedThread => panic!("SIG-03 runs on isolated and shared_async seats"),
    }
}

pub type ExpenseRef = horsies::GraphRunRef<Expense, Payment>;
pub type RaceRef = horsies::GraphRunRef<RaceIn, RaceDone>;

pub fn signal_race_definition() -> horsies::DefinitionRef<RaceRef> {
    isolated::SignalRace::definition()
}

/// The expense graph as a definition a step read takes.
pub fn expense_definition() -> horsies::DefinitionRef<ExpenseRef> {
    isolated::ExpenseApproval::definition()
}

pub fn race_call(mode: Mode, input: RaceIn) -> GraphCall<RaceIn, RaceDone> {
    match mode {
        Mode::Isolated => isolated::race_call(input),
        Mode::SharedAsync => shared_async::race_call(input),
        Mode::SharedThread => panic!("SIG-03 runs on isolated and shared_async seats"),
    }
}

pub fn expense_ref(id: horsies::WorkflowRunId) -> ExpenseRef {
    isolated::ExpenseApproval::ref_of(id)
}

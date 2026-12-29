//! Scenario CMP-04: account settlement.
//!
//! Durable `settle_accounts` starts eight children, waits for all of them, and records how each one ended in one
//! step. Five are durable `settle_account` children: a1 runs a gated step and completes; a2 returns `ACCOUNT_FROZEN`;
//! a3 runs a step that panics on every attempt; a4 waits for a `Hold` signal that never comes; a5 does the same under
//! a child deadline. Three are graph `ledger_check` children: their one node stands at a gate until the operator
//! fails l1 or cancels l2, and l3 has a child deadline. The bodies at gates end at the first stop request, so an
//! operator stop or a deadline ends them.

use std::convert::Infallible;
use std::time::Duration;

use perennial::blocking;
use perennial::{
    AllOf, Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec,
    BlockingTask, BlockingTaskSpec, BoundedWaitAnswer, BuiltInCode, ChildAtParentEnd, Definitions,
    DurableFunction, DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution, Graph,
    GraphBuilder, GraphEnd, GraphRunRef, GraphSpec, NoError, PerennialError, RunDeadline, RunStop,
    Signal, StepError, StopRequestAnswer, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext,
    sets::GraphChildEndReason,
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, StoppableGateAnswer};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, apply,
    apply_blocking, mixed_worker, start_only, start_only_blocking,
};
use crate::selection::Mode;

pub const HOLD_WINDOW: Duration = Duration::from_secs(5 * 60);
pub const CHILD_DEADLINE: Duration = Duration::from_secs(4);
pub const ISOLATED_PROCESSES: u32 = 4;
pub const BATCH_ID: &str = "batch1";
pub const ACCOUNTS: [&str; 5] = ["a1", "a2", "a3", "a4", "a5"];
pub const LEDGERS: [&str; 3] = ["l1", "l2", "l3"];
pub const FROZEN_REASON: &str = "chargeback";

pub const HOLD: Signal<Hold, Infallible> = Signal::new("cmp04_hold", 1);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Accounts {
    pub batch_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccountIn {
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Settled {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Settlement {
    pub batch_id: String,
    pub ends: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Recorded {
    pub batch_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hold {
    pub reason: String,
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

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum AccountFrozen {
    #[perennial(code = "ACCOUNT_FROZEN")]
    AccountFrozen { name: String, reason: String },
}

pub fn gate_name(stage: &str, label: &str) -> String {
    format!("{stage}:{label}")
}

pub fn describe_durable_child(
    outcome: Result<Settled, StepError<AccountFrozen, perennial::sets::DurableChildEndReason>>,
) -> String {
    match outcome {
        Ok(_) => "COMPLETED".to_owned(),
        Err(StepError::Failed(AccountFrozen::AccountFrozen { reason, .. })) => {
            format!("DECLARED ACCOUNT_FROZEN {reason}")
        }
        Err(StepError::NotCompleted(not_completed)) => match not_completed.reason {
            perennial::sets::DurableChildEndReason::BuiltInFailure(reason) => {
                format!("FAILED {}", reason.code.text())
            }
            perennial::sets::DurableChildEndReason::FailedOutcomeReturned(reason) => {
                format!("FAILED {}", perennial::Reason::code(&reason).text())
            }
            perennial::sets::DurableChildEndReason::Cancelled(reason) => {
                format!("CANCELLED {}", reason.code.text())
            }
            perennial::sets::DurableChildEndReason::DeadlinePassed(reason) => {
                format!("DEADLINE_PASSED {}", reason.code.text())
            }
        },
    }
}

pub fn describe_graph_child(
    outcome: Result<Done, StepError<NoError, GraphChildEndReason>>,
) -> String {
    match outcome {
        Ok(_) => "COMPLETED".to_owned(),
        Err(StepError::Failed(never)) => match never {},
        Err(StepError::NotCompleted(not_completed)) => match not_completed.reason {
            GraphChildEndReason::BuiltInFailure(reason) => {
                format!("FAILED {}", reason.code.text())
            }
            GraphChildEndReason::FailedOutcomeReturned(reason) => {
                format!("FAILED {}", perennial::Reason::code(&reason).text())
            }
            GraphChildEndReason::Cancelled(reason) => {
                format!("CANCELLED {}", reason.code.text())
            }
            GraphChildEndReason::DeadlinePassed(reason) => {
                format!("DEADLINE_PASSED {}", reason.code.text())
            }
            GraphChildEndReason::EndJoinNotMet(_) => "FAILED END_JOIN_NOT_MET".to_owned(),
        },
    }
}

fn loss_retry() -> perennial::Retry<NoError> {
    perennial::Retry::fixed(3, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

fn exception_retry() -> perennial::Retry<NoError> {
    perennial::Retry::fixed(2, RETRY_DELAY).on_built_in(&[BuiltInCode::UnhandledException])
}

fn stopped(attempt: &Attempt) -> bool {
    matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
}

fn stopped_blocking(attempt: &blocking::Attempt) -> bool {
    matches!(attempt.stop_request(), StopRequestAnswer::StopRequested(_))
}

fn gate_defect(body: &str, key: &str, error: &ledger::LedgerError) -> ! {
    panic!("{body} {key}: the ledger failed: {error}")
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct SettleStep;

            #[perennial::task]
            impl Task for SettleStep {
                const NAME: &'static str = "cmp04_settle";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry(loss_retry())
                }

                async fn run(attempt: Attempt, input: Label) -> Result<Done, AttemptStop<NoError>> {
                    let label = input.label;
                    start_only("settle", &label, &attempt).await;
                    let gate = gate_name("settle", &label);
                    match ledger::wait_gate_or_stop(&gate, || stopped(&attempt)).await {
                        Ok(StoppableGateAnswer::Open) => {}
                        Ok(StoppableGateAnswer::Stopped(_)) => {
                            return Ok(Done {
                                stage: "settle".to_owned(),
                                label,
                            });
                        }
                        Ok(StoppableGateAnswer::TimedOut(closed)) => {
                            panic!("settle {label}: the gate {} was never opened", closed.gate)
                        }
                        Err(error) => gate_defect("settle", &label, &error),
                    }
                    apply("settle", &label, &attempt).await;
                    Ok(Done {
                        stage: "settle".to_owned(),
                        label,
                    })
                }
            }

            pub struct LedgerStep;

            #[perennial::task]
            impl Task for LedgerStep {
                const NAME: &'static str = "cmp04_ledger";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry(loss_retry())
                }

                async fn run(attempt: Attempt, input: Label) -> Result<Done, AttemptStop<NoError>> {
                    let label = input.label;
                    start_only("ledger", &label, &attempt).await;
                    let gate = gate_name("ledger", &label);
                    match ledger::wait_gate_or_stop(&gate, || stopped(&attempt)).await {
                        Ok(StoppableGateAnswer::Open) => {}
                        Ok(StoppableGateAnswer::Stopped(_)) => {
                            return Ok(Done {
                                stage: "ledger".to_owned(),
                                label,
                            });
                        }
                        Ok(StoppableGateAnswer::TimedOut(closed)) => {
                            panic!("ledger {label}: the gate {} was never opened", closed.gate)
                        }
                        Err(error) => gate_defect("ledger", &label, &error),
                    }
                    apply("ledger", &label, &attempt).await;
                    Ok(Done {
                        stage: "ledger".to_owned(),
                        label,
                    })
                }
            }

            pub struct FlakyStep;

            #[perennial::task]
            impl Task for FlakyStep {
                const NAME: &'static str = "cmp04_flaky";
                type Input = Label;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT).retry(exception_retry())
                }

                async fn run(attempt: Attempt, input: Label) -> Result<Done, AttemptStop<NoError>> {
                    start_only("flaky", &input.label, &attempt).await;
                    panic!("flaky {}: raises on every attempt, on purpose", input.label);
                }
            }

            async_effect_task!(
                RecordSettlement,
                name = "cmp04_record_settlement",
                input = Settlement,
                output = Recorded,
                body = "settlement",
                key = |input: &Settlement| input.batch_id.clone(),
                result = |input: Settlement| Recorded {
                    batch_id: input.batch_id
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct LedgerCheck;

            #[perennial::workflow]
            impl Graph for LedgerCheck {
                const NAME: &'static str = "cmp04_ledger_check";
                const VERSION: u16 = 1;
                type Input = Label;
                type Output = Done;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        Label {
                            label: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: Label) -> GraphEnd<Done> {
                    let check = g.task("check", LedgerStep::node_call(value));
                    g.end(&check, AllOf::new().completed(&check))
                }
            }

            pub struct SettleAccount;

            #[perennial::workflow]
            impl DurableFunction for SettleAccount {
                const NAME: &'static str = "cmp04_settle_account";
                const VERSION: u16 = 1;
                type Input = AccountIn;
                type Output = Settled;
                type Error = AccountFrozen;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE).signal(HOLD)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: AccountIn,
                ) -> Result<Settled, RunStop<AccountFrozen>> {
                    let label = Label {
                        label: value.name.clone(),
                    };
                    match value.kind.as_str() {
                        "complete" => match ctx.run_step(SettleStep::step_call(label)).await {
                            Ok(_) => Ok(Settled { name: value.name }),
                            Err(failure) => Err(failure.into()),
                        },
                        "frozen" => Err(AccountFrozen::AccountFrozen {
                            name: value.name,
                            reason: FROZEN_REASON.to_owned(),
                        }
                        .into()),
                        "exhaust" => match ctx.run_step(FlakyStep::step_call(label)).await {
                            Ok(_) => Ok(Settled { name: value.name }),
                            Err(failure) => Err(failure.into()),
                        },
                        _ => match ctx.wait(HOLD.arrival(), HOLD_WINDOW).await {
                            BoundedWaitAnswer::Member(_) => Ok(Settled { name: value.name }),
                            BoundedWaitAnswer::TimeReached(_) => Ok(Settled {
                                name: format!("{} expired", value.name),
                            }),
                        },
                    }
                }
            }

            pub struct SettleAccounts;

            #[perennial::workflow]
            impl DurableFunction for SettleAccounts {
                const NAME: &'static str = "cmp04_settle_accounts";
                const VERSION: u16 = 1;
                type Input = Accounts;
                type Output = Settlement;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: Accounts,
                ) -> Result<Settlement, RunStop<NoError>> {
                    let account = |name: &str, kind: &str| AccountIn {
                        name: name.to_owned(),
                        kind: kind.to_owned(),
                    };
                    let a1 = ctx
                        .start_child(
                            SettleAccount::child_call(account("a1", "complete")),
                            ChildAtParentEnd::Cancel,
                        )
                        .await;
                    let a2 = ctx
                        .start_child(
                            SettleAccount::child_call(account("a2", "frozen")),
                            ChildAtParentEnd::Cancel,
                        )
                        .await;
                    let a3 = ctx
                        .start_child(
                            SettleAccount::child_call(account("a3", "exhaust")),
                            ChildAtParentEnd::Cancel,
                        )
                        .await;
                    let a4 = ctx
                        .start_child(
                            SettleAccount::child_call(account("a4", "hold")),
                            ChildAtParentEnd::Cancel,
                        )
                        .await;
                    let a5 = ctx
                        .start_child(
                            SettleAccount::child_call(account("a5", "hold"))
                                .deadline(RunDeadline::After(CHILD_DEADLINE)),
                            ChildAtParentEnd::Cancel,
                        )
                        .await;
                    let l1 = ctx
                        .start_child(
                            LedgerCheck::child_call(Label {
                                label: "l1".to_owned(),
                            }),
                            ChildAtParentEnd::Cancel,
                        )
                        .await;
                    let l2 = ctx
                        .start_child(
                            LedgerCheck::child_call(Label {
                                label: "l2".to_owned(),
                            }),
                            ChildAtParentEnd::Cancel,
                        )
                        .await;
                    let l3 = ctx
                        .start_child(
                            LedgerCheck::child_call(Label {
                                label: "l3".to_owned(),
                            })
                            .deadline(RunDeadline::After(CHILD_DEADLINE)),
                            ChildAtParentEnd::Cancel,
                        )
                        .await;
                    let (a1, a2, a3, a4, a5, l1, l2, l3) =
                        ctx.wait_all((a1, a2, a3, a4, a5, l1, l2, l3)).await;
                    let names = ACCOUNTS.into_iter().chain(LEDGERS);
                    let ends = names
                        .zip([
                            describe_durable_child(a1),
                            describe_durable_child(a2),
                            describe_durable_child(a3),
                            describe_durable_child(a4),
                            describe_durable_child(a5),
                            describe_graph_child(l1),
                            describe_graph_child(l2),
                            describe_graph_child(l3),
                        ])
                        .map(|(name, text)| (name.to_owned(), text))
                        .collect();
                    let settlement = Settlement {
                        batch_id: value.batch_id,
                        ends,
                    };
                    ctx.run_step(RecordSettlement::step_call(settlement.clone()))
                        .await?;
                    Ok(settlement)
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<SettleStep>()
                    .task::<LedgerStep>()
                    .task::<FlakyStep>()
                    .task::<RecordSettlement>()
                    .durable_function::<SettleAccounts>()
                    .durable_function::<SettleAccount>()
                    .graph::<LedgerCheck>()
            }

            pub fn accounts_call(
                value: Accounts,
            ) -> DurableFunctionCall<Accounts, Settlement, NoError> {
                SettleAccounts::call(value)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub mod shared_thread {
    use super::*;

    pub struct SettleStep;

    #[perennial::task]
    impl BlockingTask for SettleStep {
        const NAME: &'static str = "cmp04_settle";
        type Input = Label;
        type Output = Done;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(loss_retry())
        }

        fn run(attempt: blocking::Attempt, input: Label) -> Result<Done, AttemptStop<NoError>> {
            let label = input.label;
            start_only_blocking("settle", &label, &attempt);
            let gate = gate_name("settle", &label);
            match ledger::wait_gate_or_stop_blocking(&gate, || stopped_blocking(&attempt)) {
                Ok(StoppableGateAnswer::Open) => {}
                Ok(StoppableGateAnswer::Stopped(_)) => {
                    return Ok(Done {
                        stage: "settle".to_owned(),
                        label,
                    });
                }
                Ok(StoppableGateAnswer::TimedOut(closed)) => {
                    panic!("settle {label}: the gate {} was never opened", closed.gate)
                }
                Err(error) => gate_defect("settle", &label, &error),
            }
            apply_blocking("settle", &label, &attempt);
            Ok(Done {
                stage: "settle".to_owned(),
                label,
            })
        }
    }

    pub struct LedgerStep;

    #[perennial::task]
    impl BlockingTask for LedgerStep {
        const NAME: &'static str = "cmp04_ledger";
        type Input = Label;
        type Output = Done;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(loss_retry())
        }

        fn run(attempt: blocking::Attempt, input: Label) -> Result<Done, AttemptStop<NoError>> {
            let label = input.label;
            start_only_blocking("ledger", &label, &attempt);
            let gate = gate_name("ledger", &label);
            match ledger::wait_gate_or_stop_blocking(&gate, || stopped_blocking(&attempt)) {
                Ok(StoppableGateAnswer::Open) => {}
                Ok(StoppableGateAnswer::Stopped(_)) => {
                    return Ok(Done {
                        stage: "ledger".to_owned(),
                        label,
                    });
                }
                Ok(StoppableGateAnswer::TimedOut(closed)) => {
                    panic!("ledger {label}: the gate {} was never opened", closed.gate)
                }
                Err(error) => gate_defect("ledger", &label, &error),
            }
            apply_blocking("ledger", &label, &attempt);
            Ok(Done {
                stage: "ledger".to_owned(),
                label,
            })
        }
    }

    pub struct FlakyStep;

    #[perennial::task]
    impl BlockingTask for FlakyStep {
        const NAME: &'static str = "cmp04_flaky";
        type Input = Label;
        type Output = Done;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT).retry(exception_retry())
        }

        fn run(attempt: blocking::Attempt, input: Label) -> Result<Done, AttemptStop<NoError>> {
            start_only_blocking("flaky", &input.label, &attempt);
            panic!("flaky {}: raises on every attempt, on purpose", input.label);
        }
    }

    blocking_effect_task!(
        RecordSettlement,
        name = "cmp04_record_settlement",
        input = Settlement,
        output = Recorded,
        body = "settlement",
        key = |input: &Settlement| input.batch_id.clone(),
        result = |input: Settlement| Recorded {
            batch_id: input.batch_id
        },
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );

    pub struct LedgerCheck;

    #[perennial::workflow]
    impl Graph for LedgerCheck {
        const NAME: &'static str = "cmp04_ledger_check";
        const VERSION: u16 = 1;
        type Input = Label;
        type Output = Done;

        fn spec() -> GraphSpec<Self> {
            GraphSpec::new(
                Execution::Shared,
                WORKFLOW_DEADLINE,
                Label {
                    label: "check".to_owned(),
                },
            )
        }

        fn build(g: &mut GraphBuilder, value: Label) -> GraphEnd<Done> {
            let check = g.task("check", LedgerStep::node_call(value));
            g.end(&check, AllOf::new().completed(&check))
        }
    }

    pub struct SettleAccount;

    #[perennial::workflow]
    impl BlockingDurableFunction for SettleAccount {
        const NAME: &'static str = "cmp04_settle_account";
        const VERSION: u16 = 1;
        type Input = AccountIn;
        type Output = Settled;
        type Error = AccountFrozen;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE).signal(HOLD)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: AccountIn,
        ) -> Result<Settled, RunStop<AccountFrozen>> {
            let label = Label {
                label: value.name.clone(),
            };
            match value.kind.as_str() {
                "complete" => match ctx.run_step(SettleStep::step_call(label)) {
                    Ok(_) => Ok(Settled { name: value.name }),
                    Err(failure) => Err(failure.into()),
                },
                "frozen" => Err(AccountFrozen::AccountFrozen {
                    name: value.name,
                    reason: FROZEN_REASON.to_owned(),
                }
                .into()),
                "exhaust" => match ctx.run_step(FlakyStep::step_call(label)) {
                    Ok(_) => Ok(Settled { name: value.name }),
                    Err(failure) => Err(failure.into()),
                },
                _ => match ctx.wait(HOLD.arrival(), HOLD_WINDOW) {
                    BoundedWaitAnswer::Member(_) => Ok(Settled { name: value.name }),
                    BoundedWaitAnswer::TimeReached(_) => Ok(Settled {
                        name: format!("{} expired", value.name),
                    }),
                },
            }
        }
    }

    pub struct SettleAccounts;

    #[perennial::workflow]
    impl BlockingDurableFunction for SettleAccounts {
        const NAME: &'static str = "cmp04_settle_accounts";
        const VERSION: u16 = 1;
        type Input = Accounts;
        type Output = Settlement;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: Accounts,
        ) -> Result<Settlement, RunStop<NoError>> {
            let account = |name: &str, kind: &str| AccountIn {
                name: name.to_owned(),
                kind: kind.to_owned(),
            };
            let a1 = ctx.start_child(
                SettleAccount::child_call(account("a1", "complete")),
                ChildAtParentEnd::Cancel,
            );
            let a2 = ctx.start_child(
                SettleAccount::child_call(account("a2", "frozen")),
                ChildAtParentEnd::Cancel,
            );
            let a3 = ctx.start_child(
                SettleAccount::child_call(account("a3", "exhaust")),
                ChildAtParentEnd::Cancel,
            );
            let a4 = ctx.start_child(
                SettleAccount::child_call(account("a4", "hold")),
                ChildAtParentEnd::Cancel,
            );
            let a5 = ctx.start_child(
                SettleAccount::child_call(account("a5", "hold"))
                    .deadline(RunDeadline::After(CHILD_DEADLINE)),
                ChildAtParentEnd::Cancel,
            );
            let l1 = ctx.start_child(
                LedgerCheck::child_call(Label {
                    label: "l1".to_owned(),
                }),
                ChildAtParentEnd::Cancel,
            );
            let l2 = ctx.start_child(
                LedgerCheck::child_call(Label {
                    label: "l2".to_owned(),
                }),
                ChildAtParentEnd::Cancel,
            );
            let l3 = ctx.start_child(
                LedgerCheck::child_call(Label {
                    label: "l3".to_owned(),
                })
                .deadline(RunDeadline::After(CHILD_DEADLINE)),
                ChildAtParentEnd::Cancel,
            );
            let (a1, a2, a3, a4, a5, l1, l2, l3) = ctx.wait_all((a1, a2, a3, a4, a5, l1, l2, l3));
            let names = ACCOUNTS.into_iter().chain(LEDGERS);
            let ends = names
                .zip([
                    describe_durable_child(a1),
                    describe_durable_child(a2),
                    describe_durable_child(a3),
                    describe_durable_child(a4),
                    describe_durable_child(a5),
                    describe_graph_child(l1),
                    describe_graph_child(l2),
                    describe_graph_child(l3),
                ])
                .map(|(name, text)| (name.to_owned(), text))
                .collect();
            let settlement = Settlement {
                batch_id: value.batch_id,
                ends,
            };
            ctx.run_step(RecordSettlement::step_call(settlement.clone()))?;
            Ok(settlement)
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<SettleStep>()
            .blocking_task::<LedgerStep>()
            .blocking_task::<FlakyStep>()
            .blocking_task::<RecordSettlement>()
            .blocking_durable_function::<SettleAccounts>()
            .blocking_durable_function::<SettleAccount>()
            .graph::<LedgerCheck>()
    }

    pub fn accounts_call(value: Accounts) -> DurableFunctionCall<Accounts, Settlement, NoError> {
        SettleAccounts::call(value)
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions(),
        Mode::SharedThread => shared_thread::definitions(),
    }
}

pub fn worker(mode: Mode) -> Worker {
    mixed_worker(&format!("cmp04-{}", mode.name()), ISOLATED_PROCESSES)
}

pub fn accounts_call(
    mode: Mode,
    value: Accounts,
) -> DurableFunctionCall<Accounts, Settlement, NoError> {
    match mode {
        Mode::Isolated => isolated::accounts_call(value),
        Mode::SharedAsync => shared_async::accounts_call(value),
        Mode::SharedThread => shared_thread::accounts_call(value),
    }
}

pub type AccountsRef = DurableRunRef<Accounts, Settlement, NoError>;
pub type SettleAccountRef = DurableRunRef<AccountIn, Settled, AccountFrozen>;
pub type LedgerCheckRef = GraphRunRef<Label, Done>;
pub type SettleTaskRef = TaskRunRef<Label, Done, NoError>;
pub type FlakyTaskRef = TaskRunRef<Label, Done, NoError>;
pub type LedgerTaskRef = TaskRunRef<Label, Done, NoError>;

pub fn accounts_ref(id: perennial::WorkflowRunId) -> AccountsRef {
    isolated::SettleAccounts::ref_of(id)
}

pub fn settle_account_ref(id: perennial::WorkflowRunId) -> SettleAccountRef {
    isolated::SettleAccount::ref_of(id)
}

pub fn ledger_check_ref(id: perennial::WorkflowRunId) -> LedgerCheckRef {
    isolated::LedgerCheck::ref_of(id)
}

pub fn settle_task_ref(id: perennial::TaskRunId) -> SettleTaskRef {
    isolated::SettleStep::ref_of(id)
}

pub fn flaky_task_ref(id: perennial::TaskRunId) -> FlakyTaskRef {
    isolated::FlakyStep::ref_of(id)
}

pub fn ledger_task_ref(id: perennial::TaskRunId) -> LedgerTaskRef {
    isolated::LedgerStep::ref_of(id)
}

pub fn settle_account_definition() -> perennial::DefinitionRef<SettleAccountRef> {
    isolated::SettleAccount::definition()
}

pub fn ledger_check_definition() -> perennial::DefinitionRef<LedgerCheckRef> {
    isolated::LedgerCheck::definition()
}

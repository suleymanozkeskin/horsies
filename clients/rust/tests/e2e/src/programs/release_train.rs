//! Scenario CMP-08: release train.
//!
//! Graph `release_train` runs, in one graph:
//! - three child graphs: `build_a` (completes at once), `build_b` (waits for a signal) and `build_c` (starts after `build_a`;
//!   its task stands at the gate `train` and then fails, so its end join cannot hold);
//! - the node `first_build`, a task that waits for any of the three builds (`AnyOf`): it starts when `build_a` completes,
//!   while `build_b` and `build_c` are open, and reports how each build ended;
//! - three child durable functions: `test_x` (its step stands at the gate `train`, then completes), `test_y` (completes)
//!   and `test_z` (returns a declared error), and the node `quorum` that waits for two of them (`QuorumOf`);
//! - a skip chain: the task `lint` fails; the child graph `docs` waits for `lint` and is skipped; the task `publish_docs`
//!   waits for `docs` and is skipped; the child durable `announce_docs` waits for `publish_docs` and is skipped;
//!   the node `audit` waits for the end of `lint` and of `docs` and reports them;
//! - a nested child graph `deep` whose own child graph fails (EndJoinNotMet at depth 2).
//!
//! The end is the output of `quorum`; the run completes when `quorum`, `audit` and `first_build` complete.

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    AllOf, AnyOf, Attempt, AttemptStop, DefinitionRef, Definitions, DurableFunction,
    DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphRunRef, GraphSpec, NoError, NodeOutcome, NodeOutcomeValue, PerennialError, QuorumOf,
    RunStop, Signal, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext, outcomes_of,
    sets::{GraphNodeEndReason, NodeEndReason},
};
use serde::{Deserialize, Serialize};

use crate::ledger::{self, BodyAttempt, GateAnswer, LedgerError};
use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, loss_retry, mixed_worker,
    start_only,
};
use crate::selection::Mode;

pub const TRAIN_GATE: &str = "train";
pub const HOLD_WINDOW: Duration = Duration::from_secs(5 * 60);
pub const ISOLATED_PROCESSES: u32 = 4;
pub const TRAIN_ID: &str = "t1";
pub const NOTED_BUILDS: [&str; 1] = ["a"];
pub const TESTS: [&str; 3] = ["x", "y", "z"];
pub const PROBE_MEMBERS: [&str; 2] = ["fast", "held"];

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum BuildBroken {
    #[perennial(code = "BUILD_BROKEN")]
    BuildBroken { name: String },
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum SuiteFailed {
    #[perennial(code = "TEST_FAILED")]
    TestFailed { name: String },
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum LintFailed {
    #[perennial(code = "LINT_FAILED")]
    LintFailed { train_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Train {
    pub train_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuildIn {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Built {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TestIn {
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Tested {
    pub name: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NoteIn {
    pub train_id: String,
    pub outcomes: Vec<NodeOutcomeValue<Built, NoError, GraphNodeEndReason>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Note {
    pub train_id: String,
    pub ends: Vec<(String, String)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProbeNoteIn {
    pub train_id: String,
    pub outcomes: Vec<NodeOutcomeValue<Built, NoError, GraphNodeEndReason>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QuorumIn {
    pub train_id: String,
    pub outcomes: Vec<NodeOutcomeValue<Tested, SuiteFailed, NodeEndReason>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuorumValue {
    pub train_id: String,
    pub ends: Vec<(String, String)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LintIn {
    pub train_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Linted {
    pub train_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DocsIn {
    pub train_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditIn {
    pub train_id: String,
    pub lint: NodeOutcomeValue<Linted, LintFailed, NodeEndReason>,
    pub docs: NodeOutcomeValue<Built, NoError, GraphNodeEndReason>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Audit {
    pub train_id: String,
    pub lint: String,
    pub docs: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Go {
    pub build: String,
}

pub const GO: Signal<Go, Infallible> = Signal::new("cmp08_go", 1);

pub fn describe_graph_outcome(outcome: NodeOutcome<Built, NoError, GraphNodeEndReason>) -> String {
    match outcome {
        NodeOutcome::Completed(_) => "COMPLETED".to_owned(),
        NodeOutcome::Failed(never) => match never {},
        NodeOutcome::NotCompleted(not_completed) => match not_completed.reason {
            GraphNodeEndReason::BuiltInFailure(reason) => {
                format!("FAILED {}", reason.code.text())
            }
            GraphNodeEndReason::FailedOutcomeReturned(reason) => {
                format!("FAILED {}", perennial::Reason::code(&reason).text())
            }
            GraphNodeEndReason::Cancelled(reason) => {
                format!("CANCELLED {}", reason.code.text())
            }
            GraphNodeEndReason::DeadlinePassed(reason) => {
                format!("DEADLINE_PASSED {}", reason.code.text())
            }
            GraphNodeEndReason::EndJoinNotMet(_) => "FAILED EndJoinNotMet".to_owned(),
            GraphNodeEndReason::NodeSkipped(_) => "SKIPPED".to_owned(),
        },
        NodeOutcome::NodeNotEnded(_) => "NOT_ENDED".to_owned(),
    }
}

pub fn describe_test_outcome(outcome: NodeOutcome<Tested, SuiteFailed, NodeEndReason>) -> String {
    match outcome {
        NodeOutcome::Completed(_) => "COMPLETED".to_owned(),
        NodeOutcome::Failed(_) => "DECLARED TEST_FAILED".to_owned(),
        NodeOutcome::NotCompleted(not_completed) => match not_completed.reason {
            NodeEndReason::BuiltInFailure(reason) => {
                format!("FAILED {}", reason.code.text())
            }
            NodeEndReason::FailedOutcomeReturned(reason) => {
                format!("FAILED {}", perennial::Reason::code(&reason).text())
            }
            NodeEndReason::Cancelled(reason) => format!("CANCELLED {}", reason.code.text()),
            NodeEndReason::DeadlinePassed(reason) => {
                format!("DEADLINE_PASSED {}", reason.code.text())
            }
            NodeEndReason::NodeSkipped(_) => "SKIPPED".to_owned(),
        },
        NodeOutcome::NodeNotEnded(_) => "NOT_ENDED".to_owned(),
    }
}

pub fn describe_lint_outcome(outcome: NodeOutcome<Linted, LintFailed, NodeEndReason>) -> String {
    match outcome {
        NodeOutcome::Completed(_) => "COMPLETED".to_owned(),
        NodeOutcome::Failed(_) => "DECLARED LINT_FAILED".to_owned(),
        NodeOutcome::NotCompleted(not_completed) => match not_completed.reason {
            NodeEndReason::BuiltInFailure(reason) => {
                format!("FAILED {}", reason.code.text())
            }
            NodeEndReason::FailedOutcomeReturned(reason) => {
                format!("FAILED {}", perennial::Reason::code(&reason).text())
            }
            NodeEndReason::Cancelled(reason) => format!("CANCELLED {}", reason.code.text()),
            NodeEndReason::DeadlinePassed(reason) => {
                format!("DEADLINE_PASSED {}", reason.code.text())
            }
            NodeEndReason::NodeSkipped(_) => "SKIPPED".to_owned(),
        },
        NodeOutcome::NodeNotEnded(_) => "NOT_ENDED".to_owned(),
    }
}

fn ledger_defect(body: &str, key: &str, error: &LedgerError) -> ! {
    panic!("{body} {key}: the ledger failed: {error}")
}

macro_rules! zip_ends {
    ($names:expr, $outcomes:expr, $describe:expr) => {{
        assert_eq!(
            $outcomes.len(),
            $names.len(),
            "cmp08: {} outcomes for {} names",
            $outcomes.len(),
            $names.len()
        );
        $names
            .iter()
            .zip($outcomes.into_iter())
            .map(|(name, outcome)| ((*name).to_owned(), $describe(outcome.into_inner())))
            .collect()
    }};
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            async_effect_task!(
                BuildTask,
                name = "cmp08_build",
                input = BuildIn,
                output = Built,
                body = "build",
                key = |input: &BuildIn| input.name.clone(),
                result = |input: BuildIn| Built { name: input.name },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct BreakTask;

            #[perennial::task]
            impl Task for BreakTask {
                const NAME: &'static str = "cmp08_break";
                type Input = BuildIn;
                type Output = Built;
                type Error = BuildBroken;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry(loss_retry())
                }

                async fn run(
                    attempt: Attempt,
                    value: BuildIn,
                ) -> Result<Built, AttemptStop<BuildBroken>> {
                    let facts = BodyAttempt::of_attempt(&attempt);
                    if let Err(error) = ledger::record_start("break", &value.name, &facts).await {
                        ledger_defect("break", &value.name, &error);
                    }
                    match ledger::wait_gate(TRAIN_GATE).await {
                        Ok(GateAnswer::Open) => {
                            Err(BuildBroken::BuildBroken { name: value.name }.into())
                        }
                        Ok(GateAnswer::TimedOut(closed)) => {
                            panic!(
                                "break {}: the gate {} was never opened",
                                value.name, closed.gate
                            )
                        }
                        Err(error) => ledger_defect("break", &value.name, &error),
                    }
                }
            }

            pub struct InnerBreakTask;

            #[perennial::task]
            impl Task for InnerBreakTask {
                const NAME: &'static str = "cmp08_inner_break";
                type Input = BuildIn;
                type Output = Built;
                type Error = BuildBroken;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: BuildIn,
                ) -> Result<Built, AttemptStop<BuildBroken>> {
                    let facts = BodyAttempt::of_attempt(&attempt);
                    if let Err(error) =
                        ledger::record_start("inner_break", &value.name, &facts).await
                    {
                        ledger_defect("inner_break", &value.name, &error);
                    }
                    Err(BuildBroken::BuildBroken { name: value.name }.into())
                }
            }

            async_effect_task!(
                NoteTask,
                name = "cmp08_note",
                input = NoteIn,
                output = Note,
                body = "note",
                key = |input: &NoteIn| input.train_id.clone(),
                result = |input: NoteIn| Note {
                    train_id: input.train_id,
                    ends: zip_ends!(NOTED_BUILDS, input.outcomes, describe_graph_outcome),
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                ProbeNoteTask,
                name = "cmp08_probe_note",
                input = ProbeNoteIn,
                output = Note,
                body = "probe_note",
                key = |input: &ProbeNoteIn| input.train_id.clone(),
                result = |input: ProbeNoteIn| Note {
                    train_id: input.train_id,
                    ends: zip_ends!(PROBE_MEMBERS, input.outcomes, describe_graph_outcome),
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                TestOkStep,
                name = "cmp08_test_ok",
                input = TestIn,
                output = Tested,
                body = "test",
                key = |input: &TestIn| input.name.clone(),
                result = |input: TestIn| Tested { name: input.name },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                TestGatedStep,
                name = "cmp08_test_gated",
                input = TestIn,
                output = Tested,
                body = "test",
                key = |input: &TestIn| input.name.clone(),
                result = |input: TestIn| Tested { name: input.name },
                gate = Some(TRAIN_GATE),
                spec = TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry(loss_retry()),
            );

            async_effect_task!(
                QuorumTask,
                name = "cmp08_quorum",
                input = QuorumIn,
                output = QuorumValue,
                body = "quorum",
                key = |input: &QuorumIn| input.train_id.clone(),
                result = |input: QuorumIn| QuorumValue {
                    train_id: input.train_id,
                    ends: zip_ends!(TESTS, input.outcomes, describe_test_outcome),
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct LintTask;

            #[perennial::task]
            impl Task for LintTask {
                const NAME: &'static str = "cmp08_lint";
                type Input = LintIn;
                type Output = Linted;
                type Error = LintFailed;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: LintIn,
                ) -> Result<Linted, AttemptStop<LintFailed>> {
                    start_only("lint_attempts", &value.train_id, &attempt).await;
                    apply("lint_attempts", &value.train_id, &attempt).await;
                    Err(LintFailed::LintFailed {
                        train_id: value.train_id,
                    }
                    .into())
                }
            }

            async_effect_task!(
                PublishTask,
                name = "cmp08_publish_docs",
                input = DocsIn,
                output = Built,
                body = "publish_docs",
                key = |input: &DocsIn| input.train_id.clone(),
                result = |_input: DocsIn| Built {
                    name: "docs".to_owned()
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                DocsTask,
                name = "cmp08_docs_task",
                input = DocsIn,
                output = Built,
                body = "docs",
                key = |input: &DocsIn| input.train_id.clone(),
                result = |_input: DocsIn| Built {
                    name: "docs".to_owned()
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                AnnounceTask,
                name = "cmp08_announce",
                input = DocsIn,
                output = Built,
                body = "announce",
                key = |input: &DocsIn| input.train_id.clone(),
                result = |_input: DocsIn| Built {
                    name: "announce".to_owned()
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                AuditTask,
                name = "cmp08_audit",
                input = AuditIn,
                output = Audit,
                body = "audit",
                key = |input: &AuditIn| input.train_id.clone(),
                result = |input: AuditIn| Audit {
                    train_id: input.train_id,
                    lint: describe_lint_outcome(input.lint.into_inner()),
                    docs: describe_graph_outcome(input.docs.into_inner()),
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            fn build_check() -> BuildIn {
                BuildIn {
                    name: "check".to_owned(),
                }
            }

            pub struct BuildOk;

            #[perennial::workflow]
            impl Graph for BuildOk {
                const NAME: &'static str = "cmp08_build_ok";
                const VERSION: u16 = 1;
                type Input = BuildIn;
                type Output = Built;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new($execution, WORKFLOW_DEADLINE, build_check())
                }

                fn build(g: &mut GraphBuilder, value: BuildIn) -> GraphEnd<Built> {
                    let work = g.task("work", BuildTask::node_call(value));
                    g.end(&work, AllOf::new().completed(&work))
                }
            }

            pub struct BuildHold;

            #[perennial::workflow]
            impl Graph for BuildHold {
                const NAME: &'static str = "cmp08_build_hold";
                const VERSION: u16 = 1;
                type Input = BuildIn;
                type Output = Built;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new($execution, WORKFLOW_DEADLINE, build_check()).signal(GO)
                }

                fn build(g: &mut GraphBuilder, value: BuildIn) -> GraphEnd<Built> {
                    let hold = g.signal_wait("hold", GO.arrival(), HOLD_WINDOW);
                    let work = g.task_after(
                        "work",
                        BuildTask::node_call(value),
                        AllOf::new().completed(&hold),
                    );
                    g.end(&work, AllOf::new().completed(&work))
                }
            }

            pub struct BuildFail;

            #[perennial::workflow]
            impl Graph for BuildFail {
                const NAME: &'static str = "cmp08_build_fail";
                const VERSION: u16 = 1;
                type Input = BuildIn;
                type Output = Built;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new($execution, WORKFLOW_DEADLINE, build_check())
                }

                fn build(g: &mut GraphBuilder, value: BuildIn) -> GraphEnd<Built> {
                    let broken = g.task("broken", BreakTask::node_call(value.clone()));
                    let seal = g.task_after(
                        "seal",
                        BuildTask::node_call(value),
                        AllOf::new().completed(&broken),
                    );
                    g.end(&seal, AllOf::new().completed(&seal))
                }
            }

            pub struct InnerGraph;

            #[perennial::workflow]
            impl Graph for InnerGraph {
                const NAME: &'static str = "cmp08_inner_graph";
                const VERSION: u16 = 1;
                type Input = BuildIn;
                type Output = Built;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new($execution, WORKFLOW_DEADLINE, build_check())
                }

                fn build(g: &mut GraphBuilder, value: BuildIn) -> GraphEnd<Built> {
                    let broken = g.task("broken", InnerBreakTask::node_call(value.clone()));
                    let seal = g.task_after(
                        "seal",
                        BuildTask::node_call(value),
                        AllOf::new().completed(&broken),
                    );
                    g.end(&seal, AllOf::new().completed(&seal))
                }
            }

            pub struct DeepGraph;

            #[perennial::workflow]
            impl Graph for DeepGraph {
                const NAME: &'static str = "cmp08_deep_graph";
                const VERSION: u16 = 1;
                type Input = BuildIn;
                type Output = Built;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new($execution, WORKFLOW_DEADLINE, build_check())
                }

                fn build(g: &mut GraphBuilder, value: BuildIn) -> GraphEnd<Built> {
                    let inner = g.child(
                        "inner",
                        InnerGraph::child_call(BuildIn {
                            name: format!("{}-inner", value.name),
                        }),
                    );
                    g.end(&inner, AllOf::new().completed(&inner))
                }
            }

            pub struct DocsGraph;

            #[perennial::workflow]
            impl Graph for DocsGraph {
                const NAME: &'static str = "cmp08_docs_graph";
                const VERSION: u16 = 1;
                type Input = DocsIn;
                type Output = Built;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        DocsIn {
                            train_id: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: DocsIn) -> GraphEnd<Built> {
                    let work = g.task("work", DocsTask::node_call(value));
                    g.end(&work, AllOf::new().completed(&work))
                }
            }

            pub struct RunTest;

            #[perennial::workflow]
            impl DurableFunction for RunTest {
                const NAME: &'static str = "cmp08_run_test";
                const VERSION: u16 = 1;
                type Input = TestIn;
                type Output = Tested;
                type Error = SuiteFailed;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: TestIn,
                ) -> Result<Tested, RunStop<SuiteFailed>> {
                    match value.name.as_str() {
                        "x" => Ok(ctx.run_step(TestGatedStep::step_call(value)).await?),
                        "y" => Ok(ctx.run_step(TestOkStep::step_call(value)).await?),
                        _ => Err(SuiteFailed::TestFailed { name: value.name }.into()),
                    }
                }
            }

            pub struct AnnounceDocs;

            #[perennial::workflow]
            impl DurableFunction for AnnounceDocs {
                const NAME: &'static str = "cmp08_announce_docs";
                const VERSION: u16 = 1;
                type Input = DocsIn;
                type Output = Built;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: DocsIn,
                ) -> Result<Built, RunStop<NoError>> {
                    Ok(ctx.run_step(AnnounceTask::step_call(value)).await?)
                }
            }

            pub struct AnyProbe;

            #[perennial::workflow]
            impl Graph for AnyProbe {
                const NAME: &'static str = "cmp08_any_probe";
                const VERSION: u16 = 1;
                type Input = Train;
                type Output = Note;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        Train {
                            train_id: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: Train) -> GraphEnd<Note> {
                    let fast = g.child(
                        "fast",
                        BuildOk::child_call(BuildIn {
                            name: "fast".to_owned(),
                        }),
                    );
                    let held = g.child(
                        "held",
                        BuildHold::child_call(BuildIn {
                            name: "held".to_owned(),
                        }),
                    );
                    let nodes = [fast, held];
                    let first_input = ProbeNoteIn {
                        train_id: value.train_id,
                        outcomes: outcomes_of(&nodes),
                    };
                    let first = g.task_after(
                        "first",
                        ProbeNoteTask::node_call(first_input),
                        AnyOf::new().completed(&nodes[0]).completed(&nodes[1]),
                    );
                    g.end(&first, AllOf::new().completed(&first).ended(&nodes[1]))
                }
            }

            pub struct ReleaseTrain;

            #[perennial::workflow]
            impl Graph for ReleaseTrain {
                const NAME: &'static str = "cmp08_release_train";
                const VERSION: u16 = 1;
                type Input = Train;
                type Output = QuorumValue;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        Train {
                            train_id: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: Train) -> GraphEnd<QuorumValue> {
                    let build_a = g.child(
                        "build_a",
                        BuildOk::child_call(BuildIn {
                            name: "a".to_owned(),
                        }),
                    );
                    let build_b = g.child(
                        "build_b",
                        BuildHold::child_call(BuildIn {
                            name: "b".to_owned(),
                        }),
                    );
                    let build_c = g.child_after(
                        "build_c",
                        BuildFail::child_call(BuildIn {
                            name: "c".to_owned(),
                        }),
                        AllOf::new().completed(&build_a),
                    );
                    let notes = [build_a, build_b, build_c];
                    let first_build = g.task_after(
                        "first_build",
                        NoteTask::node_call(NoteIn {
                            train_id: value.train_id.clone(),
                            outcomes: outcomes_of(&notes[..1]),
                        }),
                        AnyOf::new()
                            .completed(&notes[0])
                            .completed(&notes[1])
                            .completed(&notes[2]),
                    );
                    let test_x = g.child(
                        "test_x",
                        RunTest::child_call(TestIn {
                            name: "x".to_owned(),
                        }),
                    );
                    let test_y = g.child(
                        "test_y",
                        RunTest::child_call(TestIn {
                            name: "y".to_owned(),
                        }),
                    );
                    let test_z = g.child(
                        "test_z",
                        RunTest::child_call(TestIn {
                            name: "z".to_owned(),
                        }),
                    );
                    let tests = [test_x, test_y, test_z];
                    let quorum = g.task_after(
                        "quorum",
                        QuorumTask::node_call(QuorumIn {
                            train_id: value.train_id.clone(),
                            outcomes: outcomes_of(&tests),
                        }),
                        QuorumOf::new(2).all_completed(&tests),
                    );
                    let lint = g.task(
                        "lint",
                        LintTask::node_call(LintIn {
                            train_id: value.train_id.clone(),
                        }),
                    );
                    let docs = g.child_after(
                        "docs",
                        DocsGraph::child_call(DocsIn {
                            train_id: value.train_id.clone(),
                        }),
                        AllOf::new().completed(&lint),
                    );
                    let publish_docs = g.task_after(
                        "publish_docs",
                        PublishTask::node_call(DocsIn {
                            train_id: value.train_id.clone(),
                        }),
                        AllOf::new().completed(&docs),
                    );
                    let announce_docs = g.child_after(
                        "announce_docs",
                        AnnounceDocs::child_call(DocsIn {
                            train_id: value.train_id.clone(),
                        }),
                        AllOf::new().completed(&publish_docs),
                    );
                    let audit = g.task_after(
                        "audit",
                        AuditTask::node_call(AuditIn {
                            train_id: value.train_id.clone(),
                            lint: lint.outcome(),
                            docs: docs.outcome(),
                        }),
                        AllOf::new().ended(&lint).ended(&docs),
                    );
                    let deep = g.child(
                        "deep",
                        DeepGraph::child_call(BuildIn {
                            name: "deep".to_owned(),
                        }),
                    );
                    g.end(
                        &quorum,
                        AllOf::new()
                            .completed(&quorum)
                            .completed(&audit)
                            .completed(&first_build)
                            .ended(&announce_docs)
                            .ended(&deep),
                    )
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<BuildTask>()
                    .task::<BreakTask>()
                    .task::<InnerBreakTask>()
                    .task::<NoteTask>()
                    .task::<ProbeNoteTask>()
                    .task::<TestOkStep>()
                    .task::<TestGatedStep>()
                    .task::<QuorumTask>()
                    .task::<LintTask>()
                    .task::<PublishTask>()
                    .task::<DocsTask>()
                    .task::<AnnounceTask>()
                    .task::<AuditTask>()
                    .graph::<ReleaseTrain>()
                    .graph::<AnyProbe>()
                    .graph::<BuildOk>()
                    .graph::<BuildHold>()
                    .graph::<BuildFail>()
                    .graph::<InnerGraph>()
                    .graph::<DeepGraph>()
                    .graph::<DocsGraph>()
                    .durable_function::<RunTest>()
                    .durable_function::<AnnounceDocs>()
            }

            pub fn release_train_call(input: Train) -> GraphCall<Train, QuorumValue> {
                ReleaseTrain::call(input)
            }

            pub fn any_probe_call(input: Train) -> GraphCall<Train, Note> {
                AnyProbe::call(input)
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
        Mode::SharedThread => panic!("CMP-08 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    mixed_worker(&format!("cmp08-{}", mode.name()), ISOLATED_PROCESSES)
}

pub fn release_train_call(mode: Mode, input: Train) -> GraphCall<Train, QuorumValue> {
    match mode {
        Mode::Isolated => isolated::release_train_call(input),
        Mode::SharedAsync => shared_async::release_train_call(input),
        Mode::SharedThread => panic!("CMP-08 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn any_probe_call(mode: Mode, input: Train) -> GraphCall<Train, Note> {
    match mode {
        Mode::Isolated => isolated::any_probe_call(input),
        Mode::SharedAsync => shared_async::any_probe_call(input),
        Mode::SharedThread => panic!("CMP-08 runs on async bodies (isolated and shared_async)"),
    }
}

pub type ReleaseTrainRef = GraphRunRef<Train, QuorumValue>;
pub type AnyProbeRef = GraphRunRef<Train, Note>;
pub type BuildRef = GraphRunRef<BuildIn, Built>;
pub type TestRef = DurableRunRef<TestIn, Tested, SuiteFailed>;
pub type DocsRef = GraphRunRef<DocsIn, Built>;
pub type AnnounceRef = DurableRunRef<DocsIn, Built, NoError>;
pub type BreakTaskRef = TaskRunRef<BuildIn, Built, BuildBroken>;
pub type TestGatedTaskRef = TaskRunRef<TestIn, Tested, NoError>;
pub type NoteTaskRef = TaskRunRef<NoteIn, Note, NoError>;
pub type ProbeNoteTaskRef = TaskRunRef<ProbeNoteIn, Note, NoError>;
pub type LintTaskRef = TaskRunRef<LintIn, Linted, LintFailed>;
pub type PublishTaskRef = TaskRunRef<DocsIn, Built, NoError>;
pub type AuditTaskRef = TaskRunRef<AuditIn, Audit, NoError>;

pub fn release_train_ref(id: perennial::WorkflowRunId) -> ReleaseTrainRef {
    isolated::ReleaseTrain::ref_of(id)
}

pub fn any_probe_ref(id: perennial::WorkflowRunId) -> AnyProbeRef {
    isolated::AnyProbe::ref_of(id)
}

pub fn build_ok_ref(id: perennial::WorkflowRunId) -> BuildRef {
    isolated::BuildOk::ref_of(id)
}

pub fn build_hold_ref(id: perennial::WorkflowRunId) -> BuildRef {
    isolated::BuildHold::ref_of(id)
}

pub fn build_fail_ref(id: perennial::WorkflowRunId) -> BuildRef {
    isolated::BuildFail::ref_of(id)
}

pub fn inner_ref(id: perennial::WorkflowRunId) -> BuildRef {
    isolated::InnerGraph::ref_of(id)
}

pub fn deep_ref(id: perennial::WorkflowRunId) -> BuildRef {
    isolated::DeepGraph::ref_of(id)
}

pub fn docs_ref(id: perennial::WorkflowRunId) -> DocsRef {
    isolated::DocsGraph::ref_of(id)
}

pub fn run_test_ref(id: perennial::WorkflowRunId) -> TestRef {
    isolated::RunTest::ref_of(id)
}

pub fn announce_docs_ref(id: perennial::WorkflowRunId) -> AnnounceRef {
    isolated::AnnounceDocs::ref_of(id)
}

pub fn build_ok_definition() -> DefinitionRef<BuildRef> {
    isolated::BuildOk::definition()
}

pub fn build_hold_definition() -> DefinitionRef<BuildRef> {
    isolated::BuildHold::definition()
}

pub fn build_fail_definition() -> DefinitionRef<BuildRef> {
    isolated::BuildFail::definition()
}

pub fn inner_definition() -> DefinitionRef<BuildRef> {
    isolated::InnerGraph::definition()
}

pub fn deep_definition() -> DefinitionRef<BuildRef> {
    isolated::DeepGraph::definition()
}

pub fn docs_definition() -> DefinitionRef<DocsRef> {
    isolated::DocsGraph::definition()
}

pub fn run_test_definition() -> DefinitionRef<TestRef> {
    isolated::RunTest::definition()
}

pub fn announce_docs_definition() -> DefinitionRef<AnnounceRef> {
    isolated::AnnounceDocs::definition()
}

pub fn break_task_ref(id: perennial::TaskRunId) -> BreakTaskRef {
    isolated::BreakTask::ref_of(id)
}

pub fn test_gated_task_ref(id: perennial::TaskRunId) -> TestGatedTaskRef {
    isolated::TestGatedStep::ref_of(id)
}

pub fn break_definition() -> DefinitionRef<BreakTaskRef> {
    isolated::BreakTask::definition()
}

pub fn test_gated_definition() -> DefinitionRef<TestGatedTaskRef> {
    isolated::TestGatedStep::definition()
}

pub fn note_definition() -> DefinitionRef<NoteTaskRef> {
    isolated::NoteTask::definition()
}

pub fn probe_note_definition() -> DefinitionRef<ProbeNoteTaskRef> {
    isolated::ProbeNoteTask::definition()
}

pub fn lint_definition() -> DefinitionRef<LintTaskRef> {
    isolated::LintTask::definition()
}

pub fn publish_definition() -> DefinitionRef<PublishTaskRef> {
    isolated::PublishTask::definition()
}

pub fn audit_definition() -> DefinitionRef<AuditTaskRef> {
    isolated::AuditTask::definition()
}

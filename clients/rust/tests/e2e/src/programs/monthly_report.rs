//! Scenario VER-04: a monthly report graph in three builds.
//!
//! Graph `ver04_monthly_report` version 1: a signal-wait node `approval`, one task node `section_<n>` for each
//! section (each waits for the approval), and a task node `assemble` that waits for all sections. The builds are:
//! - `ReportThreeSections`: three sections;
//! - `ReportFourSections`: four sections from the same input (the graph builder changed under the same version);
//! - `ReportNoReport`: no `ver04_monthly_report` at all, only the task `ping` (a deploy that dropped the report).

use std::convert::Infallible;
use std::time::Duration;

use perennial::{
    AllOf, Attempt, AttemptStop, Definitions, Execution, Graph, GraphBuilder, GraphCall, GraphEnd,
    GraphRunRef, GraphSpec, MatchKeyRequired, NoError, NodeValue, Signal, Task, TaskCall,
    TaskRunRef, TaskSpec, Worker, values_of,
};
use serde::{Deserialize, Serialize};

use crate::flt_helpers::mixed_worker_seats;
use crate::programs::common::BODY_TIMEOUT;
use crate::selection::{Build, Mode};

pub const WORKFLOW_DEADLINE: Duration = Duration::from_secs(15 * 60);
pub const APPROVAL_WINDOW: Duration = Duration::from_secs(10 * 60);
pub const ISOLATED_PROCESSES: u32 = 3;
pub const SEATS_PER_SHARED_PROCESS: u32 = 6;
pub const GRAPH_NAME: &str = "ver04_monthly_report";
pub const SECTION_TASK_NAME: &str = "ver04_section";
pub const ASSEMBLE_TASK_NAME: &str = "ver04_assemble";
pub const PING_TASK_NAME: &str = "ver04_ping";

pub const APPROVE: Signal<Approve, Infallible, MatchKeyRequired> =
    Signal::new("ver04_approve", 2).match_key_required();

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Approve {
    pub by: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Month {
    pub month: String,
}

/// The input that build `ReportBadInput` declares.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IntMonth {
    pub month: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SectionIn {
    pub month: String,
    pub number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SectionDone {
    pub month: String,
    pub number: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssembleIn {
    pub month: String,
    pub sections: Vec<NodeValue<SectionDone>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Report {
    pub month: String,
    pub sections: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ping {
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pong {
    pub label: String,
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            async_effect_task!(
                Section,
                name = "ver04_section",
                input = SectionIn,
                output = SectionDone,
                body = "section",
                key = |input: &SectionIn| format!("{}:{}", input.month, input.number),
                result = |input: SectionIn| SectionDone {
                    month: input.month,
                    number: input.number
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                Assemble,
                name = "ver04_assemble",
                input = AssembleIn,
                output = Report,
                body = "assemble",
                key = |input: &AssembleIn| input.month.clone(),
                result = |input: AssembleIn| Report {
                    month: input.month,
                    sections: input.sections.len()
                },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            async_effect_task!(
                PingTask,
                name = "ver04_ping",
                input = Ping,
                output = Pong,
                body = "ping",
                key = |input: &Ping| input.label.clone(),
                result = |input: Ping| Pong { label: input.label },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct MonthlyReportThree;

            #[perennial::workflow]
            impl Graph for MonthlyReportThree {
                const NAME: &'static str = GRAPH_NAME;
                const VERSION: u16 = 1;
                type Input = Month;
                type Output = Report;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        Month {
                            month: "check".to_owned(),
                        },
                    )
                    .signal(APPROVE)
                }

                fn build(g: &mut GraphBuilder, value: Month) -> GraphEnd<Report> {
                    let approval = g.signal_wait(
                        "approval",
                        APPROVE.arrival_matching(&value.month),
                        APPROVAL_WINDOW,
                    );
                    let parts: Vec<_> = (1_u32..=3)
                        .map(|number| {
                            g.task_after(
                                format!("section_{number}"),
                                Section::node_call(SectionIn {
                                    month: value.month.clone(),
                                    number,
                                }),
                                AllOf::new().completed(&approval),
                            )
                        })
                        .collect();
                    let done = g.task_after(
                        "assemble",
                        Assemble::node_call(AssembleIn {
                            month: value.month.clone(),
                            sections: values_of(&parts),
                        }),
                        AllOf::new().all_completed(&parts),
                    );
                    g.end(&done, AllOf::new().completed(&done))
                }
            }

            pub struct MonthlyReportFour;

            #[perennial::workflow]
            impl Graph for MonthlyReportFour {
                const NAME: &'static str = GRAPH_NAME;
                const VERSION: u16 = 1;
                type Input = Month;
                type Output = Report;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        Month {
                            month: "check".to_owned(),
                        },
                    )
                    .signal(APPROVE)
                }

                fn build(g: &mut GraphBuilder, value: Month) -> GraphEnd<Report> {
                    let approval = g.signal_wait(
                        "approval",
                        APPROVE.arrival_matching(&value.month),
                        APPROVAL_WINDOW,
                    );
                    let parts: Vec<_> = (1_u32..=4)
                        .map(|number| {
                            g.task_after(
                                format!("section_{number}"),
                                Section::node_call(SectionIn {
                                    month: value.month.clone(),
                                    number,
                                }),
                                AllOf::new().completed(&approval),
                            )
                        })
                        .collect();
                    let done = g.task_after(
                        "assemble",
                        Assemble::node_call(AssembleIn {
                            month: value.month.clone(),
                            sections: values_of(&parts),
                        }),
                        AllOf::new().all_completed(&parts),
                    );
                    g.end(&done, AllOf::new().completed(&done))
                }
            }

            pub struct MonthlyReportIntInput;

            #[perennial::workflow]
            impl Graph for MonthlyReportIntInput {
                const NAME: &'static str = GRAPH_NAME;
                const VERSION: u16 = 1;
                type Input = IntMonth;
                type Output = Report;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new($execution, WORKFLOW_DEADLINE, IntMonth { month: 202_611 })
                        .signal(APPROVE)
                }

                fn build(g: &mut GraphBuilder, value: IntMonth) -> GraphEnd<Report> {
                    let month = value.month.to_string();
                    let approval = g.signal_wait(
                        "approval",
                        APPROVE.arrival_matching(&month),
                        APPROVAL_WINDOW,
                    );
                    let parts = vec![g.task_after(
                        "section_1",
                        Section::node_call(SectionIn {
                            month: month.clone(),
                            number: 1,
                        }),
                        AllOf::new().completed(&approval),
                    )];
                    let done = g.task_after(
                        "assemble",
                        Assemble::node_call(AssembleIn {
                            month,
                            sections: values_of(&parts),
                        }),
                        AllOf::new().all_completed(&parts),
                    );
                    g.end(&done, AllOf::new().completed(&done))
                }
            }

            pub fn definitions(build: Build) -> Definitions {
                match build {
                    Build::ReportThreeSections => Definitions::new()
                        .task::<Section>()
                        .task::<Assemble>()
                        .task::<PingTask>()
                        .graph::<MonthlyReportThree>(),
                    Build::ReportFourSections => Definitions::new()
                        .task::<Section>()
                        .task::<Assemble>()
                        .task::<PingTask>()
                        .graph::<MonthlyReportFour>(),
                    Build::ReportNoReport => Definitions::new().task::<PingTask>(),
                    Build::ReportBadInput => Definitions::new()
                        .task::<Section>()
                        .task::<Assemble>()
                        .task::<PingTask>()
                        .graph::<MonthlyReportIntInput>(),
                    other => panic!("VER-04 has no monthly report build {other:?}"),
                }
            }

            pub fn monthly_report_call(build: Build, input: Month) -> GraphCall<Month, Report> {
                match build {
                    Build::ReportThreeSections => MonthlyReportThree::call(input),
                    Build::ReportFourSections => MonthlyReportFour::call(input),
                    Build::ReportNoReport => {
                        panic!("the no-report build has no monthly report graph")
                    }
                    other => panic!("VER-04 has no monthly report build {other:?}"),
                }
            }

            pub fn ping_call(input: Ping) -> TaskCall<Ping, Pong, NoError> {
                PingTask::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub fn definitions(mode: Mode, build: Build) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(build),
        Mode::SharedAsync => shared_async::definitions(build),
        Mode::SharedThread => panic!("VER-04 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::Isolated | Mode::SharedAsync => mixed_worker_seats(
            &format!("ver04-{}", mode.name()),
            ISOLATED_PROCESSES,
            SEATS_PER_SHARED_PROCESS,
        ),
        Mode::SharedThread => panic!("VER-04 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn monthly_report_call(mode: Mode, build: Build, input: Month) -> GraphCall<Month, Report> {
    match mode {
        Mode::Isolated => isolated::monthly_report_call(build, input),
        Mode::SharedAsync => shared_async::monthly_report_call(build, input),
        Mode::SharedThread => panic!("VER-04 runs on async bodies (isolated and shared_async)"),
    }
}

pub fn ping_call(mode: Mode, input: Ping) -> TaskCall<Ping, Pong, NoError> {
    match mode {
        Mode::Isolated => isolated::ping_call(input),
        Mode::SharedAsync => shared_async::ping_call(input),
        Mode::SharedThread => panic!("VER-04 runs on async bodies (isolated and shared_async)"),
    }
}

pub type MonthlyReportRef = GraphRunRef<Month, Report>;
pub type SectionTaskRef = TaskRunRef<SectionIn, SectionDone, NoError>;
pub type AssembleTaskRef = TaskRunRef<AssembleIn, Report, NoError>;
pub type PingTaskRef = TaskRunRef<Ping, Pong, NoError>;

pub fn monthly_report_ref(id: perennial::WorkflowRunId) -> MonthlyReportRef {
    isolated::MonthlyReportThree::ref_of(id)
}

pub fn monthly_report_definition() -> perennial::DefinitionRef<MonthlyReportRef> {
    isolated::MonthlyReportThree::definition()
}

pub fn section_definition() -> perennial::DefinitionRef<SectionTaskRef> {
    isolated::Section::definition()
}

pub fn assemble_definition() -> perennial::DefinitionRef<AssembleTaskRef> {
    isolated::Assemble::definition()
}

pub fn ping_definition() -> perennial::DefinitionRef<PingTaskRef> {
    isolated::PingTask::definition()
}

pub fn ping_ref(id: perennial::TaskRunId) -> PingTaskRef {
    isolated::PingTask::ref_of(id)
}

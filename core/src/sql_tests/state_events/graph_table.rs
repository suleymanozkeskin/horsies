//! The table of a graph run: what each event gives in each state.
//!
//! A graph of one node does what a durable function does whose code makes one call
//! and returns. So this table has no rule of its own for an event: it asks the
//! table of a durable function run ([`run_table`]). It adds one fact, whether the
//! graph is built, because the first turn of an active run builds it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::run_starts::RunStart;
use super::run_table::{
    run_table, Body, Does, Entry, OpenRun, ParentCommand, RunAnswer, RunEvent, RunState, TimedEnd,
    Timer,
};
use super::standing::{Command, End, RunningSteps};
use super::walk::Gives;

/// The one node of the graph. The graph completes when the node has ended, however
/// it ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Node {
    SignalWait,
    Sleep,
    Task,
}

/// `perennial_workflow_runs.build_stage`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Stage {
    /// Stage 2: the run has no step.
    NotBuilt,
    /// Stage 1.
    Built,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum GraphState {
    Open {
        node: Node,
        stage: Stage,
        run: OpenRun,
    },
    Ended {
        node: Node,
        end: End,
    },
}

/// How a graph run of the walk starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct GraphStart {
    pub(super) node: Node,
    pub(super) start: RunStart,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum GraphEvent {
    /// The begun wake-up runs: it builds the graph, or takes the end of its node.
    Turn,
    /// An event that a durable function run has too.
    OfARun(RunEvent),
}

pub(super) type Row = Gives<GraphState, RunAnswer>;

impl Node {
    /// The call of a durable function that waits for the same.
    const fn call(self) -> Does {
        match self {
            Self::SignalWait => Does::WaitForSignal,
            Self::Sleep => Does::Sleep,
            Self::Task => Does::RunStep,
        }
    }
}

/// What `event` gives in `state`. Pure.
pub(super) fn graph_table(state: GraphState, event: GraphEvent) -> Row {
    let (node, stage, run) = match state {
        GraphState::Open { node, stage, run } => (node, stage, RunState::Open(run)),
        GraphState::Ended { node: _, end } => return ended_graph(state, end, event),
    };
    let event = match event {
        GraphEvent::OfARun(event) => event,
        GraphEvent::Turn => RunEvent::Turn(match stage {
            Stage::NotBuilt => node.call(),
            Stage::Built => Does::Return,
        }),
    };
    let gives = match (run, event) {
        (RunState::Open(open), RunEvent::Turn(call)) if builds_after_its_deadline(stage, open) => {
            built_after_its_deadline(open, call)
        }
        (run, event) => run_table(run, event),
    };
    let next = match gives.next {
        RunState::Ended(end) => GraphState::Ended { node, end },
        RunState::Open(run) => GraphState::Open {
            node,
            stage: stage_after(stage, run),
            run,
        },
    };
    Gives {
        answer: answer_of_a_graph(gives.answer),
        next,
    }
}

fn builds_after_its_deadline(stage: Stage, run: OpenRun) -> bool {
    stage == Stage::NotBuilt
        && run.entry == Entry::Begun
        && run.timer == Timer::Passed(TimedEnd::Deadline)
}

/// A durable function whose deadline has passed starts no work. A graph does not look
/// at the deadline when it is built: it starts its node, and the next wake-up, due at
/// once, ends the run and cancels the node.
fn built_after_its_deadline(run: OpenRun, call: Does) -> Gives<RunState, RunAnswer> {
    let before_the_deadline = OpenRun {
        timer: Timer::Ahead(TimedEnd::Deadline),
        ..run
    };
    let gives = run_table(RunState::Open(before_the_deadline), RunEvent::Turn(call));
    let next = match gives.next {
        RunState::Open(built) => RunState::Open(OpenRun {
            timer: run.timer,
            entry: Entry::Due,
            ..built
        }),
        ended @ RunState::Ended(_) => ended,
    };
    Gives { next, ..gives }
}

/// An ended graph run answers as an ended durable function run does. Only its turn
/// says more: it names the end.
fn ended_graph(state: GraphState, end: End, event: GraphEvent) -> Row {
    let answer = match event {
        GraphEvent::Turn | GraphEvent::OfARun(RunEvent::LateTurn) => RunAnswer::FoundItEnded,
        GraphEvent::OfARun(event) => run_table(RunState::Ended(end), event).answer,
    };
    Gives {
        answer,
        next: state,
    }
}

/// The run has a node that waits only when the graph is built.
const fn stage_after(before: Stage, run: OpenRun) -> Stage {
    match run.body {
        Body::GoesOn | Body::StartsLater => before,
        Body::WaitsForSignal
        | Body::WaitsForTime
        | Body::WaitsForRetry(_)
        | Body::WaitsForStep(_) => Stage::Built,
    }
}

/// A graph that waits for the running step of its ending says no more than that it
/// waits.
const fn answer_of_a_graph(answer: RunAnswer) -> RunAnswer {
    match answer {
        RunAnswer::Draining => RunAnswer::Suspended,
        answer @ (RunAnswer::CommandApplied
        | RunAnswer::CommandRefused(_)
        | RunAnswer::EndRequestRecorded
        | RunAnswer::EndRequestedBefore
        | RunAnswer::ParentServed
        | RunAnswer::SignalDelivered
        | RunAnswer::SignalBuffered
        | RunAnswer::SignalRunEnding
        | RunAnswer::SignalRunEnded
        | RunAnswer::Claimed
        | RunAnswer::NothingDue
        | RunAnswer::Begun
        | RunAnswer::AlreadyBegun
        | RunAnswer::LostClaim
        | RunAnswer::FoundItEnded
        | RunAnswer::MoveRecorded
        | RunAnswer::MoveRefused
        | RunAnswer::MoveSuperseded
        | RunAnswer::ReleasedToItsVersion
        | RunAnswer::Suspended
        | RunAnswer::Yielded
        | RunAnswer::PausedAtCall
        | RunAnswer::SegmentBegun
        | RunAnswer::PausedAtNewSegment
        | RunAnswer::ReturnedCompleted
        | RunAnswer::ReturnedFailed
        | RunAnswer::ReturnedCancelled
        | RunAnswer::TurnQuarantined
        | RunAnswer::Released
        | RunAnswer::ReleaseQuarantined
        | RunAnswer::NothingToRelease
        | RunAnswer::EngineSettled
        | RunAnswer::WorkerReaped
        | RunAnswer::StepBegun
        | RunAnswer::StepParked
        | RunAnswer::StepCancelled
        | RunAnswer::StepEnded
        | RunAnswer::StepRetries
        | RunAnswer::StepLostClaim
        | RunAnswer::NoStepDue
        | RunAnswer::HourPassed) => answer,
    }
}

// ---------------------------------------------------------------------------
// The walks
// ---------------------------------------------------------------------------

/// A walk over the graph runs of one kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum GraphWalk {
    /// Each node, with the commands on the run itself.
    Commands,
    /// A graph of a task that can get the commands of a parent run.
    Parent,
    /// A graph of a task with a deadline.
    Deadline,
}

impl GraphWalk {
    pub(super) fn starts(self) -> Vec<(GraphStart, GraphState)> {
        let (nodes, starts): (&[Node], [RunStart; 2]) = match self {
            Self::Commands => (
                &[Node::SignalWait, Node::Sleep, Node::Task],
                [RunStart::Now, RunStart::InAWhile],
            ),
            Self::Parent => (&[Node::Task], [RunStart::Now, RunStart::InAWhile]),
            Self::Deadline => (
                &[Node::Task],
                [RunStart::NowWithADeadline, RunStart::InAWhileWithADeadline],
            ),
        };
        let mut all = Vec::new();
        for &node in nodes {
            for start in starts {
                let state = GraphState::Open {
                    node,
                    stage: Stage::NotBuilt,
                    run: start.open_run(),
                };
                all.push((GraphStart { node, start }, state));
            }
        }
        all
    }

    pub(super) fn events(self) -> Vec<GraphEvent> {
        let mut events = vec![GraphEvent::Turn];
        events.extend(EVERY_WALK.map(GraphEvent::OfARun));
        match self {
            Self::Commands => events.extend(COMMANDS_WALK.map(GraphEvent::OfARun)),
            Self::Parent => events.extend(PARENT_WALK.map(GraphEvent::OfARun)),
            Self::Deadline => {}
        }
        events
    }
}

/// What brings a graph run into each of its states.
const EVERY_WALK: [RunEvent; 11] = [
    RunEvent::Command(Command::Pause),
    RunEvent::Command(Command::Resume),
    RunEvent::Command(Command::Cancel(RunningSteps::Finish)),
    RunEvent::Command(Command::Unblock),
    RunEvent::Signal,
    RunEvent::Claim,
    RunEvent::Begin,
    RunEvent::CrashAtLimit,
    RunEvent::StepBegins,
    RunEvent::StepEnds,
    RunEvent::HourPasses,
];

const COMMANDS_WALK: [RunEvent; 13] = [
    RunEvent::Command(Command::Cancel(RunningSteps::Stop)),
    RunEvent::Command(Command::Fail(RunningSteps::Finish)),
    RunEvent::Command(Command::Fail(RunningSteps::Stop)),
    RunEvent::Command(Command::UnblockOfAnother),
    RunEvent::LateBegin,
    RunEvent::LateTurn,
    RunEvent::Crash,
    RunEvent::NoChildProcess,
    RunEvent::DatabaseFails,
    RunEvent::EngineStops,
    RunEvent::EngineStopsAtLimit,
    RunEvent::WorkerLost,
    RunEvent::StepFails,
];

const PARENT_WALK: [RunEvent; 3] = [
    RunEvent::FromParent(ParentCommand::Pause),
    RunEvent::FromParent(ParentCommand::Resume),
    RunEvent::FromParent(ParentCommand::Cancel),
];

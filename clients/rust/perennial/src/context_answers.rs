//! The answer of one call of the durable context, taken out of the closed set of the core ([`ContextAnswer`]): one
//! function for each call whose answer this client matches on.
//!
//! The core answers every call with one member of the set, and a call has one member of its own. The answer of another
//! call is a defect of the core. Each function names all the other members, so a new answer of the core does not
//! compile until it has its place here.

use perennial_core::host::ContextAnswer::{
    Bool, ChildStarted, Commanded, Done, EndRequested, Handle, Handles, Id, Read, RecordBegun,
    Sent, SignalOrStarted, Signalled, Started, StepOutcome, StepStatement, TaskCancelled, Time,
    WaitAll, WaitFirst,
};
use perennial_core::host::{
    ContextAnswer, RecordedEndRequest, RecordedRead, RecordedSend, RecordedSignal, RecordedStart,
    RecordedTaskRunCancel, RecordedWorkflowCommand, WaitAllAnswer, WaitFirstAnswer,
};

use crate::reasons::CallName;

fn answer_of_another_call(call: CallName, answer: &ContextAnswer) -> ! {
    crate::link::defect(
        format!("{call:?}"),
        format!("the core answered a recorded call with {answer:?}"),
    )
}

pub(crate) fn send_answer(call: CallName, answer: ContextAnswer) -> RecordedSend {
    match answer {
        Sent(answer) => answer,
        other @ (Done | StepOutcome(_) | Handle(_) | Handles(_) | ChildStarted(_)
        | StepStatement(_) | Bool(_) | Time(_) | Id(_) | RecordBegun(_) | Started(_)
        | Signalled(_) | SignalOrStarted(_) | EndRequested(_) | Commanded(_)
        | TaskCancelled(_) | Read(_) | WaitFirst(_) | WaitAll(_)) => {
            answer_of_another_call(call, &other)
        }
    }
}

pub(crate) fn start_answer(call: CallName, answer: ContextAnswer) -> RecordedStart {
    match answer {
        Started(answer) => answer,
        other @ (Done | StepOutcome(_) | Handle(_) | Handles(_) | ChildStarted(_)
        | StepStatement(_) | Bool(_) | Time(_) | Id(_) | RecordBegun(_) | Sent(_)
        | Signalled(_) | SignalOrStarted(_) | EndRequested(_) | Commanded(_)
        | TaskCancelled(_) | Read(_) | WaitFirst(_) | WaitAll(_)) => {
            answer_of_another_call(call, &other)
        }
    }
}

pub(crate) fn signal_answer(call: CallName, answer: ContextAnswer) -> RecordedSignal {
    match answer {
        Signalled(answer) => answer,
        other @ (Done | StepOutcome(_) | Handle(_) | Handles(_) | ChildStarted(_)
        | StepStatement(_) | Bool(_) | Time(_) | Id(_) | RecordBegun(_) | Sent(_)
        | Started(_) | SignalOrStarted(_) | EndRequested(_) | Commanded(_)
        | TaskCancelled(_) | Read(_) | WaitFirst(_) | WaitAll(_)) => {
            answer_of_another_call(call, &other)
        }
    }
}

pub(crate) fn end_request_answer(call: CallName, answer: ContextAnswer) -> RecordedEndRequest {
    match answer {
        EndRequested(answer) => answer,
        other @ (Done | StepOutcome(_) | Handle(_) | Handles(_) | ChildStarted(_)
        | StepStatement(_) | Bool(_) | Time(_) | Id(_) | RecordBegun(_) | Sent(_)
        | Started(_) | Signalled(_) | SignalOrStarted(_) | Commanded(_)
        | TaskCancelled(_) | Read(_) | WaitFirst(_) | WaitAll(_)) => {
            answer_of_another_call(call, &other)
        }
    }
}

pub(crate) fn command_answer(call: CallName, answer: ContextAnswer) -> RecordedWorkflowCommand {
    match answer {
        Commanded(answer) => answer,
        other @ (Done | StepOutcome(_) | Handle(_) | Handles(_) | ChildStarted(_)
        | StepStatement(_) | Bool(_) | Time(_) | Id(_) | RecordBegun(_) | Sent(_)
        | Started(_) | Signalled(_) | SignalOrStarted(_) | EndRequested(_)
        | TaskCancelled(_) | Read(_) | WaitFirst(_) | WaitAll(_)) => {
            answer_of_another_call(call, &other)
        }
    }
}

pub(crate) fn task_cancel_answer(call: CallName, answer: ContextAnswer) -> RecordedTaskRunCancel {
    match answer {
        TaskCancelled(answer) => answer,
        other @ (Done | StepOutcome(_) | Handle(_) | Handles(_) | ChildStarted(_)
        | StepStatement(_) | Bool(_) | Time(_) | Id(_) | RecordBegun(_) | Sent(_)
        | Started(_) | Signalled(_) | SignalOrStarted(_) | EndRequested(_)
        | Commanded(_) | Read(_) | WaitFirst(_) | WaitAll(_)) => {
            answer_of_another_call(call, &other)
        }
    }
}

pub(crate) fn read_answer(call: CallName, answer: ContextAnswer) -> RecordedRead {
    match answer {
        Read(answer) => answer,
        other @ (Done | StepOutcome(_) | Handle(_) | Handles(_) | ChildStarted(_)
        | StepStatement(_) | Bool(_) | Time(_) | Id(_) | RecordBegun(_) | Sent(_)
        | Started(_) | Signalled(_) | SignalOrStarted(_) | EndRequested(_)
        | Commanded(_) | TaskCancelled(_) | WaitFirst(_) | WaitAll(_)) => {
            answer_of_another_call(call, &other)
        }
    }
}

pub(crate) fn wait_first_answer(call: CallName, answer: ContextAnswer) -> WaitFirstAnswer {
    match answer {
        WaitFirst(answer) => answer,
        other @ (Done | StepOutcome(_) | Handle(_) | Handles(_) | ChildStarted(_)
        | StepStatement(_) | Bool(_) | Time(_) | Id(_) | RecordBegun(_) | Sent(_)
        | Started(_) | Signalled(_) | SignalOrStarted(_) | EndRequested(_)
        | Commanded(_) | TaskCancelled(_) | Read(_) | WaitAll(_)) => {
            answer_of_another_call(call, &other)
        }
    }
}

pub(crate) fn wait_all_answer(call: CallName, answer: ContextAnswer) -> WaitAllAnswer {
    match answer {
        WaitAll(answer) => answer,
        other @ (Done | StepOutcome(_) | Handle(_) | Handles(_) | ChildStarted(_)
        | StepStatement(_) | Bool(_) | Time(_) | Id(_) | RecordBegun(_) | Sent(_)
        | Started(_) | Signalled(_) | SignalOrStarted(_) | EndRequested(_)
        | Commanded(_) | TaskCancelled(_) | Read(_) | WaitFirst(_)) => {
            answer_of_another_call(call, &other)
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::{DateTime, Utc};

    use super::*;

    #[test]
    fn a_call_takes_the_answer_of_its_own() {
        let reached = WaitFirstAnswer::TimeReached {
            reached_at: DateTime::<Utc>::UNIX_EPOCH,
        };
        let answer = wait_first_answer(CallName::Wait, WaitFirst(reached.clone()));
        assert_eq!(answer, reached);
    }

    #[test]
    fn the_answer_of_another_call_is_a_defect_that_names_the_call_and_the_answer() {
        let caught = std::panic::catch_unwind(|| send_answer(CallName::Send, Bool(true)));
        let defect = caught
            .expect_err("a defect")
            .downcast::<crate::PerennialDefect>()
            .expect("a PerennialDefect");
        assert_eq!(defect.subject, "Send");
        assert!(defect.cause.contains("Bool(true)"), "{}", defect.cause);
    }
}

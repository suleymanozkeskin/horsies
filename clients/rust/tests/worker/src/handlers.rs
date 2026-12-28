//! Notice handlers of [`Instance::Handlers`]. Each handler records task run end
//! notices in a marker file read by the E2E test.

use perennial::{
    CallName, Client, FeedEvent, HeldCallDefinition, HeldCallRefusalCode, HeldCallRun, TaskRunEvent,
};
use uuid::Uuid;

use crate::instance::Instance;
use crate::markers;

/// The marker of the task-run-ended notice handler: one line per ended task run.
pub const TASK_ENDED_MARKER: &str = "handler-task-ended";

/// The marker of the failing handler: one line per event that it took before it panicked.
pub const PANICKING_HANDLER_MARKER: &str = "handler-panicking";

/// The marker of the refused-call notice handler: one line per held call that its apply refused.
pub const CALL_REFUSED_MARKER: &str = "handler-call-refused";

/// The marker line for an ended task run id.
pub fn task_ended_line(task_id: &str) -> String {
    format!("ended {task_id}")
}

/// The marker line for a refused held call.
pub fn call_refused_line(
    call_id: Uuid,
    verb: CallName,
    run: &HeldCallRun,
    definition: &HeldCallDefinition,
    item: Option<u32>,
    code: HeldCallRefusalCode,
) -> String {
    format!("refused {call_id} {run:?} {verb:?} {definition:?} {item:?} {code:?}")
}

/// Register notice handlers for `instance` on `client`.
pub fn register(client: &Client, instance: Instance) {
    match instance {
        Instance::Handlers => {
            // The first handler panics on every event: the handlers after it and the tasks must not feel it.
            client.ops().on_notice(|event| {
                let _ = markers::append_line(PANICKING_HANDLER_MARKER, &format!("{event:?}"));
                panic!("the handler that panics on every event");
            });
            client.ops().on_notice(|event| {
                if let FeedEvent::TaskRun(TaskRunEvent::Ended { run_id: run, .. }) = event {
                    let line = task_ended_line(&run.to_string());
                    let _ = markers::append_line(TASK_ENDED_MARKER, &line);
                }
            });
            client.ops().on_notice(|event| {
                if let FeedEvent::HeldCallRefused {
                    call_id,
                    verb,
                    run,
                    definition,
                    item,
                    code,
                    ..
                } = event
                {
                    let line = call_refused_line(*call_id, *verb, run, definition, *item, *code);
                    let _ = markers::append_line(CALL_REFUSED_MARKER, &line);
                }
            });
        }
        Instance::Default
        | Instance::CustomQueues
        | Instance::ClusterCap
        | Instance::Recovery
        | Instance::SoftCap
        | Instance::RecoveryQueues
        | Instance::Scheduler
        | Instance::QueuePriorityOutOfBound
        | Instance::DefinitionProblems => {}
    }
}

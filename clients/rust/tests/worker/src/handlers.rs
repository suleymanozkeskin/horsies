//! Notice handlers of [`Instance::Handlers`]. Each handler records task run end
//! notices in a marker file read by the E2E test.

use horsies::{Client, FeedEvent, TaskRunEvent};

use crate::instance::Instance;
use crate::markers;

/// The marker of the task-run-ended notice handler: one line per ended task run.
pub const TASK_ENDED_MARKER: &str = "handler-task-ended";

/// The marker of the failing handler: one line per event that it took before it panicked.
pub const PANICKING_HANDLER_MARKER: &str = "handler-panicking";

/// The marker line for an ended task run id.
pub fn task_ended_line(task_id: &str) -> String {
    format!("ended {task_id}")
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
                if let FeedEvent::TaskRun(TaskRunEvent::Ended { run, .. }) = event {
                    let line = task_ended_line(&run.to_string());
                    let _ = markers::append_line(TASK_ENDED_MARKER, &line);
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

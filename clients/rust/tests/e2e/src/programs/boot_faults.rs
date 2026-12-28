//! Scenario MOD-06: child boot faults while runs wait for their first seat.
//!
//! The program is one task and one durable function (`boot_durable` runs the task as its step). The worker has exactly
//! one child process slot of the mode under test. The environment of the worker process picks the boot fault
//! (`E2E_BOOT_FAULT`) and a budget file (`E2E_BOOT_BUDGET`) that holds how many boots still fail; every boot of a child
//! takes one from the budget while it is above 0:
//! - `raise`: the child start hook panics;
//! - `hang`: the child start hook sleeps far past its `max_duration`;
//! - `loop`: the child start hook ends the child process before it is ready while the budget lasts (the Rust client has
//!   no event loop failure hook; a child that ends before its ready frame is a repeating boot failure like a failed
//!   event loop creation);
//!
//! A hook that fails writes the pid of its process to the file of `hook_pid_path` first.
//! `none` is a worker with no fault.

use std::io::Write;
use std::time::Duration;

use perennial::{
    ChildProcessStart, ChildStartFailure, Definitions, DurableFunction, DurableFunctionCall,
    DurableFunctionSpec, DurableRunRef, Execution, IsolatedProcesses, NoError, RunStop,
    SharedAsyncProcesses, StepError, Task, TaskCall, TaskRunRef, TaskSpec, Worker, WorkflowContext,
    WorkflowPolicy,
};
use serde::{Deserialize, Serialize};

use crate::liveness::MAX_DRAIN_TIME;
use crate::mod_helpers::{scenario_liveness, shared_spec};
use crate::programs::common::{BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, start_only};
use crate::selection::Mode;

pub const FAULT_VARIABLE: &str = "E2E_BOOT_FAULT";
pub const BUDGET_VARIABLE: &str = "E2E_BOOT_BUDGET";
/// The `max_duration` of the start hook.
pub const HOOK_BOUND: Duration = Duration::from_secs(3);
/// How long a hanging hook sleeps: far past `HOOK_BOUND`, so only the bound ends the boot.
pub const HANG_SECONDS: f64 = 60.0;
pub const WAKE_UP_CRASH_LIMIT: u32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BootFault {
    None,
    Raise,
    Hang,
    Loop,
}

impl BootFault {
    pub fn parse(text: &str) -> BootFault {
        match text {
            "none" => BootFault::None,
            "raise" => BootFault::Raise,
            "hang" => BootFault::Hang,
            "loop" => BootFault::Loop,
            other => panic!("{}={other:?} names no boot fault", FAULT_VARIABLE),
        }
    }

    pub fn value(self) -> &'static str {
        match self {
            BootFault::None => "none",
            BootFault::Raise => "raise",
            BootFault::Hang => "hang",
            BootFault::Loop => "loop",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Job {
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    pub key: String,
}

/// Lower the budget in the file by one when it is above 0; true when it was.
pub fn take_one_failure(budget_path: &str) -> bool {
    let path = std::path::Path::new(budget_path);
    let text = std::fs::read_to_string(path)
        .unwrap_or_else(|cause| panic!("read the boot budget {budget_path}: {cause}"));
    let left: i64 = text
        .trim()
        .parse()
        .unwrap_or_else(|cause| panic!("the boot budget {text:?}: {cause}"));
    if left <= 0 {
        return false;
    }
    let mut file = std::fs::File::create(path)
        .unwrap_or_else(|cause| panic!("write the boot budget {budget_path}: {cause}"));
    write!(file, "{}", left - 1)
        .unwrap_or_else(|cause| panic!("write the boot budget {budget_path}: {cause}"));
    true
}

/// The file that holds the pid of the process whose start hook failed: beside the budget file.
pub fn hook_pid_path(budget_path: &std::path::Path) -> std::path::PathBuf {
    let mut name = budget_path.as_os_str().to_owned();
    name.push(".hook_pid");
    std::path::PathBuf::from(name)
}

fn record_hook_process(budget_path: &str) {
    let path = hook_pid_path(std::path::Path::new(budget_path));
    std::fs::write(&path, std::process::id().to_string())
        .unwrap_or_else(|cause| panic!("write the hook pid {}: {cause}", path.display()));
}

fn fault_from_environment() -> BootFault {
    match std::env::var(FAULT_VARIABLE) {
        Ok(text) if !text.is_empty() => BootFault::parse(&text),
        Ok(_) | Err(_) => BootFault::None,
    }
}

/// The child start hook of a fault that the hook injects; `None` for the faults that it does not.
fn start_hook(fault: BootFault) -> Option<ChildProcessStart> {
    let budget_path = std::env::var(BUDGET_VARIABLE).unwrap_or_default();
    match fault {
        BootFault::None => None,
        BootFault::Raise => Some(ChildProcessStart::new(
            move || {
                if take_one_failure(&budget_path) {
                    record_hook_process(&budget_path);
                    return Err(ChildStartFailure {
                        message: "boot fault: the start hook failed on purpose".to_owned(),
                    });
                }
                Ok(())
            },
            HOOK_BOUND,
        )),
        BootFault::Hang => Some(ChildProcessStart::new(
            move || {
                if take_one_failure(&budget_path) {
                    record_hook_process(&budget_path);
                    std::thread::sleep(Duration::from_secs_f64(HANG_SECONDS));
                }
                Ok(())
            },
            HOOK_BOUND,
        )),
        BootFault::Loop => Some(ChildProcessStart::new(
            move || {
                if take_one_failure(&budget_path) {
                    std::process::exit(1);
                }
                Ok(())
            },
            HOOK_BOUND,
        )),
    }
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct BootTask;

            #[perennial::task]
            impl Task for BootTask {
                const NAME: &'static str = "mod06_boot_task";
                type Input = Job;
                type Output = Done;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: perennial::Attempt,
                    value: Job,
                ) -> Result<Done, perennial::AttemptStop<NoError>> {
                    start_only("boot", &value.key, &attempt).await;
                    apply("boot", &value.key, &attempt).await;
                    Ok(Done { key: value.key })
                }
            }

            pub struct BootDurable;

            #[perennial::workflow]
            impl DurableFunction for BootDurable {
                const NAME: &'static str = "mod06_boot_durable";
                const VERSION: u16 = 1;
                type Input = Job;
                type Output = Done;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(ctx: WorkflowContext, value: Job) -> Result<Done, RunStop<NoError>> {
                    match ctx.run_step(BootTask::step_call(value)).await {
                        Ok(done) => Ok(done),
                        Err(StepError::Failed(never)) => match never {},
                        Err(StepError::NotCompleted(failure)) => Err(failure.into()),
                    }
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<BootTask>()
                    .durable_function::<BootDurable>()
            }

            pub fn boot_task_call(input: Job) -> TaskCall<Job, Done, NoError> {
                BootTask::call(input)
            }

            pub fn boot_durable_call(input: Job) -> DurableFunctionCall<Job, Done, NoError> {
                BootDurable::call(input)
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
        Mode::SharedThread => panic!("MOD-06 runs on isolated and shared async seats"),
    }
}

fn policy() -> WorkflowPolicy {
    WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT)
}

pub fn worker(mode: Mode) -> Worker {
    let hook = start_hook(fault_from_environment());
    let worker = match mode {
        Mode::Isolated => {
            let worker = Worker::new("mod06-isolated")
                .isolated(IsolatedProcesses::new(1))
                .workflows(policy());
            match hook {
                Some(start) => worker.child_process_start(start),
                None => worker,
            }
        }
        Mode::SharedAsync => {
            let worker = Worker::new("mod06-shared-async")
                .shared_async(SharedAsyncProcesses::new(shared_spec(1, 4, MAX_DRAIN_TIME)))
                .workflows(policy());
            match hook {
                Some(start) => worker.child_process_start(start),
                None => worker,
            }
        }
        Mode::SharedThread => panic!("MOD-06 runs on isolated and shared async seats"),
    };
    scenario_liveness(worker)
}

pub fn boot_task_call(mode: Mode, input: Job) -> TaskCall<Job, Done, NoError> {
    match mode {
        Mode::Isolated => isolated::boot_task_call(input),
        Mode::SharedAsync => shared_async::boot_task_call(input),
        Mode::SharedThread => panic!("MOD-06 runs on isolated and shared async seats"),
    }
}

pub fn boot_durable_call(mode: Mode, input: Job) -> DurableFunctionCall<Job, Done, NoError> {
    match mode {
        Mode::Isolated => isolated::boot_durable_call(input),
        Mode::SharedAsync => shared_async::boot_durable_call(input),
        Mode::SharedThread => panic!("MOD-06 runs on isolated and shared async seats"),
    }
}

pub type BootTaskRef = TaskRunRef<Job, Done, NoError>;
pub type BootDurableRef = DurableRunRef<Job, Done, NoError>;

pub fn boot_task_ref(id: perennial::TaskRunId) -> BootTaskRef {
    isolated::BootTask::ref_of(id)
}

pub fn boot_durable_ref(id: perennial::WorkflowRunId) -> BootDurableRef {
    isolated::BootDurable::ref_of(id)
}

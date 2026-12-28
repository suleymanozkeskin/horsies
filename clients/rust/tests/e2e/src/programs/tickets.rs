//! Scenario SIG-01: support tickets.
//!
//! Durable function `ticket` opens a ticket (a task that waits at the gate `open_<ticket>`), then takes four customer
//! replies in order: each time it waits for the signal `CustomerReply` of its own match key (the ticket id) and logs
//! the reply in a task. The log of the fourth reply waits at the gate `last_<ticket>`, so a ticket stays open while
//! the harness sends more replies. The run returns the transcript: the four reply texts in the order that it took them.
//!
//! Durable function `take_notes` (shared async seats) opens a ticket in the same way, then waits for one note (the
//! signal `CustomerNote`) for each match key of its input, in order, and returns the texts that the waits took.

use std::convert::Infallible;
use std::time::Duration;

use perennial::blocking;
use perennial::{
    Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec, BlockingTask,
    BlockingTaskSpec, BoundedWaitAnswer, DefinitionRef, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution, MatchKeyRequired, NoError,
    PerennialError, RunStop, Signal, Task, TaskRunId, TaskRunRef, TaskSpec, Worker,
    WorkflowContext, WorkflowRunId,
};
use serde::{Deserialize, Serialize};

use crate::programs::common::{
    GATED_BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, apply_blocking, mixed_worker, start_only,
    start_only_blocking, wait_at_gate, wait_at_gate_blocking,
};
use crate::selection::Mode;

/// Replies that one ticket takes before it ends.
pub const REPLIES_PER_TICKET: u32 = 4;

/// The until bound of each wait for a reply: above the recovery of a killed worker (about two minutes), so that
/// only a reply ends a wait during the scenario.
pub const REPLY_WINDOW: Duration = Duration::from_secs(10 * 60);

/// The until bound of each wait for a note. Every note is buffered before the first wait opens, so a wait ends at once;
/// only a wait that takes none of them reaches the bound.
pub const BUFFERED_NOTE_WINDOW: Duration = Duration::from_secs(5);

pub const ISOLATED_PROCESSES: u32 = 2;

/// The signal of a customer reply: its payload is the reply text and it has no reply type.
pub const CUSTOMER_REPLY: Signal<CustomerReply, Infallible, MatchKeyRequired> =
    Signal::new("sig01_customer_reply", 8).match_key_required();

/// The signal of a note. `ticket` declares it and never waits for it; `take_notes` waits for it.
pub const CUSTOMER_NOTE: Signal<CustomerNote, Infallible> = Signal::new("sig01_customer_note", 4);

/// The same signal, as another program declares it: with a match key. The engine keeps the two forms apart.
pub const KEYED_CUSTOMER_NOTE: Signal<CustomerNote, Infallible, MatchKeyRequired> =
    CUSTOMER_NOTE.match_key_required();

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustomerNote {
    pub text: String,
}

pub fn open_gate(ticket_id: &str) -> String {
    format!("open_{ticket_id}")
}

pub fn last_gate(ticket_id: &str) -> String {
    format!("last_{ticket_id}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TicketIn {
    pub ticket_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NotesIn {
    pub ticket_id: String,
    /// The match key of each wait for a note, in order; `None`: a wait with no match key.
    pub match_keys: Vec<Option<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Notes {
    pub texts: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Opened {
    pub ticket_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogIn {
    pub ticket_id: String,
    pub number: u32,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Logged {
    pub ticket_id: String,
    pub number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transcript {
    pub ticket_id: String,
    pub texts: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustomerReply {
    pub text: String,
}

/// The declared error of `ticket`: no reply came within the reply window.
#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum TicketError {
    #[perennial(code = "NO_REPLY")]
    NoReply { ticket_id: String },
}

fn log_key(ticket_id: &str, number: u32) -> String {
    format!("{ticket_id}:{number}")
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;

            pub struct OpenTicket;

            #[perennial::task]
            impl Task for OpenTicket {
                const NAME: &'static str = "sig01_open_ticket";
                type Input = TicketIn;
                type Output = Opened;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    input: TicketIn,
                ) -> Result<Opened, AttemptStop<NoError>> {
                    start_only("open", &input.ticket_id, &attempt).await;
                    wait_at_gate("open", &input.ticket_id, &open_gate(&input.ticket_id)).await;
                    Ok(Opened {
                        ticket_id: input.ticket_id,
                    })
                }
            }

            pub struct LogReply;

            #[perennial::task]
            impl Task for LogReply {
                const NAME: &'static str = "sig01_log_reply";
                type Input = LogIn;
                type Output = Logged;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    input: LogIn,
                ) -> Result<Logged, AttemptStop<NoError>> {
                    let key = log_key(&input.ticket_id, input.number);
                    start_only("log", &key, &attempt).await;
                    if input.number == REPLIES_PER_TICKET {
                        wait_at_gate("log", &key, &last_gate(&input.ticket_id)).await;
                    }
                    apply("log_reply", &key, &attempt).await;
                    Ok(Logged {
                        ticket_id: input.ticket_id,
                        number: input.number,
                    })
                }
            }

            pub struct Ticket;

            #[perennial::workflow]
            impl DurableFunction for Ticket {
                const NAME: &'static str = "sig01_ticket";
                const VERSION: u16 = 1;
                type Input = TicketIn;
                type Output = Transcript;
                type Error = TicketError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                        .signal(CUSTOMER_REPLY)
                        .signal(CUSTOMER_NOTE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    input: TicketIn,
                ) -> Result<Transcript, RunStop<TicketError>> {
                    let _opened = ctx.run_step(OpenTicket::step_call(input.clone())).await?;
                    let mut texts: Vec<String> = Vec::new();
                    for number in 1..=REPLIES_PER_TICKET {
                        let text = match ctx
                            .wait(
                                CUSTOMER_REPLY.arrival_matching(&input.ticket_id),
                                REPLY_WINDOW,
                            )
                            .await
                        {
                            BoundedWaitAnswer::Member(received) => received.payload.text,
                            BoundedWaitAnswer::TimeReached(_reached) => {
                                return Err(TicketError::NoReply {
                                    ticket_id: input.ticket_id,
                                }
                                .into());
                            }
                        };
                        let _logged = ctx
                            .run_step(LogReply::step_call(LogIn {
                                ticket_id: input.ticket_id.clone(),
                                number,
                                text: text.clone(),
                            }))
                            .await?;
                        texts.push(text);
                    }
                    Ok(Transcript {
                        ticket_id: input.ticket_id,
                        texts,
                    })
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<OpenTicket>()
                    .task::<LogReply>()
                    .durable_function::<Ticket>()
            }

            pub fn ticket_call(
                input: TicketIn,
            ) -> DurableFunctionCall<TicketIn, Transcript, TicketError> {
                Ticket::call(input)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub struct TakeNotes;

#[perennial::workflow]
impl DurableFunction for TakeNotes {
    const NAME: &'static str = "sig01_take_notes";
    const VERSION: u16 = 1;
    type Input = NotesIn;
    type Output = Notes;
    type Error = TicketError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
            .signal(CUSTOMER_NOTE)
            .signal(CUSTOMER_REPLY)
    }

    async fn run(ctx: WorkflowContext, input: NotesIn) -> Result<Notes, RunStop<TicketError>> {
        let ticket_id = input.ticket_id;
        let _opened = ctx
            .run_step(shared_async::OpenTicket::step_call(TicketIn {
                ticket_id: ticket_id.clone(),
            }))
            .await?;
        let mut texts: Vec<String> = Vec::new();
        for match_key in input.match_keys {
            let arrival = match &match_key {
                Some(key) => KEYED_CUSTOMER_NOTE.arrival_matching(key),
                None => CUSTOMER_NOTE.arrival(),
            };
            match ctx.wait(arrival, BUFFERED_NOTE_WINDOW).await {
                BoundedWaitAnswer::Member(received) => texts.push(received.payload.text),
                BoundedWaitAnswer::TimeReached(_) => {
                    return Err(TicketError::NoReply { ticket_id }.into());
                }
            }
        }
        Ok(Notes { texts })
    }
}

/// The blocking program: the same tasks and durable function on the thread seats.
pub mod shared_thread {
    use super::*;

    pub struct OpenTicket;

    #[perennial::task]
    impl BlockingTask for OpenTicket {
        const NAME: &'static str = "sig01_open_ticket";
        type Input = TicketIn;
        type Output = Opened;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
        }

        fn run(
            attempt: blocking::Attempt,
            input: TicketIn,
        ) -> Result<Opened, AttemptStop<NoError>> {
            start_only_blocking("open", &input.ticket_id, &attempt);
            wait_at_gate_blocking("open", &input.ticket_id, &open_gate(&input.ticket_id));
            Ok(Opened {
                ticket_id: input.ticket_id,
            })
        }
    }

    pub struct LogReply;

    #[perennial::task]
    impl BlockingTask for LogReply {
        const NAME: &'static str = "sig01_log_reply";
        type Input = LogIn;
        type Output = Logged;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
        }

        fn run(attempt: blocking::Attempt, input: LogIn) -> Result<Logged, AttemptStop<NoError>> {
            let key = log_key(&input.ticket_id, input.number);
            start_only_blocking("log", &key, &attempt);
            if input.number == REPLIES_PER_TICKET {
                wait_at_gate_blocking("log", &key, &last_gate(&input.ticket_id));
            }
            apply_blocking("log_reply", &key, &attempt);
            Ok(Logged {
                ticket_id: input.ticket_id,
                number: input.number,
            })
        }
    }

    pub struct Ticket;

    #[perennial::workflow]
    impl BlockingDurableFunction for Ticket {
        const NAME: &'static str = "sig01_ticket";
        const VERSION: u16 = 1;
        type Input = TicketIn;
        type Output = Transcript;
        type Error = TicketError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
                .signal(CUSTOMER_REPLY)
                .signal(CUSTOMER_NOTE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            input: TicketIn,
        ) -> Result<Transcript, RunStop<TicketError>> {
            let _opened = ctx.run_step(OpenTicket::step_call(input.clone()))?;
            let mut texts: Vec<String> = Vec::new();
            for number in 1..=REPLIES_PER_TICKET {
                let text = match ctx.wait(
                    CUSTOMER_REPLY.arrival_matching(&input.ticket_id),
                    REPLY_WINDOW,
                ) {
                    BoundedWaitAnswer::Member(received) => received.payload.text,
                    BoundedWaitAnswer::TimeReached(_reached) => {
                        return Err(TicketError::NoReply {
                            ticket_id: input.ticket_id,
                        }
                        .into());
                    }
                };
                let _logged = ctx.run_step(LogReply::step_call(LogIn {
                    ticket_id: input.ticket_id.clone(),
                    number,
                    text: text.clone(),
                }))?;
                texts.push(text);
            }
            Ok(Transcript {
                ticket_id: input.ticket_id,
                texts,
            })
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<OpenTicket>()
            .blocking_task::<LogReply>()
            .blocking_durable_function::<Ticket>()
    }

    pub fn ticket_call(input: TicketIn) -> DurableFunctionCall<TicketIn, Transcript, TicketError> {
        Ticket::call(input)
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::Isolated => isolated::definitions(),
        Mode::SharedAsync => shared_async::definitions().durable_function::<TakeNotes>(),
        Mode::SharedThread => shared_thread::definitions(),
    }
}

pub fn worker(mode: Mode) -> Worker {
    mixed_worker(&format!("sig01-{}", mode.name()), ISOLATED_PROCESSES)
}

pub fn ticket_call(
    mode: Mode,
    input: TicketIn,
) -> DurableFunctionCall<TicketIn, Transcript, TicketError> {
    match mode {
        Mode::Isolated => isolated::ticket_call(input),
        Mode::SharedAsync => shared_async::ticket_call(input),
        Mode::SharedThread => shared_thread::ticket_call(input),
    }
}

pub type TicketRunRef = DurableRunRef<TicketIn, Transcript, TicketError>;
pub type OpenTaskRef = TaskRunRef<TicketIn, Opened, NoError>;
pub type LogTaskRef = TaskRunRef<LogIn, Logged, NoError>;

pub fn ticket_ref(id: WorkflowRunId) -> TicketRunRef {
    isolated::Ticket::ref_of(id)
}

pub fn open_task_ref(id: TaskRunId) -> OpenTaskRef {
    isolated::OpenTicket::ref_of(id)
}

pub fn log_task_ref(id: TaskRunId) -> LogTaskRef {
    isolated::LogReply::ref_of(id)
}

pub fn open_definition() -> DefinitionRef<OpenTaskRef> {
    isolated::OpenTicket::definition()
}

pub fn log_definition() -> DefinitionRef<LogTaskRef> {
    isolated::LogReply::definition()
}

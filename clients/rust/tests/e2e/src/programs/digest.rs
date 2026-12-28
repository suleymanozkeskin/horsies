//! Scenario CMP-09: nightly digest, runs that runs make and never wait for.
//!
//! Durable `nightly_digest` sends `send_email` three times, starts the graph `rollup` once under `rollup-<day>` and
//! runs the gated step `mark_sent`. The graph node `aggregate` is a task body that sends `archive_task` and starts
//! the durable `cleanup` through `attempt.app`, then tries to wait for the archive through an app it kept: a wait in a
//! task is refused as a defect, so the attempt ends with the unhandled exception.

use std::time::Duration;

use perennial::blocking;
use perennial::{
    AllOf, Attempt, AttemptStop, BlockingDurableFunction, BlockingDurableFunctionSpec,
    BlockingTask, BlockingTaskSpec, Client, Config, Database, Definitions, DurableFunction,
    DurableFunctionCall, DurableFunctionSpec, DurableRunRef, Execution, Graph, GraphBuilder,
    GraphCall, GraphEnd, GraphRunRef, GraphSpec, NoError, Once, RunStop, SendOutcome, StartOutcome,
    StopRequestAnswer, Task, TaskRunRef, TaskSpec, Worker, WorkflowContext,
};
use serde::{Deserialize, Serialize};

use crate::programs::common::{
    BODY_TIMEOUT, GATED_BODY_TIMEOUT, LOSS_CODES, RETRY_DELAY, WORKFLOW_DEADLINE, apply,
    apply_blocking, mixed_worker, start_only, start_only_blocking, wait_at_gate,
    wait_at_gate_blocking,
};
use crate::selection::Mode;

pub const DIGEST_GATE: &str = "digest";
/// The day whose email bodies stand at the gate `EMAIL3_GATE` before their effect, so a sent run is open when the
/// digest returns.
pub const HELD_EMAIL_DAY: &str = "email3_held";
pub const EMAIL3_GATE: &str = "email3";
pub const WAIT_PROBE: Duration = Duration::from_secs(1);
pub const EMAILS: u32 = 3;
pub const ISOLATED_PROCESSES: u32 = 4;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DigestIn {
    pub day: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Digested {
    pub day: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EmailIn {
    pub day: String,
    pub number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Emailed {
    pub day: String,
    pub number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DayRef {
    pub day: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Archived {
    pub day: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CleanedUp {
    pub day: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Marked {
    pub day: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RolledUp {
    pub day: String,
}

pub fn email_key(value: &EmailIn) -> String {
    format!("{}:{}", value.day, value.number)
}

pub fn rollup_key(day: &str) -> String {
    format!("rollup-{day}")
}

fn mark_retry() -> perennial::Retry<NoError> {
    perennial::Retry::fixed(2, RETRY_DELAY).on_built_in(&LOSS_CODES)
}

macro_rules! async_program {
    ($module:ident, $execution:expr) => {
        pub mod $module {
            use super::*;
            use crate::invariants::origin_text;

            pub struct SendEmail;

            #[perennial::task]
            impl Task for SendEmail {
                const NAME: &'static str = "cmp09_send_email";
                type Input = EmailIn;
                type Output = Emailed;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    input: EmailIn,
                ) -> Result<Emailed, AttemptStop<NoError>> {
                    let key = email_key(&input);
                    start_only("email", &key, &attempt).await;
                    if input.day == HELD_EMAIL_DAY {
                        wait_at_gate("email", &key, EMAIL3_GATE).await;
                        let stop = match attempt.stop_request() {
                            StopRequestAnswer::StopRequested(_) => "stop",
                            _ => "none",
                        };
                        apply("email3_stop", &format!("{}|{stop}", input.day), &attempt).await;
                    }
                    apply("email", &key, &attempt).await;
                    Ok(Emailed {
                        day: input.day,
                        number: input.number,
                    })
                }
            }

            async_effect_task!(
                CleanupStep,
                name = "cmp09_cleanup_step",
                input = DayRef,
                output = CleanedUp,
                body = "cleanup",
                key = |input: &DayRef| input.day.clone(),
                result = |input: DayRef| CleanedUp { day: input.day },
                gate = None,
                spec = TaskSpec::new($execution, BODY_TIMEOUT),
            );

            pub struct MarkSent;

            #[perennial::task]
            impl Task for MarkSent {
                const NAME: &'static str = "cmp09_mark_sent";
                type Input = DayRef;
                type Output = Marked;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, GATED_BODY_TIMEOUT).retry(mark_retry())
                }

                async fn run(
                    attempt: Attempt,
                    value: DayRef,
                ) -> Result<Marked, AttemptStop<NoError>> {
                    start_only("mark_sent", &value.day, &attempt).await;
                    wait_at_gate("mark_sent", &value.day, DIGEST_GATE).await;
                    apply("mark_sent", &value.day, &attempt).await;
                    Ok(Marked { day: value.day })
                }
            }

            pub struct ArchiveTask;

            #[perennial::task]
            impl Task for ArchiveTask {
                const NAME: &'static str = "cmp09_archive";
                type Input = DayRef;
                type Output = Archived;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: DayRef,
                ) -> Result<Archived, AttemptStop<NoError>> {
                    start_only("archive", &value.day, &attempt).await;
                    let origin = format!("{}|{}", value.day, origin_text(attempt.origin()));
                    apply("archive_origin", &origin, &attempt).await;
                    let root = format!("{}|{}", value.day, origin_text(attempt.root_origin()));
                    apply("archive_root_origin", &root, &attempt).await;
                    apply("archive", &value.day, &attempt).await;
                    Ok(Archived { day: value.day })
                }
            }

            pub struct AggregateTask;

            #[perennial::task]
            impl Task for AggregateTask {
                const NAME: &'static str = "cmp09_aggregate";
                type Input = DayRef;
                type Output = RolledUp;
                type Error = NoError;

                fn spec() -> TaskSpec<Self> {
                    TaskSpec::new($execution, BODY_TIMEOUT)
                }

                async fn run(
                    attempt: Attempt,
                    value: DayRef,
                ) -> Result<RolledUp, AttemptStop<NoError>> {
                    start_only("aggregate", &value.day, &attempt).await;
                    let origin = format!("{}|{}", value.day, origin_text(attempt.origin()));
                    apply("aggregate_origin", &origin, &attempt).await;
                    let root = format!("{}|{}", value.day, origin_text(attempt.root_origin()));
                    apply("aggregate_root_origin", &root, &attempt).await;
                    let sent = match attempt
                        .app()
                        .send(ArchiveTask::call(DayRef {
                            day: value.day.clone(),
                        }))
                        .await
                    {
                        SendOutcome::Sent(sent) => sent.run,
                        other => panic!("send archive from aggregate: {other:?}"),
                    };
                    match attempt
                        .app()
                        .start(Cleanup::call(DayRef {
                            day: value.day.clone(),
                        }))
                        .await
                    {
                        StartOutcome::Started(_) => {}
                        other => panic!("start cleanup from aggregate: {other:?}"),
                    }
                    let url = std::env::var("DATABASE_URL")
                        .unwrap_or_else(|cause| panic!("read DATABASE_URL: {cause}"));
                    let kept = Client::create(definitions(), Config::new(Database::new(url)))
                        .unwrap_or_else(|invalid| panic!("the kept app: {invalid}"));
                    let _ = kept.wait(&sent, WAIT_PROBE).await;
                    kept.close().await;
                    panic!("the wait inside a task was not refused");
                }
            }

            pub struct Cleanup;

            #[perennial::workflow]
            impl DurableFunction for Cleanup {
                const NAME: &'static str = "cmp09_cleanup";
                const VERSION: u16 = 1;
                type Input = DayRef;
                type Output = CleanedUp;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: DayRef,
                ) -> Result<CleanedUp, RunStop<NoError>> {
                    match ctx.run_step(CleanupStep::step_call(value)).await {
                        Ok(done) => Ok(done),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub struct Rollup;

            #[perennial::workflow]
            impl Graph for Rollup {
                const NAME: &'static str = "cmp09_rollup";
                const VERSION: u16 = 1;
                type Input = DayRef;
                type Output = RolledUp;

                fn spec() -> GraphSpec<Self> {
                    GraphSpec::new(
                        $execution,
                        WORKFLOW_DEADLINE,
                        DayRef {
                            day: "check".to_owned(),
                        },
                    )
                }

                fn build(g: &mut GraphBuilder, value: DayRef) -> GraphEnd<RolledUp> {
                    let aggregate = g.task("aggregate", AggregateTask::node_call(value));
                    g.end(&aggregate, AllOf::new().completed(&aggregate))
                }
            }

            pub struct NightlyDigest;

            #[perennial::workflow]
            impl DurableFunction for NightlyDigest {
                const NAME: &'static str = "cmp09_nightly_digest";
                const VERSION: u16 = 1;
                type Input = DigestIn;
                type Output = Digested;
                type Error = NoError;

                fn spec() -> DurableFunctionSpec<Self> {
                    DurableFunctionSpec::new($execution, WORKFLOW_DEADLINE)
                }

                async fn run(
                    ctx: WorkflowContext,
                    value: DigestIn,
                ) -> Result<Digested, RunStop<NoError>> {
                    for number in 1..=EMAILS {
                        let sent = ctx
                            .send(SendEmail::call(EmailIn {
                                day: value.day.clone(),
                                number,
                            }))
                            .await;
                        if let Err(reason) = sent {
                            panic!("send email {number}: {reason:?}");
                        }
                    }
                    let started = ctx
                        .start_keyed(
                            Rollup::call(DayRef {
                                day: value.day.clone(),
                            }),
                            Once::forever(rollup_key(&value.day)),
                        )
                        .await;
                    if let Err(reason) = started {
                        panic!("start rollup: {reason:?}");
                    }
                    match ctx
                        .run_step(MarkSent::step_call(DayRef {
                            day: value.day.clone(),
                        }))
                        .await
                    {
                        Ok(_) => Ok(Digested { day: value.day }),
                        Err(failure) => Err(failure.into()),
                    }
                }
            }

            pub fn definitions() -> Definitions {
                Definitions::new()
                    .task::<SendEmail>()
                    .task::<CleanupStep>()
                    .task::<MarkSent>()
                    .task::<ArchiveTask>()
                    .task::<AggregateTask>()
                    .durable_function::<NightlyDigest>()
                    .graph::<Rollup>()
                    .durable_function::<Cleanup>()
            }

            pub fn digest_call(
                value: DigestIn,
            ) -> DurableFunctionCall<DigestIn, Digested, NoError> {
                NightlyDigest::call(value)
            }

            pub fn cleanup_call(value: DayRef) -> DurableFunctionCall<DayRef, CleanedUp, NoError> {
                Cleanup::call(value)
            }

            pub fn rollup_call(value: DayRef) -> GraphCall<DayRef, RolledUp> {
                Rollup::call(value)
            }
        }
    };
}

async_program!(isolated, Execution::Isolated);
async_program!(shared_async, Execution::Shared);

pub mod shared_thread {
    use super::*;
    use crate::invariants::origin_text;

    pub struct SendEmail;

    #[perennial::task]
    impl BlockingTask for SendEmail {
        const NAME: &'static str = "cmp09_send_email";
        type Input = EmailIn;
        type Output = Emailed;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT)
        }

        fn run(
            attempt: blocking::Attempt,
            input: EmailIn,
        ) -> Result<Emailed, AttemptStop<NoError>> {
            let key = email_key(&input);
            start_only_blocking("email", &key, &attempt);
            if input.day == HELD_EMAIL_DAY {
                wait_at_gate_blocking("email", &key, EMAIL3_GATE);
                let stop = match attempt.stop_request() {
                    StopRequestAnswer::StopRequested(_) => "stop",
                    _ => "none",
                };
                apply_blocking("email3_stop", &format!("{}|{stop}", input.day), &attempt);
            }
            apply_blocking("email", &key, &attempt);
            Ok(Emailed {
                day: input.day,
                number: input.number,
            })
        }
    }

    blocking_effect_task!(
        CleanupStep,
        name = "cmp09_cleanup_step",
        input = DayRef,
        output = CleanedUp,
        body = "cleanup",
        key = |input: &DayRef| input.day.clone(),
        result = |input: DayRef| CleanedUp { day: input.day },
        gate = None,
        spec = BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT),
    );

    pub struct MarkSent;

    #[perennial::task]
    impl BlockingTask for MarkSent {
        const NAME: &'static str = "cmp09_mark_sent";
        type Input = DayRef;
        type Output = Marked;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, GATED_BODY_TIMEOUT).retry(mark_retry())
        }

        fn run(attempt: blocking::Attempt, value: DayRef) -> Result<Marked, AttemptStop<NoError>> {
            start_only_blocking("mark_sent", &value.day, &attempt);
            wait_at_gate_blocking("mark_sent", &value.day, DIGEST_GATE);
            apply_blocking("mark_sent", &value.day, &attempt);
            Ok(Marked { day: value.day })
        }
    }

    pub struct ArchiveTask;

    #[perennial::task]
    impl BlockingTask for ArchiveTask {
        const NAME: &'static str = "cmp09_archive";
        type Input = DayRef;
        type Output = Archived;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT)
        }

        fn run(
            attempt: blocking::Attempt,
            value: DayRef,
        ) -> Result<Archived, AttemptStop<NoError>> {
            start_only_blocking("archive", &value.day, &attempt);
            let origin = format!("{}|{}", value.day, origin_text(attempt.origin()));
            apply_blocking("archive_origin", &origin, &attempt);
            let root = format!("{}|{}", value.day, origin_text(attempt.root_origin()));
            apply_blocking("archive_root_origin", &root, &attempt);
            apply_blocking("archive", &value.day, &attempt);
            Ok(Archived { day: value.day })
        }
    }

    pub struct AggregateTask;

    #[perennial::task]
    impl BlockingTask for AggregateTask {
        const NAME: &'static str = "cmp09_aggregate";
        type Input = DayRef;
        type Output = RolledUp;
        type Error = NoError;

        fn spec() -> BlockingTaskSpec<Self> {
            BlockingTaskSpec::new(Execution::Shared, BODY_TIMEOUT)
        }

        fn run(
            attempt: blocking::Attempt,
            value: DayRef,
        ) -> Result<RolledUp, AttemptStop<NoError>> {
            start_only_blocking("aggregate", &value.day, &attempt);
            let origin = format!("{}|{}", value.day, origin_text(attempt.origin()));
            apply_blocking("aggregate_origin", &origin, &attempt);
            let root = format!("{}|{}", value.day, origin_text(attempt.root_origin()));
            apply_blocking("aggregate_root_origin", &root, &attempt);
            let sent = match attempt.app().send(ArchiveTask::call(DayRef {
                day: value.day.clone(),
            })) {
                SendOutcome::Sent(sent) => sent.run,
                other => panic!("send archive from aggregate: {other:?}"),
            };
            match attempt.app().start(Cleanup::call(DayRef {
                day: value.day.clone(),
            })) {
                StartOutcome::Started(_) => {}
                other => panic!("start cleanup from aggregate: {other:?}"),
            }
            let url = std::env::var("DATABASE_URL")
                .unwrap_or_else(|cause| panic!("read DATABASE_URL: {cause}"));
            let kept = blocking::Client::create(definitions(), Config::new(Database::new(url)))
                .unwrap_or_else(|invalid| panic!("the kept app: {invalid}"));
            let _ = kept.wait(&sent, WAIT_PROBE);
            kept.close();
            panic!("the wait inside a task was not refused");
        }
    }

    pub struct Cleanup;

    #[perennial::workflow]
    impl BlockingDurableFunction for Cleanup {
        const NAME: &'static str = "cmp09_cleanup";
        const VERSION: u16 = 1;
        type Input = DayRef;
        type Output = CleanedUp;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: DayRef,
        ) -> Result<CleanedUp, RunStop<NoError>> {
            match ctx.run_step(CleanupStep::step_call(value)) {
                Ok(done) => Ok(done),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub struct Rollup;

    #[perennial::workflow]
    impl Graph for Rollup {
        const NAME: &'static str = "cmp09_rollup";
        const VERSION: u16 = 1;
        type Input = DayRef;
        type Output = RolledUp;

        fn spec() -> GraphSpec<Self> {
            GraphSpec::new(
                Execution::Shared,
                WORKFLOW_DEADLINE,
                DayRef {
                    day: "check".to_owned(),
                },
            )
        }

        fn build(g: &mut GraphBuilder, value: DayRef) -> GraphEnd<RolledUp> {
            let aggregate = g.task("aggregate", AggregateTask::node_call(value));
            g.end(&aggregate, AllOf::new().completed(&aggregate))
        }
    }

    pub struct NightlyDigest;

    #[perennial::workflow]
    impl BlockingDurableFunction for NightlyDigest {
        const NAME: &'static str = "cmp09_nightly_digest";
        const VERSION: u16 = 1;
        type Input = DigestIn;
        type Output = Digested;
        type Error = NoError;

        fn spec() -> BlockingDurableFunctionSpec<Self> {
            BlockingDurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
        }

        fn run(
            ctx: blocking::WorkflowContext,
            value: DigestIn,
        ) -> Result<Digested, RunStop<NoError>> {
            for number in 1..=EMAILS {
                let sent = ctx.send(SendEmail::call(EmailIn {
                    day: value.day.clone(),
                    number,
                }));
                if let Err(reason) = sent {
                    panic!("send email {number}: {reason:?}");
                }
            }
            let started = ctx.start_keyed(
                Rollup::call(DayRef {
                    day: value.day.clone(),
                }),
                Once::forever(rollup_key(&value.day)),
            );
            if let Err(reason) = started {
                panic!("start rollup: {reason:?}");
            }
            match ctx.run_step(MarkSent::step_call(DayRef {
                day: value.day.clone(),
            })) {
                Ok(_) => Ok(Digested { day: value.day }),
                Err(failure) => Err(failure.into()),
            }
        }
    }

    pub fn definitions() -> Definitions {
        Definitions::new()
            .blocking_task::<SendEmail>()
            .blocking_task::<CleanupStep>()
            .blocking_task::<MarkSent>()
            .blocking_task::<ArchiveTask>()
            .blocking_task::<AggregateTask>()
            .blocking_durable_function::<NightlyDigest>()
            .graph::<Rollup>()
            .blocking_durable_function::<Cleanup>()
    }

    pub fn digest_call(value: DigestIn) -> DurableFunctionCall<DigestIn, Digested, NoError> {
        NightlyDigest::call(value)
    }

    pub fn cleanup_call(value: DayRef) -> DurableFunctionCall<DayRef, CleanedUp, NoError> {
        Cleanup::call(value)
    }

    pub fn rollup_call(value: DayRef) -> GraphCall<DayRef, RolledUp> {
        Rollup::call(value)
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
    mixed_worker(&format!("cmp09-{}", mode.name()), ISOLATED_PROCESSES)
}

pub fn digest_call(
    mode: Mode,
    value: DigestIn,
) -> DurableFunctionCall<DigestIn, Digested, NoError> {
    match mode {
        Mode::Isolated => isolated::digest_call(value),
        Mode::SharedAsync => shared_async::digest_call(value),
        Mode::SharedThread => shared_thread::digest_call(value),
    }
}

pub type NightlyDigestRef = DurableRunRef<DigestIn, Digested, NoError>;
pub type RollupRef = GraphRunRef<DayRef, RolledUp>;
pub type CleanupRef = DurableRunRef<DayRef, CleanedUp, NoError>;
pub type SendEmailRef = TaskRunRef<EmailIn, Emailed, NoError>;
pub type ArchiveRef = TaskRunRef<DayRef, Archived, NoError>;
pub type AggregateRef = TaskRunRef<DayRef, RolledUp, NoError>;
pub type MarkSentRef = TaskRunRef<DayRef, Marked, NoError>;

pub fn digest_ref(id: perennial::WorkflowRunId) -> NightlyDigestRef {
    isolated::NightlyDigest::ref_of(id)
}

pub fn rollup_ref(id: perennial::WorkflowRunId) -> RollupRef {
    isolated::Rollup::ref_of(id)
}

pub fn cleanup_ref(id: perennial::WorkflowRunId) -> CleanupRef {
    isolated::Cleanup::ref_of(id)
}

pub fn send_email_ref(id: perennial::TaskRunId) -> SendEmailRef {
    isolated::SendEmail::ref_of(id)
}

pub fn archive_ref(id: perennial::TaskRunId) -> ArchiveRef {
    isolated::ArchiveTask::ref_of(id)
}

pub fn aggregate_ref(id: perennial::TaskRunId) -> AggregateRef {
    isolated::AggregateTask::ref_of(id)
}

pub fn mark_sent_ref(id: perennial::TaskRunId) -> MarkSentRef {
    isolated::MarkSent::ref_of(id)
}

pub fn rollup_definition() -> perennial::DefinitionRef<RollupRef> {
    isolated::Rollup::definition()
}

pub fn cleanup_definition() -> perennial::DefinitionRef<CleanupRef> {
    isolated::Cleanup::definition()
}

pub fn aggregate_definition() -> perennial::DefinitionRef<AggregateRef> {
    isolated::AggregateTask::definition()
}

pub fn mark_sent_definition() -> perennial::DefinitionRef<MarkSentRef> {
    isolated::MarkSent::definition()
}

pub fn send_email_definition() -> perennial::DefinitionRef<SendEmailRef> {
    isolated::SendEmail::definition()
}

pub fn archive_definition() -> perennial::DefinitionRef<ArchiveRef> {
    isolated::ArchiveTask::definition()
}

//! The waits of a task run: for its end, for a published value, and for output.
//!
//! Each wait subscribes to the process listener (`task_done` for the end,
//! `run_change` for a publish) and reads again at each notice. The bounded
//! slice of the broker wait is the fallback when the subscription is refused
//! or the listener stops. The waits hold no pooled connection between reads.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::{Duration, Instant};

use crate::operations::reads::answers::{
    OutputWaitAnswer, Seen, TaskPublishedWaitAnswer, TaskWaitAnswer,
};
use crate::operations::reads::context::{
    apply_as_outside_wait, codec_of, invalid_call, listener_of, read_contract_broken, read_failure,
    read_site, until_closed, ReadContext,
};
use crate::operations::reads::convert::{
    plain_of_published, published_value_failure, task_absent_failure,
};
use crate::operations::reads::published::value_not_declared;
use crate::operations::reads::refusals::{refusal_set, READ_REFUSAL_CODES};
use crate::operations::reads::target::{task_detail, ExpectedDefinition};
use crate::operations::wire::families::reads::MaxWait;
use crate::operations::{CallMode, CallName, CoreOperation, LostReplyRepair, OperationFuture};
use perennial_core_model::catalog::{InvalidCallCode, RunEndKind};
use perennial_core_model::core::id_texts::{ChangeSeen, ChangeToken};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{
    CallField, Failure, NameKind, RefusalCode, RefusalKind, RegisteredName, RunId, SubjectTarget,
    TaskRunId,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::good_reads::GoodReads;
use perennial_core_store::broker::output_chunks::{
    OutputChunkData, OutputChunkKind, ReadOutputChunksRequest,
};
use perennial_core_store::broker::public_state::PublicTaskRunEnd;
use perennial_core_store::broker::published_values::resolve_task_value_name_id;
use perennial_core_store::broker::task_waits::{
    wait_task_run_end, wait_task_run_output, wait_task_run_published, TaskOutputWaitOutcome,
    TaskPublishedWaitOutcome, TaskWaitOptions, TaskWaitOutcome,
};
use perennial_core_store::broker::wire_forms::reads_answers::PlainValue;
use perennial_core_store::broker::workflow_waits::ChangeAfter;
use perennial_core_store::history::reads::{
    DecodedValue, TaskRunDetail, TaskRunEndRecord, TaskRunLifecycleState,
};

/// `wait` for the end of a task run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitTaskRun {
    pub run: TaskRunId,
    pub expected: ExpectedDefinition,
    pub max_wait: MaxWait,
}

/// `wait_published` of a task run with no token: the value `value` if it is
/// published, else the first publish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitTaskPublished {
    pub run: TaskRunId,
    pub expected: ExpectedDefinition,
    pub value: RegisteredName,
    pub max_wait: MaxWait,
}

/// `wait_published` of a task run after a token: a newer publish of the value
/// `value`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitTaskPublishedAfter {
    pub run: TaskRunId,
    pub expected: ExpectedDefinition,
    pub value: RegisteredName,
    pub after: ChangeToken,
    pub max_wait: MaxWait,
}

/// What one published-value wait of a task run asks, with or without a token.
struct PublishedTaskWait {
    run: TaskRunId,
    expected: ExpectedDefinition,
    value: RegisteredName,
    after: ChangeAfter,
    max_wait: Duration,
}

impl From<WaitTaskPublished> for PublishedTaskWait {
    fn from(op: WaitTaskPublished) -> Self {
        Self {
            run: op.run,
            expected: op.expected,
            value: op.value,
            after: ChangeAfter::NotSeenYet,
            max_wait: op.max_wait.get(),
        }
    }
}

impl From<WaitTaskPublishedAfter> for PublishedTaskWait {
    fn from(op: WaitTaskPublishedAfter) -> Self {
        Self {
            run: op.run,
            expected: op.expected,
            value: op.value,
            after: ChangeAfter::Token(op.after),
            max_wait: op.max_wait.get(),
        }
    }
}

/// A read position in the live output of a task run: the chunk `number` of the
/// attempt `attempt` (1-based). Chunk numbers restart at 1 in every attempt;
/// `number` 0 is the place before the first chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputPosition {
    pub attempt: i16,
    pub number: i32,
}

/// Where a wait for output starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutputStart {
    /// The first chunk of the newest attempt.
    Beginning,
    /// After a position that the reader has read up to. A position in an
    /// earlier attempt than the newest starts the newest attempt at its first
    /// chunk: the chunk numbers of the earlier attempt do not apply to it.
    After(OutputPosition),
}

/// The attempt and the chunk number after which a wait reads, for the newest
/// attempt `newest` of the run.
///
/// Errors: [`OutputPositionAhead`] for a position in an attempt that the run
/// has not reached. Pure.
fn read_start(start: OutputStart, newest: i16) -> Result<(i16, i32), OutputPositionAhead> {
    match start {
        OutputStart::Beginning => Ok((newest, 0)),
        OutputStart::After(position) => match position.attempt.cmp(&newest) {
            std::cmp::Ordering::Less => Ok((newest, 0)),
            std::cmp::Ordering::Equal => Ok((newest, position.number)),
            std::cmp::Ordering::Greater => Err(OutputPositionAhead {
                position_attempt: position.attempt,
                newest_attempt: newest,
            }),
        },
    }
}

/// A position that names an attempt above the newest attempt of the run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OutputPositionAhead {
    position_attempt: i16,
    newest_attempt: i16,
}

/// `wait_output`: the output chunks of a task run after the position `after`,
/// in the newest attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitOutput {
    pub run: TaskRunId,
    pub expected: ExpectedDefinition,
    pub after: OutputStart,
    pub max_wait: MaxWait,
}

/// The refusals of `wait` of a task run.
const WAIT_REFUSALS: &[RefusalCode] = refusal_set![
    READ_REFUSAL_CODES,
    [RefusalCode::ValueErased, RefusalCode::DurationOutOfRange]
];

/// The refusals of `wait_published` of a task run with no token.
const WAIT_PUBLISHED_REFUSALS: &[RefusalCode] = refusal_set![
    READ_REFUSAL_CODES,
    [
        RefusalCode::ValueErased,
        RefusalCode::DurationOutOfRange,
        RefusalCode::PublishedValueNotDeclared,
    ]
];

/// The refusals of `wait_published` of a task run after a token.
const WAIT_PUBLISHED_AFTER_REFUSALS: &[RefusalCode] = refusal_set![
    READ_REFUSAL_CODES,
    [
        RefusalCode::ValueErased,
        RefusalCode::DurationOutOfRange,
        RefusalCode::PublishedValueNotDeclared,
        RefusalCode::TokenOfAnotherRun,
        RefusalCode::TextOfAnotherKind,
        RefusalCode::TextOfAnotherDefinition,
        RefusalCode::TextFormMalformed,
        RefusalCode::TextFromNewerFormat,
        RefusalCode::TextSizeOutOfRange,
    ]
];

/// The refusals of `wait_output`.
const WAIT_OUTPUT_REFUSALS: &[RefusalCode] = refusal_set![
    READ_REFUSAL_CODES,
    [
        RefusalCode::ValueErased,
        RefusalCode::DurationOutOfRange,
        RefusalCode::CountOutOfRange,
    ]
];

/// Refuses an end whose value the key of the run erased: the result of a
/// completed run, the error data of a failed one.
fn end_value_present(end: &TaskRunEndRecord) -> Result<(), Failure> {
    let value = match end.outcome {
        RunEndKind::Completed => end.result.as_ref(),
        RunEndKind::Failed => end.error_data.as_ref(),
        RunEndKind::Cancelled | RunEndKind::DeadlinePassed => None,
    };
    match value {
        Some(DecodedValue::Erased(erased)) => Err(Failure::refused(
            RefusalKind::ValueErased,
            &erased.to_string(),
        )),
        Some(DecodedValue::Decoded(_)) | None => Ok(()),
    }
}

async fn wait_task_run(
    on: &Connected,
    op: WaitTaskRun,
    good_reads: GoodReads,
) -> Result<TaskWaitAnswer, Failure> {
    let call = CallName::Wait;
    let ctx = ReadContext::open(on, call)?;
    let options = match &op.expected {
        ExpectedDefinition::Any => TaskWaitOptions::default(),
        ExpectedDefinition::Named(name) => {
            TaskWaitOptions::default().with_expected_task_name(name.as_str())
        }
    }
    .with_timeout(Some(op.max_wait.get()))
    .with_good_reads(good_reads);
    let waited = wait_task_run_end(
        ctx.pool(),
        listener_of(on),
        ctx.log(),
        op.run.uuid(),
        &options,
        codec_of(on),
    )
    .await
    .map_err(|error| read_failure(call, error))?;
    match waited {
        TaskWaitOutcome::Ended(end) => {
            end_value_present(&end)?;
            Ok(TaskWaitAnswer::Ended(Box::new(PublicTaskRunEnd::from(
                end.as_ref(),
            ))))
        }
        TaskWaitOutcome::TimedOut { last_state, .. } => Ok(TaskWaitAnswer::TimedOut { last_state }),
        TaskWaitOutcome::Absent { reason, .. } => {
            Err(task_absent_failure(reason, &op.run.uuid().to_string()))
        }
        TaskWaitOutcome::OfAnotherDefinition { found_name, .. } => {
            Err(op.expected.failure_of_found(NameKind::Task, &found_name))
        }
    }
}

/// The count that the wait must pass, from the token that the call gave.
///
/// Errors: `TokenOfAnotherRun`; `InvalidCall` for a token of the state of a
/// run, or of another value.
fn count_to_pass(after: ChangeAfter, run: TaskRunId, value_name_id: i32) -> Result<i32, Failure> {
    let ChangeAfter::Token(token) = after else {
        return Ok(0);
    };
    if token.workflow_run_id() != run.uuid() {
        return Err(Failure::refused(
            RefusalKind::TokenOfAnotherRun,
            "the token belongs to another run than the wait",
        ));
    }
    match token.seen() {
        ChangeSeen::StateChangeSeq(_) => Err(invalid_call(
            InvalidCallCode::TextOfAnotherKind,
            CallField::After,
            "the token is the token of a state wait; a task run has no state wait",
        )),
        ChangeSeen::Published {
            value_name_id: seen_id,
            ..
        } if seen_id != value_name_id => Err(invalid_call(
            InvalidCallCode::TextOfAnotherDefinition,
            CallField::After,
            "the token belongs to another published value than the wait",
        )),
        ChangeSeen::Published { publish_count, .. } => Ok(publish_count),
    }
}

async fn wait_task_published(
    on: &Connected,
    op: PublishedTaskWait,
    good_reads: GoodReads,
) -> Result<TaskPublishedWaitAnswer, Failure> {
    let call = CallName::WaitPublished;
    let ctx = ReadContext::open(on, call)?;
    let detail = task_detail(on, &ctx, call, op.run, &op.expected).await?;
    let value_name_id = resolve_task_value_name_id(
        ctx.pool(),
        ctx.log(),
        detail.run.task_name_id,
        op.value.as_str(),
    )
    .await
    .map_err(|error| read_failure(call, error))?
    .ok_or_else(|| value_not_declared(&op.value))?;
    let passed = count_to_pass(op.after, op.run, value_name_id)?;
    let class = detail.run.retention_class_id;
    let options = TaskWaitOptions::default()
        .with_timeout(Some(op.max_wait))
        .with_retention_class(class)
        .with_good_reads(good_reads);
    let waited = wait_task_run_published(
        ctx.pool(),
        listener_of(on),
        ctx.log(),
        op.run.uuid(),
        class,
        value_name_id,
        passed,
        &options,
        codec_of(on),
    )
    .await
    .map_err(|error| read_failure(call, error))?;
    match waited {
        TaskPublishedWaitOutcome::Published(row) => {
            let skipped = match op.after {
                ChangeAfter::NotSeenYet => 0,
                ChangeAfter::Token(_) => u32::try_from(row.publish_count - passed - 1).unwrap_or(0),
            };
            Ok(TaskPublishedWaitAnswer::Published(Seen {
                value: plain_of_published(row.value)?,
                token: ChangeToken::of_published(op.run.uuid(), value_name_id, row.publish_count),
                skipped,
            }))
        }
        TaskPublishedWaitOutcome::NoMoreValues { end, .. } => {
            Ok(TaskPublishedWaitAnswer::NoMoreValues { end })
        }
        TaskPublishedWaitOutcome::TimedOut { last_state, .. } => {
            Ok(TaskPublishedWaitAnswer::TimedOut { last_state })
        }
        TaskPublishedWaitOutcome::Absent { reason, .. } => {
            Err(task_absent_failure(reason, &op.run.uuid().to_string()))
        }
    }
}

/// The attempt whose output a wait reads: the live attempt, or the last attempt
/// of an ended run. None: the run ended with no attempt.
fn newest_attempt(detail: &TaskRunDetail) -> Option<i16> {
    match &detail.state {
        TaskRunLifecycleState::Live(live) => Some(live.attempt),
        TaskRunLifecycleState::Ended(end) => end.final_attempt,
    }
}

/// The chunks of `rows` without the end marker, and the number of the end
/// marker row when `rows` hold it: the output of the attempt was cut there.
fn split_end_marker(
    rows: Vec<perennial_core_store::broker::output_chunks::OutputChunkRow>,
) -> (
    Vec<perennial_core_store::broker::output_chunks::OutputChunkRow>,
    Option<i32>,
) {
    let mut end_marker = None;
    let mut chunks = Vec::with_capacity(rows.len());
    for row in rows {
        match row.kind {
            OutputChunkKind::EndMarker => end_marker = Some(row.seq),
            OutputChunkKind::Chunk => chunks.push(row),
        }
    }
    (chunks, end_marker)
}

/// Refuses a chunk whose value the key of the run erased.
fn chunks_present(
    chunks: &[perennial_core_store::broker::output_chunks::OutputChunkRow],
) -> Result<(), Failure> {
    for chunk in chunks {
        if let OutputChunkData::Erased(erased) = &chunk.data {
            return Err(Failure::refused(
                RefusalKind::ValueErased,
                &erased.to_string(),
            ));
        }
    }
    Ok(())
}

/// What one wait on the stream of one attempt found.
enum OutputStep {
    /// The call has its answer.
    Answered(OutputWaitAnswer),
    /// The attempt ended with no chunk after the position, and the run is still
    /// open (a retry follows): the next attempt has the stream.
    AttemptEndedRunOpen,
}

/// The pause before the stream of a retry is read, when the attempt that was
/// read has ended and the next attempt is not there yet.
const OUTPUT_RETRY_PAUSE: Duration = Duration::from_millis(100);

/// The refusal of a wait whose position is in an attempt that the run has not
/// reached. Pure.
fn position_ahead_refused(ahead: OutputPositionAhead) -> Failure {
    Failure::refused(
        RefusalKind::InvalidCall {
            code: InvalidCallCode::CountOutOfRange,
            field: CallField::After,
        },
        &format!(
            "the position names attempt {}, and the newest attempt is {}",
            ahead.position_attempt, ahead.newest_attempt
        ),
    )
}

/// Waits on the stream of the newest attempt, at most `remaining`. Each read
/// that answered is noted in `good_reads`.
async fn wait_output_once(
    on: &Connected,
    ctx: &ReadContext,
    op: &WaitOutput,
    remaining: Duration,
    good_reads: &GoodReads,
) -> Result<OutputStep, Failure> {
    let call = CallName::WaitOutput;
    let detail = task_detail(on, ctx, call, op.run, &op.expected).await?;
    let class = detail.run.retention_class_id;
    let Some(attempt) = newest_attempt(&detail) else {
        return match detail.state {
            TaskRunLifecycleState::Ended(end) => Ok(OutputStep::Answered(OutputWaitAnswer::Done(
                Box::new(PublicTaskRunEnd::from(end.as_ref())),
            ))),
            TaskRunLifecycleState::Live(_) => Err(read_contract_broken()),
        };
    };
    let (attempt, after_seq) = read_start(op.after, attempt).map_err(position_ahead_refused)?;
    let request = ReadOutputChunksRequest::new(op.run.uuid(), class, attempt, after_seq);
    let options = TaskWaitOptions::default()
        .with_timeout(Some(remaining))
        .with_retention_class(class)
        .with_good_reads(good_reads.clone());
    let waited = wait_task_run_output(
        ctx.pool(),
        listener_of(on),
        ctx.log(),
        &request,
        &options,
        codec_of(on),
    )
    .await
    .map_err(|error| read_failure(call, error))?;
    match waited {
        TaskOutputWaitOutcome::Chunks {
            chunks,
            has_more,
            attempt_ended,
        } => {
            chunks_present(&chunks)?;
            if chunks.is_empty() && attempt_ended {
                return run_end_after_attempt(on, ctx, op).await;
            }
            let (chunks, end_marker) = split_end_marker(chunks);
            Ok(OutputStep::Answered(
                match (chunks.is_empty(), end_marker) {
                    (true, Some(seq)) => OutputWaitAnswer::Cut { attempt, seq },
                    // The next read, after the last of these chunks, answers the cut.
                    (false, Some(_)) => OutputWaitAnswer::Chunks {
                        attempt,
                        chunks,
                        has_more: true,
                        attempt_ended,
                    },
                    (_, None) => OutputWaitAnswer::Chunks {
                        attempt,
                        chunks,
                        has_more,
                        attempt_ended,
                    },
                },
            ))
        }
        TaskOutputWaitOutcome::Ended(end) => Ok(OutputStep::Answered(OutputWaitAnswer::Done(
            Box::new(PublicTaskRunEnd::from(end.as_ref())),
        ))),
        TaskOutputWaitOutcome::TimedOut { last_state, .. } => {
            Ok(OutputStep::Answered(OutputWaitAnswer::TimedOut {
                last_state,
            }))
        }
        TaskOutputWaitOutcome::Absent { reason, .. } => {
            Err(task_absent_failure(reason, &op.run.uuid().to_string()))
        }
    }
}

/// What an attempt with no chunk after the position means: the run ended (the
/// output is done) or the run is open (a retry follows).
async fn run_end_after_attempt(
    on: &Connected,
    ctx: &ReadContext,
    op: &WaitOutput,
) -> Result<OutputStep, Failure> {
    let detail = task_detail(on, ctx, CallName::WaitOutput, op.run, &op.expected).await?;
    Ok(match detail.state {
        TaskRunLifecycleState::Ended(end) => OutputStep::Answered(OutputWaitAnswer::Done(
            Box::new(PublicTaskRunEnd::from(end.as_ref())),
        )),
        TaskRunLifecycleState::Live(_) => OutputStep::AttemptEndedRunOpen,
    })
}

async fn wait_output(
    on: &Connected,
    op: WaitOutput,
    good_reads: GoodReads,
) -> Result<OutputWaitAnswer, Failure> {
    let ctx = ReadContext::open(on, CallName::WaitOutput)?;
    let started = Instant::now();
    let mut remaining = op.max_wait.get();
    loop {
        match wait_output_once(on, &ctx, &op, remaining, &good_reads).await? {
            OutputStep::Answered(answer) => return Ok(answer),
            OutputStep::AttemptEndedRunOpen => {
                remaining = op.max_wait.get().saturating_sub(started.elapsed());
                if remaining.is_zero() {
                    return timed_out_in_state(on, &ctx, &op).await;
                }
                tokio::time::sleep(OUTPUT_RETRY_PAUSE.min(remaining)).await;
                remaining = op.max_wait.get().saturating_sub(started.elapsed());
                if remaining.is_zero() {
                    return timed_out_in_state(on, &ctx, &op).await;
                }
            }
        }
    }
}

/// The answer of an output wait whose bound passed: the state of the run.
async fn timed_out_in_state(
    on: &Connected,
    ctx: &ReadContext,
    op: &WaitOutput,
) -> Result<OutputWaitAnswer, Failure> {
    let detail = task_detail(on, ctx, CallName::WaitOutput, op.run, &op.expected).await?;
    Ok(OutputWaitAnswer::TimedOut {
        last_state: detail.state.state_code(),
    })
}

impl perennial_core_model::core::operation_form::sealed::Sealed for WaitTaskRun {}

impl CoreOperation for WaitTaskRun {
    const CALL: CallName = CallName::Wait;
    const REFUSALS: &'static [RefusalCode] = WAIT_REFUSALS;
    type Answer = TaskWaitAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Task(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    apply_as_outside_wait!(wait_task_run);
}

impl perennial_core_model::core::operation_form::sealed::Sealed for WaitTaskPublished {}

impl CoreOperation for WaitTaskPublished {
    const CALL: CallName = CallName::WaitPublished;
    const REFUSALS: &'static [RefusalCode] = WAIT_PUBLISHED_REFUSALS;
    type Answer = TaskPublishedWaitAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Task(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    apply_as_outside_wait!(wait_task_published);
}

impl perennial_core_model::core::operation_form::sealed::Sealed for WaitTaskPublishedAfter {}

impl CoreOperation for WaitTaskPublishedAfter {
    const CALL: CallName = CallName::WaitPublished;
    const REFUSALS: &'static [RefusalCode] = WAIT_PUBLISHED_AFTER_REFUSALS;
    type Answer = TaskPublishedWaitAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Task(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    apply_as_outside_wait!(wait_task_published);
}

impl perennial_core_model::core::operation_form::sealed::Sealed for WaitOutput {}

impl CoreOperation for WaitOutput {
    const CALL: CallName = CallName::WaitOutput;
    const REFUSALS: &'static [RefusalCode] = WAIT_OUTPUT_REFUSALS;
    type Answer = OutputWaitAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Task(self.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    apply_as_outside_wait!(wait_output);
}

#[cfg(test)]
mod start_tests {
    use super::{read_start, OutputPosition, OutputStart};

    fn after(attempt: i16, number: i32) -> OutputStart {
        OutputStart::After(OutputPosition { attempt, number })
    }

    #[test]
    fn a_wait_with_no_position_reads_the_newest_attempt_from_its_first_chunk() {
        assert_eq!(read_start(OutputStart::Beginning, 3), Ok((3, 0)));
    }

    #[test]
    fn a_position_in_the_newest_attempt_reads_after_its_chunk() {
        assert_eq!(read_start(after(2, 50), 2), Ok((2, 50)));
    }

    #[test]
    fn a_position_in_an_earlier_attempt_starts_the_newest_attempt_at_its_first_chunk() {
        assert_eq!(read_start(after(1, 50), 2), Ok((2, 0)));
    }

    #[test]
    fn a_position_in_an_attempt_that_the_run_has_not_reached_is_refused() {
        let ahead = read_start(after(3, 1), 2).expect_err("ahead");
        assert_eq!((ahead.position_attempt, ahead.newest_attempt), (3, 2));
    }
}

//! The connection of a database step body.
//!
//! A database step body runs inside the transaction of its step, which the core owns ([`DatabaseStepTx`]). The body
//! holds a [`StepConnection`]: its statements and its caller-transaction calls cross a channel to the service loop
//! ([`serve_step`]), which runs each one on the step's transaction. A send, a start or a signal of the body commits
//! or rolls back with the step. The body goes on while its statement runs: a timer around a statement fires, and the
//! work beside a statement goes on. The transaction runs one statement at a time. A statement that the body dropped
//! runs to its end when it had started: the next statement and the end of the step come after it. A dropped statement
//! that still waits for its turn when the body ends does not run.

use std::future::Future;
use std::pin::Pin;

use perennial_core::db::{RefusalCause, StatementFailure};
use perennial_core::host::{DatabaseStepTx, StepStatement, answer_step_statement};
use perennial_core::operations::wire::operation::WireCallerOperation;
use perennial_core::refusal::Refusal;
use tokio::sync::{mpsc, oneshot};

use crate::sql_values::{
    DatabaseStatementFailed, SqlValue, StatementAnswer, StatementFailureCause, statement_answer_of,
};

/// A job for the service loop: one call on the step's transaction.
pub(crate) trait StepJob: Send {
    /// Runs the job on `tx`. A failure of the statement that is not a refusal by the server (a lost connection or a
    /// statement that was not sent) is kept in `unrefused_failure` if the slot is empty.
    fn run<'a, 'b, 'c>(
        self: Box<Self>,
        tx: &'a mut DatabaseStepTx<'b, 'c>,
        unrefused_failure: &'a mut Option<StatementFailure>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>
    where
        'b: 'a,
        'c: 'a;
}

/// The sending side of the service loop of one database step.
#[derive(Clone)]
pub(crate) struct StepRequests {
    sender: mpsc::UnboundedSender<Box<dyn StepJob>>,
}

/// The receiving side of the service loop of one database step.
pub(crate) struct StepJobs {
    receiver: mpsc::UnboundedReceiver<Box<dyn StepJob>>,
}

/// The channel between the body of a database step and its service loop.
pub(crate) fn step_channel() -> (StepRequests, StepJobs) {
    let (sender, receiver) = mpsc::unbounded_channel();
    (StepRequests { sender }, StepJobs { receiver })
}

impl StepRequests {
    fn send_job(&self, job: Box<dyn StepJob>) {
        if self.sender.send(job).is_err() {
            crate::link::defect(
                "database step connection".to_owned(),
                "the database step has ended: its connection is used after its body returned"
                    .to_owned(),
            );
        }
    }

    /// Runs the caller operation `O` on the step's transaction.
    pub(crate) async fn run_caller<O>(&self, request: O::Request) -> Result<O::Answer, Refusal>
    where
        O: WireCallerOperation + 'static,
        O::Request: 'static,
        O::Answer: Send + 'static,
    {
        let (reply, answer) = oneshot::channel();
        self.send_job(Box::new(CallerJob::<O> { request, reply }));
        self.await_reply(answer).await
    }

    /// Makes the transaction of the step able only to roll back, because the client refused a call of the body itself.
    /// A refusal of the core does the same.
    pub(crate) async fn refuse_commit(&self) {
        let (reply, answer) = oneshot::channel();
        self.send_job(Box::new(RefuseCommitJob { reply }));
        self.await_reply(answer).await;
    }

    async fn await_reply<R>(&self, answer: oneshot::Receiver<R>) -> R {
        match answer.await {
            Ok(reply) => reply,
            Err(_) => crate::link::defect(
                "database step connection".to_owned(),
                "the service loop of the database step dropped a request".to_owned(),
            ),
        }
    }

    /// Runs one statement of the step connection.
    pub(crate) async fn run_statement(
        &self,
        statement: &str,
        params: &[SqlValue],
    ) -> Result<StatementAnswer, DatabaseStatementFailed> {
        let (reply, answer) = oneshot::channel();
        self.send_job(Box::new(StatementJob {
            statement: StepStatement {
                sql: statement.to_owned(),
                params: params.iter().map(SqlValue::to_core).collect(),
            },
            reply,
        }));
        self.await_reply(answer).await
    }
}

struct CallerJob<O: WireCallerOperation> {
    request: O::Request,
    reply: oneshot::Sender<Result<O::Answer, Refusal>>,
}

impl<O> StepJob for CallerJob<O>
where
    O: WireCallerOperation + 'static,
    O::Request: 'static,
    O::Answer: Send + 'static,
{
    fn run<'a, 'b, 'c>(
        self: Box<Self>,
        tx: &'a mut DatabaseStepTx<'b, 'c>,
        _unrefused_failure: &'a mut Option<StatementFailure>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>
    where
        'b: 'a,
        'c: 'a,
    {
        Box::pin(async move {
            let CallerJob { request, reply } = *self;
            let result = crate::link::with_defects(tx.run_caller::<O>(request)).await;
            // A dropped receiver means the body stopped waiting; the answer has no reader.
            let _ = reply.send(result);
        })
    }
}

struct RefuseCommitJob {
    reply: oneshot::Sender<()>,
}

impl StepJob for RefuseCommitJob {
    fn run<'a, 'b, 'c>(
        self: Box<Self>,
        tx: &'a mut DatabaseStepTx<'b, 'c>,
        _unrefused_failure: &'a mut Option<StatementFailure>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>
    where
        'b: 'a,
        'c: 'a,
    {
        Box::pin(async move {
            let RefuseCommitJob { reply } = *self;
            tx.refuse_commit();
            // A dropped receiver means the body stopped waiting; the answer has no reader.
            let _ = reply.send(());
        })
    }
}

struct StatementJob {
    statement: StepStatement,
    reply: oneshot::Sender<Result<StatementAnswer, DatabaseStatementFailed>>,
}

impl StepJob for StatementJob {
    fn run<'a, 'b, 'c>(
        self: Box<Self>,
        tx: &'a mut DatabaseStepTx<'b, 'c>,
        unrefused_failure: &'a mut Option<StatementFailure>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>
    where
        'b: 'a,
        'c: 'a,
    {
        Box::pin(async move {
            let StatementJob { statement, reply } = *self;
            let answer = match answer_step_statement(tx, &statement).await {
                Ok(outcome) => statement_answer_of(outcome),
                Err(failure) => Err(statement_error_of(failure, unrefused_failure)),
            };
            // A dropped receiver means the body stopped waiting; the answer has no reader.
            let _ = reply.send(answer);
        })
    }
}

/// The statement error of a failed statement. A failure that decides how the core ends the attempt goes to
/// `unrefused_failure` if that slot is empty: a lost connection, a statement that was not sent, and a statement that
/// the core cancelled at its own bound. Any other refusal is the body's own to handle, also a statement that the
/// server cancelled and a lock that it did not give (`NOWAIT`, a `lock_timeout` of the body): the core itself sees
/// that the time limit of the step passed.
fn statement_error_of(
    failure: StatementFailure,
    unrefused_failure: &mut Option<StatementFailure>,
) -> DatabaseStatementFailed {
    let message = failure.to_string();
    let (cause, decides_attempt_end) = match &failure {
        StatementFailure::StatementRefused { cause, .. } => (
            StatementFailureCause::RefusedByDatabase {
                sqlstate: cause.server_error().code().code().to_owned(),
            },
            match cause {
                RefusalCause::CancelledAfterBound { .. } => true,
                RefusalCause::Server(_) => false,
            },
        ),
        StatementFailure::NotSent { .. } | StatementFailure::OutcomeUnknown { .. } => {
            (StatementFailureCause::ConnectionLost, true)
        }
    };
    if decides_attempt_end && unrefused_failure.is_none() {
        *unrefused_failure = Some(failure);
    }
    DatabaseStatementFailed { cause, message }
}

/// Runs `body` while it serves the calls that `body` makes through its [`StepConnection`] on `tx`. `body` goes on
/// while a call runs. A call that still runs when `body` ends (the body dropped it) runs to its end first, so that
/// the transaction is free for the end of the step. A dropped call that did not start is not made.
///
/// Returns the output of `body` and the first failure of a statement that the server did not refuse (a lost
/// connection or a statement that was not sent), if any: the core ends the attempt by that failure's cause.
pub(crate) async fn serve_step<F: Future>(
    tx: &mut DatabaseStepTx<'_, '_>,
    mut jobs: StepJobs,
    body: F,
) -> (F::Output, Option<StatementFailure>) {
    let mut unrefused_failure: Option<StatementFailure> = None;
    let mut body = std::pin::pin!(body);
    let output = loop {
        tokio::select! {
            biased;
            output = &mut body => break output,
            job = jobs.receiver.recv() => match job {
                Some(job) => {
                    let mut call = job.run(tx, &mut unrefused_failure);
                    tokio::select! {
                        biased;
                        () = &mut call => {}
                        output = &mut body => {
                            call.await;
                            break output;
                        }
                    }
                }
                None => break body.await,
            },
        }
    };
    (output, unrefused_failure)
}

impl std::fmt::Debug for StepRequests {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StepRequests")
    }
}

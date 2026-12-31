//! `serve`: the worker of a client. It is not an operation: it never uses the
//! app connect, so an empty database is installed by the worker and never
//! refused by the admission of an app.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use chrono::{DateTime, Utc};
use tokio_util::sync::CancellationToken;

use crate::check::{format_warning_line, CheckProblem};
use crate::client::{CallForm, ClientCore};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::own_frame::EntryFuture;
use perennial_core_model::refusal::{
    CallField, ContractDefect, DefectCause, DefectSubject, Failure, PerennialDefect, Refusal,
    RefusalCode, RefusalKind, SubjectTarget,
};
use perennial_core_model::worker_manifest::EventHandlers;
use perennial_core_operations::client_calls::config::CheckedWorker;
use perennial_core_operations::client_calls::guarded_call::raise_defect;
use perennial_core_operations::client_calls::guards::{check_call_guards, GuardFacts};
use perennial_core_operations::client_calls::refusal_of::connect::schema_stop_failure;
use perennial_core_operations::client_calls::refusal_of::RefusalOf;
use perennial_core_operations::operations::prepare::refusal_at_prepare;
use perennial_core_operations::operations::refusal_sets::{
    DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES,
};
use perennial_core_operations::operations::{CallName, CallSite, LostReplyRepair, StatementAccess};
use perennial_core_worker::worker::from_manifest::{
    run_worker, WorkerRunEnd, WorkerStart, WorkerStartRefused,
};
use perennial_core_worker::worker::runner_beats::ProcessExitSelfStopHook;

/// What asked the worker to stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerStopCause {
    /// The stop token that the caller of `serve` holds was cancelled.
    StopSignal,
    /// An operator drained the worker.
    DrainRequest,
}

/// How a worker that `serve` ran ended: it stopped gracefully.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServeStopped {
    /// What asked the worker to stop.
    pub cause: WorkerStopCause,
    /// The clock of this process when the worker had stopped.
    pub stopped_at: DateTime<Utc>,
}

/// The codes that `serve` answers: the v9 union `InvalidCall`, `DeployError`
/// and `TransientError`.
const SERVE_REFUSALS: &[RefusalCode] =
    perennial_core_operations::refusal_set![&[], INVALID_CALL_CODES, DEPLOY_CODES, TRANSIENT_CODES];

/// The site of the start of a worker. Its statements register the worker and
/// are idempotent: a statement whose reply is lost is run again by the next
/// start, so a lost reply is a transient refusal (the site is `ReadOnly` for
/// the refusal rule), never an unknown outcome that `serve` has no repair
/// for.
const SERVE_SITE: CallSite = CallSite {
    call: CallName::Serve,
    access: StatementAccess::ReadOnly,
    lost_reply: LostReplyRepair::ReadOnly,
};

/// Logs a warning for each finding of the check of the config: the line of the
/// finding and its remedy. The answer of `create` holds no finding, and a
/// process has no log output of its worker before `serve`. A child process and a
/// process that only sends never come here, so a worker logs each one time.
fn warn_of_findings(findings: &[CheckProblem]) {
    for finding in findings {
        let text = format_warning_line(finding);
        tracing::warn!("{text}");
    }
}

/// The stop cause of a worker that ended with `stop` in its state: the
/// caller's token wins when both stopped it. Pure.
fn stop_cause_of(stop: &CancellationToken) -> WorkerStopCause {
    match stop.is_cancelled() {
        true => WorkerStopCause::StopSignal,
        false => WorkerStopCause::DrainRequest,
    }
}

/// The answer of a run that ended without a start refusal. A worker that
/// stopped for a schema stop answers the schema refusal
/// (`DATABASE_SCHEMA_NEWER_THAN_CLIENT`, with its versions as numbers). A
/// worker that stopped because its children could not serve on answers the
/// refusal that the same cause has at a start. A service loop that died while
/// the worker served is a defect: the worker stopped, and the process
/// supervisor restarts the process.
fn stopped_answer(end: WorkerRunEnd, stop: &CancellationToken) -> Result<ServeStopped, Refusal> {
    match end {
        WorkerRunEnd::Stopped(_) | WorkerRunEnd::StoppedDuringBoot(_) => Ok(ServeStopped {
            cause: stop_cause_of(stop),
            stopped_at: Utc::now(),
        }),
        WorkerRunEnd::SchemaStopped { stop } => Err(serve_refusal(schema_stop_failure(&stop))),
        WorkerRunEnd::ChildrenFailed { failure, .. } => {
            Err(serve_refusal(failure.failure(&SERVE_SITE)))
        }
        WorkerRunEnd::ServiceLoopDied { death, .. } => {
            tracing::error!(
                service = death.service.name(),
                cause = %death.cause,
                "a service of the worker died, and the worker stopped"
            );
            PerennialDefect {
                subject: DefectSubject::Call(CallName::Serve),
                cause: DefectCause::ContractBroken {
                    what: ContractDefect::WorkerServiceLoopDied,
                },
            }
            .raise()
        }
    }
}

/// The answer of a worker start that `refused` ended, or its defect, raised. The
/// payload of a defect has no room for the text of its cause (which definition,
/// which limits), so a log record writes that text first.
fn start_refusal(refused: WorkerStartRefused) -> Refusal {
    let cause = refused.to_string();
    let failure = refused.failure(&SERVE_SITE);
    match &failure {
        Failure::Defect(_) => {
            tracing::error!(cause = %cause, "the worker did not start: {cause}");
        }
        Failure::Refused { .. } => {}
    }
    serve_refusal(failure)
}

/// The refusal that `failure` is for `serve`, or its defect, raised.
fn serve_refusal(failure: Failure) -> Refusal {
    refusal_at_prepare(
        CallName::Serve,
        SubjectTarget::NoTarget,
        failure,
        SERVE_REFUSALS,
    )
}

impl ClientCore {
    /// Runs the worker of this client until `stop` is cancelled or an
    /// operator drains it, and stops it gracefully ([`run_worker`]). The
    /// worker connects on its own ([`perennial_core_store::broker::connect::ConnectingProcess::Worker`]),
    /// installs the schema and registers the definitions.
    ///
    /// Steps, in order: the guards; the stage (a closed client is a defect);
    /// the worker choice; the notice handlers: the registration ends (`Open`
    /// becomes `Served`), and when a handler is registered the names are
    /// written into the handlers of the worker manifest; then the worker runs.
    /// Serving again on one client, for example after a transient refusal,
    /// runs a worker with the same manifest and the same handlers.
    ///
    /// Answers: [`ServeStopped`] when the worker stopped gracefully. A worker
    /// whose build is older than the oldest version that the database serves
    /// (a breaking migration applied while it ran) stops at once with no
    /// drain, and answers `DATABASE_SCHEMA_NEWER_THAN_CLIENT`. A worker whose
    /// children cannot serve on (no replacement child can start, or a child of
    /// a kind that was down at the start is over its memory limit) stops
    /// gracefully, and answers the `DeployError` that the cause has at a start.
    /// After a refusal at or past the registration, the worker row stays
    /// registered with no beat: a peer's reaper declares it dead.
    ///
    /// Errors: the [`Refusal`] of the v9 answer: `InvalidCall`
    /// (`WORKER_CONFIG_MISSING`, nothing is written), `DeployError` or
    /// `TransientError`. A start refusal with no v9 code, a value that the
    /// check of the client passed, and a service loop that died are
    /// defects ([`perennial_core_worker::worker::start_refusals`]).
    pub fn serve(&self, stop: CancellationToken) -> EntryFuture<'_, Result<ServeStopped, Refusal>> {
        Box::pin(self.serve_until_stopped(stop))
    }

    /// The body of [`Self::serve`].
    async fn serve_until_stopped(&self, stop: CancellationToken) -> Result<ServeStopped, Refusal> {
        let call = DefectSubject::Call(CallName::Serve);
        if let Err(cause) = check_call_guards(GuardFacts::of_calling_thread(), CallForm::Async) {
            raise_defect(call, cause);
        }
        if self.is_closed() {
            raise_defect(call, DefectCause::ClientUsedAfterClose);
        }
        let mut manifest = match self.settings().config().worker() {
            CheckedWorker::Worker(manifest) => (**manifest).clone(),
            CheckedWorker::NoWorker => return Err(serve_refusal(worker_config_missing())),
        };
        match self.handlers_of_served_worker() {
            EventHandlers::NoHandlers => {}
            handlers @ EventHandlers::Handlers { .. } => manifest.handlers = handlers,
        }
        warn_of_findings(self.config_findings());
        let config = self.settings().config();
        let start = WorkerStart {
            manifest,
            definitions: (**self.settings().definitions()).clone(),
            family: self.family(),
            codec: config.codec.clone(),
            self_stop: Arc::new(ProcessExitSelfStopHook(config.process_exit.clone())),
            app: self.attempt_app(),
            served_app: self.served_app(),
        };
        match run_worker(start, stop.clone()).await {
            Ok(end) => stopped_answer(end, &stop),
            Err(refused) => Err(start_refusal(refused)),
        }
    }
}

/// The failure of a client that has no worker configuration.
fn worker_config_missing() -> Failure {
    Failure::refused(
        RefusalKind::InvalidCall {
            code: InvalidCallCode::WorkerConfigMissing,
            field: CallField::Worker,
        },
        "the client was created with no worker configuration",
    )
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod code_tests;

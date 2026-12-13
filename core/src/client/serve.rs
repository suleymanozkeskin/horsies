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

use tokio_util::sync::CancellationToken;

use crate::catalog::InvalidCallCode;
use crate::client::client_core::raise_defect;
use crate::client::guards::{check_call_guards, GuardFacts};
use crate::client::{CallForm, ClientCore, WorkerChoice};
use crate::operations::CallName;
use crate::process_exit::ProcessExit;
use crate::refusal::{
    CallField, DefectCause, DefectSubject, Refusal, RefusalDetail, RefusalKind, RefusalSubject,
    SubjectTarget,
};
use crate::worker::from_manifest::{run_worker, WorkerRunEnd, WorkerStart, WorkerStartRefused};
use crate::worker::runner_beats::ProcessExitSelfStopHook;

/// Why `serve` did not run a worker to its end.
#[derive(Debug, thiserror::Error)]
pub enum ServeRefused {
    /// The client has no worker (`InvalidCall(WORKER_CONFIG_MISSING)`).
    #[error("the client has no worker configuration: {}", .0.detail.as_str())]
    WorkerConfigMissing(Refusal),
    /// The worker did not start. What the boot opened is closed. After a
    /// refusal at or past the registration, the worker row stays registered
    /// with no beat: a peer's reaper declares it dead.
    #[error("{0}")]
    StartRefused(WorkerStartRefused),
}

impl ClientCore {
    /// Runs the worker of this client until `stop` is cancelled or an
    /// operator drains it, and stops it gracefully ([`run_worker`]). The
    /// worker connects on its own ([`crate::broker::connect::ConnectingProcess::Worker`]),
    /// installs the schema and registers the definitions.
    ///
    /// Steps, in order: the guards; the stage (a closed client is a defect);
    /// the worker choice; the notice handlers: the set that `on_notice`
    /// built is taken (`Open` becomes `Taken`), and when it holds a handler
    /// its names are written into the handlers of the worker manifest; then
    /// the worker runs. Serving twice on one client runs the second worker with
    /// the manifest as configured.
    ///
    /// Errors: [`ServeRefused`]. Nothing is written when the client has no
    /// worker.
    pub async fn serve(&self, stop: CancellationToken) -> Result<WorkerRunEnd, ServeRefused> {
        let call = DefectSubject::Call(CallName::Serve);
        if let Err(cause) = check_call_guards(GuardFacts::of_calling_thread(), CallForm::Async) {
            raise_defect(call, cause);
        }
        if self.is_closed() {
            raise_defect(call, DefectCause::ClientUsedAfterClose);
        }
        let mut manifest = match self.checked().config().worker() {
            WorkerChoice::Worker(manifest) => (**manifest).clone(),
            WorkerChoice::NoWorker => {
                return Err(ServeRefused::WorkerConfigMissing(Refusal::new(
                    RefusalKind::InvalidCall {
                        code: InvalidCallCode::WorkerConfigMissing,
                        field: CallField::Worker,
                    },
                    RefusalSubject {
                        call: CallName::Serve,
                        target: SubjectTarget::NoTarget,
                    },
                    RefusalDetail::new("the client was created with no worker configuration"),
                )))
            }
        };
        if let Some(handlers) = self.take_notice_handlers().filter(|set| !set.is_empty()) {
            manifest.handlers = handlers.manifest();
        }
        let config = self.checked().config();
        let start = WorkerStart {
            manifest,
            definitions: (**self.checked().definitions()).clone(),
            family: self.family(),
            codec: config.codec.clone(),
            self_stop: Arc::new(ProcessExitSelfStopHook(ProcessExit::Standard)),
            #[cfg(test)]
            loop_fault: Default::default(),
        };
        run_worker(start, stop)
            .await
            .map_err(ServeRefused::StartRefused)
    }
}

#[cfg(test)]
mod tests;

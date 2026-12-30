//! What every read and wait of this family runs on, and the shared steps of
//! its failures.
//!
//! - [`ReadContext`]: the pools and the statement log of one call.
//! - [`until_closed`]: a call in flight ends with the defect
//!   `ClientClosedDuringCall` when its client closes.
//! - [`read_failure`]: the conversion of an error of a read or a wait, which
//!   writes nothing, so a lost reply is a transient refusal.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::future::Future;
use std::sync::Arc;

use crate::client_calls::refusal_of::database::defect;
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::{CallName, CallSite, LostReplyRepair, StatementAccess};
use perennial_core_db::db::CorePool;
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::value_codec::ValueCodec;
use perennial_core_model::refusal::RefusalKind;
use perennial_core_model::refusal::{
    CallField, CoreComponent, DefectCause, DefectSubject, Failure, PerennialDefect,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::connected::ListenerAccess;
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::OpenPools;
use perennial_core_store::broker::process_listener::ProcessListener;

/// The pools and the statement log that one call reads on.
pub(crate) struct ReadContext {
    pools: Arc<OpenPools>,
    log: StatementLog,
}

impl ReadContext {
    /// The context of `call` on `on`.
    ///
    /// Errors: the failure of the pool settings, as the call answers it.
    pub(crate) fn open(on: &Connected, call: CallName) -> Result<Self, Failure> {
        match on.open_pools() {
            Ok(pools) => Ok(Self {
                pools,
                log: on.statement_log(),
            }),
            Err(refused) => Err(refused.failure(&read_site(call))),
        }
    }

    /// The pool that the reads check connections out of.
    pub(super) fn pool(&self) -> &CorePool {
        self.pools.main()
    }

    /// The statement log of the client.
    pub(super) const fn log(&self) -> StatementLog {
        self.log
    }
}

/// The site of a call that reads: it writes nothing, so a lost reply means a
/// lost connection and nothing else.
pub(super) fn read_site(call: CallName) -> CallSite {
    CallSite {
        call,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

/// The failure of `error` at a call that reads.
pub(super) fn read_failure<E: RefusalOf>(call: CallName, error: E) -> Failure {
    error.failure(&read_site(call))
}

/// The app codec of the client, as the reads take it.
pub(super) fn codec_of(on: &Connected) -> Option<&dyn ValueCodec> {
    Some(on.codec().as_ref())
}

/// The process listener of the client, when its scope has one.
pub(super) fn listener_of(on: &Connected) -> Option<&ProcessListener> {
    match on.listener() {
        ListenerAccess::Listener(listener) => Some(listener),
        ListenerAccess::NoListener => None,
    }
}

/// Runs `work`. When the client closes first, the call ends with the defect
/// `ClientClosedDuringCall`: no read of a closed client answers.
pub(super) async fn until_closed<A>(
    on: &Connected,
    call: CallName,
    work: impl Future<Output = Result<A, Failure>>,
) -> Result<A, Failure> {
    tokio::select! {
        biased;
        () = on.calls().cancelled() => Err(Failure::Defect(PerennialDefect {
            subject: DefectSubject::Call(call),
            cause: DefectCause::ClientClosedDuringCall,
        })),
        answered = work => answered,
    }
}

/// The three members of [`CoreOperation`](crate::operations::CoreOperation) of
/// an outside wait with a `max_wait` member: its bound, one try of it, and its
/// one try when nobody tries again. `$wait` runs the wait: it takes the
/// connection, the operation and the note of the good reads.
macro_rules! apply_as_outside_wait {
    ($wait:path) => {
        fn outside_wait(&self) -> $crate::operations::operation::OutsideWait {
            $crate::operations::operation::OutsideWait::AtMost(self.max_wait.get())
        }

        fn apply_try_of_wait<'a>(
            mut self,
            on: &'a Connected,
            _mode: CallMode,
            wait_try: $crate::operations::operation::WaitTry,
        ) -> OperationFuture<'a, Self::Answer> {
            self.max_wait = MaxWait(wait_try.left);
            Box::pin(until_closed(
                on,
                Self::CALL,
                $wait(on, self.into(), wait_try.good_reads),
            ))
        }

        fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, Self::Answer> {
            let wait_try = $crate::operations::operation::WaitTry::alone(self.max_wait.get());
            self.apply_try_of_wait(on, mode, wait_try)
        }
    };
}
pub(super) use apply_as_outside_wait;

/// The refusal `InvalidCall` of `code` for the argument `field`.
pub(super) fn invalid_call(code: InvalidCallCode, field: CallField, detail: &str) -> Failure {
    Failure::refused(RefusalKind::InvalidCall { code, field }, detail)
}

/// A defect of a stored fact that a read could not take: the row has not the
/// shape that the contract of the read states.
pub(super) fn read_contract_broken() -> Failure {
    defect(
        DefectCause::ContractBroken {
            what: perennial_core_model::refusal::ContractDefect::HistoryReadContract,
        },
        CoreComponent::Conversion,
    )
}

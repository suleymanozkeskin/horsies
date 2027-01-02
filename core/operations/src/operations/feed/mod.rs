//! The feed operations: register and remove a reader, read a window of
//! events, and read the current position.
//!
//! A waiting read subscribes to the feed doorbell on the process listener of
//! the client ([`Doorbell::ProcessListener`]) and polls at an interval as the
//! fallback. Close of the client ends a waiting read with the defect
//! `CLIENT_CLOSED_DURING_CALL`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

mod convert;
mod window;

#[cfg(test)]
mod tests;

use std::time::Duration;

pub use self::window::{FeedEventRead, FeedWindow};
// The name of a feed reader and its lag bound.
use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::commands::refusal_sets::{
    command_refusals, INFRASTRUCTURE_CODES, SERVICE_CODES,
};
use crate::operations::commands::support::{call_again_site, invalid_call, open_pools, read_site};
use crate::operations::operation::{OutsideWait, WaitTry};
use crate::operations::wire::families::reads::MaxWait;
use crate::operations::{
    CallMode, CallName, CallSite, CoreOperation, LostReplyRepair, OperationFuture, StatementAccess,
};
use perennial_core_model::catalog::InvalidCallCode;
use perennial_core_model::core::id_texts::FeedPositionText;
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{
    CallField, DefectCause, DefectSubject, Failure, PerennialDefect, RefusalCode, SubjectTarget,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::connected::ListenerAccess;
use perennial_core_store::broker::good_reads::GoodReads;
use perennial_core_store::feed::position::FeedPosition;
use perennial_core_store::feed::reader::{
    current_position, read_feed, register_reader, unregister_reader, Doorbell, FeedRead,
    FeedReadContext, FeedReadRequest, FeedStart,
};
pub use perennial_core_store::feed::reader::{
    FeedMaxLag, FeedMaxLagError, FeedReaderName, FeedReaderNameError,
};

/// Where a new reader starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedStartAt {
    /// After the last group that exists now.
    Now,
    /// At the oldest group that is still readable.
    Oldest,
    /// After a position that the reader names: it has read up to it.
    After(FeedPositionText),
}

/// The position of a text form as the feed holds it.
///
/// Errors: the `InvalidCall` refusal for `field` when the group is negative.
fn position_of(form: FeedPositionText, field: CallField) -> Result<FeedPosition, Failure> {
    FeedPosition::from_form(form).map_err(|error| {
        invalid_call(
            InvalidCallCode::TextFormMalformed,
            field,
            &error.to_string(),
        )
    })
}

/// The site of a call that reads and a repeat of the same call repairs.
fn feed_read_site() -> CallSite {
    CallSite {
        call: CallName::ReadFeed,
        access: StatementAccess::ReadOnly,
        lost_reply: LostReplyRepair::CallAgain,
    }
}

/// What a registration answers: v9 `FeedReaderRegistered`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedReaderRegistered {
    /// The position that the reader stands at.
    pub position: FeedPositionText,
    /// The name was registered before; its stored position is the answer.
    pub already_registered: bool,
}

/// Registers a feed reader, or answers the stored position of the name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisterFeedReader {
    pub name: FeedReaderName,
    pub start: FeedStartAt,
    pub max_lag: FeedMaxLag,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for RegisterFeedReader {}

impl CoreOperation for RegisterFeedReader {
    const CALL: CallName = CallName::RegisterFeedReader;
    const REFUSALS: &'static [RefusalCode] =
        command_refusals!(INFRASTRUCTURE_CODES; OutcomeUnknownCallAgain);
    type Answer = FeedReaderRegistered;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::CallAgain
    }

    fn apply<'a>(
        self,
        on: &'a Connected,
        _mode: CallMode,
    ) -> OperationFuture<'a, FeedReaderRegistered> {
        Box::pin(async move {
            let site = call_again_site(Self::CALL);
            let pools = open_pools(on, &site)?;
            let start = match self.start {
                FeedStartAt::Now => FeedStart::Now,
                FeedStartAt::Oldest => FeedStart::Oldest,
                FeedStartAt::After(form) => FeedStart::After(position_of(form, CallField::Start)?),
            };
            let registered = register_reader(
                pools.main(),
                on.statement_log(),
                &self.name,
                start,
                self.max_lag,
            )
            .await
            .map_err(|error| error.failure(&site))?;
            Ok(FeedReaderRegistered {
                position: registered.position.to_form(),
                already_registered: registered.already_registered,
            })
        })
    }
}

/// What a removal answers: v9 `FeedReaderRemoved`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedReaderRemoved {
    /// No reader had the name.
    pub already_absent: bool,
}

/// Removes a feed reader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnregisterFeedReader {
    pub name: FeedReaderName,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for UnregisterFeedReader {}

impl CoreOperation for UnregisterFeedReader {
    const CALL: CallName = CallName::UnregisterFeedReader;
    const REFUSALS: &'static [RefusalCode] =
        command_refusals!(INFRASTRUCTURE_CODES; OutcomeUnknownCallAgain);
    type Answer = FeedReaderRemoved;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::CallAgain
    }

    fn apply<'a>(
        self,
        on: &'a Connected,
        _mode: CallMode,
    ) -> OperationFuture<'a, FeedReaderRemoved> {
        Box::pin(async move {
            let site = call_again_site(Self::CALL);
            let pools = open_pools(on, &site)?;
            let removed = unregister_reader(pools.main(), on.statement_log(), &self.name)
                .await
                .map_err(|error| error.failure(&site))?;
            Ok(FeedReaderRemoved {
                already_absent: removed.already_absent,
            })
        })
    }
}

/// What a read answers: a window of events, or the wait ended with none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedReadAnswer {
    /// The events after `after`, in feed order.
    Window(FeedWindow),
    /// No event came within the wait; `position` is `after`.
    Empty { position: FeedPositionText },
}

/// Reads the events after a position, and acknowledges that position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadFeed {
    pub name: FeedReaderName,
    pub after: FeedPositionText,
    /// The longest wait for a first event: above zero, no maximum but the
    /// JSON integer range of its microseconds.
    pub max_wait: MaxWait,
}

impl perennial_core_model::core::operation_form::sealed::Sealed for ReadFeed {}

impl CoreOperation for ReadFeed {
    const CALL: CallName = CallName::ReadFeed;
    const REFUSALS: &'static [RefusalCode] = command_refusals!(
        INFRASTRUCTURE_CODES;
        FeedGap, FeedReaderNotRegistered, FeedPositionAheadOfReader, OutcomeUnknownCallAgain
    );
    type Answer = FeedReadAnswer;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::CallAgain
    }

    fn outside_wait(&self) -> OutsideWait {
        OutsideWait::AtMost(self.max_wait.get())
    }

    fn apply_try_of_wait<'a>(
        mut self,
        on: &'a Connected,
        _mode: CallMode,
        wait_try: WaitTry,
    ) -> OperationFuture<'a, FeedReadAnswer> {
        self.max_wait = MaxWait(wait_try.left);
        Box::pin(self.read(on, wait_try.good_reads))
    }

    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, FeedReadAnswer> {
        let wait_try = WaitTry::alone(self.max_wait.get());
        self.apply_try_of_wait(on, mode, wait_try)
    }
}

impl ReadFeed {
    /// One try of the read, which notes each look that answered in `good_reads`.
    async fn read(self, on: &Connected, good_reads: GoodReads) -> Result<FeedReadAnswer, Failure> {
        let site = feed_read_site();
        let pools = open_pools(on, &site)?;
        let after = position_of(self.after, CallField::After)?;
        let doorbell = match on.listener() {
            ListenerAccess::Listener(listener) => Doorbell::ProcessListener(listener),
            ListenerAccess::NoListener => Doorbell::PollOnly,
        };
        let context = FeedReadContext {
            pool: pools.main(),
            log: on.statement_log(),
            saves: on.feed_saves(),
            doorbell,
        };
        let request = FeedReadRequest {
            name: &self.name,
            after,
            max_wait: self.max_wait.get(),
            good_reads,
        };
        let read = tokio::select! {
            () = on.calls().cancelled() => return Err(closed_during_call()),
            read = read_feed(&context, &request) => read,
        };
        match read.map_err(|error| error.failure(&site))? {
            FeedRead::Empty { position } => Ok(FeedReadAnswer::Empty {
                position: position.to_form(),
            }),
            FeedRead::Window {
                events,
                last_position,
            } => {
                let window = window::decode_window(&pools, on, events, last_position).await?;
                Ok(FeedReadAnswer::Window(window))
            }
        }
    }
}

/// The defect of a client that closed while a read waited.
fn closed_during_call() -> Failure {
    Failure::Defect(PerennialDefect {
        subject: DefectSubject::Call(CallName::ReadFeed),
        cause: DefectCause::ClientClosedDuringCall,
    })
}

/// Reads the position of the last group of the feed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadFeedPosition;

impl perennial_core_model::core::operation_form::sealed::Sealed for ReadFeedPosition {}

impl CoreOperation for ReadFeedPosition {
    const CALL: CallName = CallName::FeedPosition;
    const REFUSALS: &'static [RefusalCode] = SERVICE_CODES;
    type Answer = FeedPositionText;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(
        self,
        on: &'a Connected,
        _mode: CallMode,
    ) -> OperationFuture<'a, FeedPositionText> {
        Box::pin(async move {
            let site = read_site(Self::CALL);
            let pools = open_pools(on, &site)?;
            let position = current_position(pools.main(), on.statement_log())
                .await
                .map_err(|error| error.failure(&site))?;
            Ok(position.to_form())
        })
    }
}

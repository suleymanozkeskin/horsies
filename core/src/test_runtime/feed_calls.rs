//! The feed calls of a test runtime: register a reader, unregister it, read
//! a window and read the position of the feed. A position is a
//! [`FeedPositionText`]: the group and the place inside it.
//!
//! Each call runs the production feed function on the control pools of the
//! runtime, through the same path as `send_task`: a crash plan is in force
//! and a lost reply armed for the call is taken after the call committed.
//! The answer of a lost reply of a feed call is `OutcomeUnknownCallAgain`:
//! the same call, repeated, finds the same state (a registration by name, an
//! unregistration by name, a read of the stored position).
//!
//! A waiting read subscribes to the feed doorbell on the process listener of
//! the control handle, so it wakes when a step of the runtime moves groups
//! (the step sends the doorbell through the notice pump of the worker pools).
//! It polls too, as a production read does. The step is the only sequencer
//! of the runtime: the doorbell adds no clock of its own.
//!
//! The runtime does not move the groups of the feed by itself between a
//! write and a read: [`TestRuntime::step`] runs one sequencer pass, so a test
//! steps (or runs until idle) before it reads.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use chrono::{DateTime, Utc};

use super::calls::{CallError, CallName, LostReplyForm};
use super::{crash, TestRuntime};
use crate::broker::core_rows::StatementLog;
use crate::broker::repeat::FeedPositionText;
use crate::feed::position::FeedPosition;
use crate::feed::reader::{
    current_position, read_feed, register_reader, unregister_reader, Doorbell, FeedMaxLag,
    FeedPositionSaves, FeedRead, FeedReadContext, FeedReadRequest, FeedReaderName, FeedStart,
};

/// Where a new feed reader starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FeedStartAt {
    /// After the last group that exists now.
    Now,
    /// At the oldest group that is still readable.
    Oldest,
    /// After `position`: the end of a group, or an event inside one.
    After { position: FeedPositionText },
}

/// The answer of a registration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedReaderRegistered {
    /// The position that the reader stands at.
    pub position: FeedPositionText,
    /// The name existed before; `position` is its stored position.
    pub already_registered: bool,
}

/// The answer of an unregistration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FeedReaderRemoved {
    /// No reader had this name.
    pub already_absent: bool,
}

/// One event of a window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeedEventRead {
    /// The position of this event: a read after it starts at the next event.
    pub position: FeedPositionText,
    /// When the sequencer gave the group of the event its position.
    pub sequenced_at: DateTime<Utc>,
}

/// The answer of a read that did not refuse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FeedWindowRead {
    /// The events after the position that the read named, at least one, at
    /// most 1,000. The window may start and end inside a group.
    Window {
        events: Vec<FeedEventRead>,
        last_position: FeedPositionText,
    },
    /// No event after the position within the wait.
    Empty { position: FeedPositionText },
}

fn refused(call: CallName, cause: impl std::fmt::Display) -> CallError {
    CallError::Refused {
        call,
        cause: cause.to_string(),
    }
}

fn name_of(call: CallName, text: &str) -> Result<FeedReaderName, CallError> {
    FeedReaderName::parse(text).map_err(|error| refused(call, error))
}

fn position_of(call: CallName, form: FeedPositionText) -> Result<FeedPosition, CallError> {
    FeedPosition::from_form(form).map_err(|error| refused(call, error))
}

fn window_of(read: FeedRead) -> FeedWindowRead {
    match read {
        FeedRead::Window {
            events,
            last_position,
        } => FeedWindowRead::Window {
            events: events
                .into_iter()
                .map(|item| FeedEventRead {
                    position: item.position.to_form(),
                    sequenced_at: item.sequenced_at,
                })
                .collect(),
            last_position: last_position.to_form(),
        },
        FeedRead::Empty { position } => FeedWindowRead::Empty {
            position: position.to_form(),
        },
    }
}

impl TestRuntime {
    /// Registers the feed reader `name` (`register-event-reader`).
    ///
    /// Errors: [`CallError`]; `Refused` for a name or a lag the feed
    /// refuses, nothing changed.
    pub async fn register_feed_reader(
        &self,
        name: &str,
        start: FeedStartAt,
        max_lag: Duration,
    ) -> Result<FeedReaderRegistered, CallError> {
        let call = CallName::RegisterFeedReader;
        let reader = name_of(call, name)?;
        let lag = FeedMaxLag::new(max_lag).map_err(|error| refused(call, error))?;
        let start = match start {
            FeedStartAt::Now => FeedStart::Now,
            FeedStartAt::Oldest => FeedStart::Oldest,
            FeedStartAt::After { position } => FeedStart::After(position_of(call, position)?),
        };
        let pools = self.control_pools(call)?;
        let outcome = crash::run_with_plan(self.crash.clone(), async {
            register_reader(pools.pools().main(), StatementLog::Off, &reader, start, lag)
                .await
                .map(|registered| FeedReaderRegistered {
                    position: registered.position.to_form(),
                    already_registered: registered.already_registered,
                })
                .map_err(|error| error.to_string())
        })
        .await;
        self.call_answer_of(call, LostReplyForm::CallAgain, outcome)
            .await
    }

    /// Unregisters the feed reader `name`.
    ///
    /// Errors: [`CallError`].
    pub async fn unregister_feed_reader(&self, name: &str) -> Result<FeedReaderRemoved, CallError> {
        let call = CallName::UnregisterFeedReader;
        let reader = name_of(call, name)?;
        let pools = self.control_pools(call)?;
        let outcome = crash::run_with_plan(self.crash.clone(), async {
            unregister_reader(pools.pools().main(), StatementLog::Off, &reader)
                .await
                .map(|removed| FeedReaderRemoved {
                    already_absent: removed.already_absent,
                })
                .map_err(|error| error.to_string())
        })
        .await;
        self.call_answer_of(call, LostReplyForm::CallAgain, outcome)
            .await
    }

    /// Reads the events after `after` for the reader `name`, waiting up to
    /// `max_wait` for the first one (`read-event-feed`).
    ///
    /// Errors: [`CallError`]; `Refused` names the refusal of the feed (an
    /// unknown reader, a position above the feed, a gap).
    pub async fn read_feed(
        &self,
        name: &str,
        after: FeedPositionText,
        max_wait: Duration,
    ) -> Result<FeedWindowRead, CallError> {
        let call = CallName::ReadFeed;
        let reader = name_of(call, name)?;
        let after = position_of(call, after)?;
        let pools = self.control_pools(call)?;
        let saves = FeedPositionSaves::of_design();
        let outcome = crash::run_with_plan(self.crash.clone(), async {
            let context = FeedReadContext {
                pool: pools.pools().main(),
                log: StatementLog::Off,
                saves: &saves,
                doorbell: Doorbell::ProcessListener(self.control.listener()),
            };
            let request = FeedReadRequest {
                name: &reader,
                after,
                max_wait,
            };
            read_feed(&context, &request)
                .await
                .map(window_of)
                .map_err(|error| error.to_string())
        })
        .await;
        self.call_answer_of(call, LostReplyForm::CallAgain, outcome)
            .await
    }

    /// The position after the last group that exists (group 0 before the
    /// first).
    ///
    /// Errors: [`CallError`].
    pub async fn feed_position(&self) -> Result<FeedPositionText, CallError> {
        let call = CallName::FeedPosition;
        let pools = self.control_pools(call)?;
        let outcome = crash::run_with_plan(self.crash.clone(), async {
            current_position(pools.pools().main(), StatementLog::Off)
                .await
                .map(FeedPosition::to_form)
                .map_err(|error| error.to_string())
        })
        .await;
        self.call_answer_of(call, LostReplyForm::CallAgain, outcome)
            .await
    }
}

//! The bounded values that the commands take and the answers that they give.
//!
//! A value of these types is valid when it exists: its constructor checks the
//! bound once, and the operations trust it.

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
use uuid::Uuid;

use crate::catalog::InvalidCallCode;
use crate::core::defaults::{OPERATOR_REASON_MAXIMUM, RUN_LIMIT_MAXIMUM};
use crate::core::history::identity::uuid7::{
    is_client_uuid7, mint_task_id, mint_task_id_at, Uuid7Error,
};
use crate::refusal::{CallField, TextHasNul};

/// Why a text is not an operator reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum OperatorReasonRefused {
    /// The reason is empty.
    #[error("an operator reason is at least 1 byte")]
    Empty,
    /// The reason is longer than the bound.
    #[error("an operator reason is at most {OPERATOR_REASON_MAXIMUM} bytes; the text has {given}")]
    AboveMaximum { given: usize },
    /// The reason has a NUL character.
    #[error(transparent)]
    HasNul(TextHasNul),
}

impl OperatorReasonRefused {
    /// The `InvalidCall` code and argument that name this refusal:
    /// `TEXT_SIZE_OUT_OF_RANGE` for the length, `TEXT_HAS_NUL` for a NUL
    /// character. Pure.
    pub const fn invalid_call(&self) -> (InvalidCallCode, CallField) {
        let code = match self {
            Self::Empty | Self::AboveMaximum { .. } => InvalidCallCode::TextSizeOutOfRange,
            Self::HasNul(refused) => refused.invalid_call(),
        };
        (code, CallField::Reason)
    }
}

/// The reason of an operator command: 1 to [`OPERATOR_REASON_MAXIMUM`] bytes
/// with no character U+0000.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperatorReason(String);

impl OperatorReason {
    /// The reason `text`.
    ///
    /// Errors: [`OperatorReasonRefused`] for an empty text, a text above the
    /// bound, or a text with a NUL character.
    pub fn new(text: String) -> Result<Self, OperatorReasonRefused> {
        match text.len() {
            0 => Err(OperatorReasonRefused::Empty),
            given if given > OPERATOR_REASON_MAXIMUM => {
                Err(OperatorReasonRefused::AboveMaximum { given })
            }
            _ => match TextHasNul::check(&text) {
                Ok(()) => Ok(Self(text)),
                Err(refused) => Err(OperatorReasonRefused::HasNul(refused)),
            },
        }
    }

    /// The text of the reason.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The text of the reason, owned.
    pub fn into_string(self) -> String {
        self.0
    }
}

/// Why a UUID is not a command id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("command id {given} is not a client UUIDv7")]
pub struct CommandIdRefused {
    pub given: Uuid,
}

/// The id of one operator command: a client-made UUIDv7. The next try after a
/// lost reply inside the call carries the id of the first copy, so the database
/// finds the first copy's row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CommandId(Uuid);

impl CommandId {
    /// The command id `id`.
    ///
    /// Errors: [`CommandIdRefused`] for a UUID that is not a version 7 UUID.
    pub fn new(id: Uuid) -> Result<Self, CommandIdRefused> {
        match is_client_uuid7(id) {
            true => Ok(Self(id)),
            false => Err(CommandIdRefused { given: id }),
        }
    }

    /// A new command id from the system clock.
    ///
    /// Errors: [`Uuid7Error`] when the clock is outside the UUIDv7 range.
    pub fn mint() -> Result<Self, Uuid7Error> {
        mint_task_id().map(Self)
    }

    /// A new command id with the time `at` (the clock of a test runtime).
    ///
    /// Errors: [`Uuid7Error`] when `at` is outside the UUIDv7 range.
    pub fn mint_at(at: DateTime<Utc>) -> Result<Self, Uuid7Error> {
        mint_task_id_at(at.timestamp_millis()).map(Self)
    }

    /// The UUID of the command id.
    pub const fn uuid(self) -> Uuid {
        self.0
    }
}

/// Why a version number is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a workflow version is 1 to {maximum}; the number is {given}", maximum = VersionNumber::MAXIMUM)]
pub struct VersionNumberRefused {
    pub given: u16,
}

impl VersionNumberRefused {
    /// The `InvalidCall` code and argument that name this refusal. Pure.
    pub const fn invalid_call(&self) -> (InvalidCallCode, CallField) {
        (InvalidCallCode::CountOutOfRange, CallField::Version)
    }
}

/// The number of a workflow version: 1 to [`VersionNumber::MAXIMUM`] (the
/// stored column is a signed 16-bit number).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct VersionNumber(u16);

impl VersionNumber {
    /// The highest version number.
    pub const MAXIMUM: u16 = i16::MAX as u16;

    /// The version number `number`.
    ///
    /// Errors: [`VersionNumberRefused`] for 0 or a number above the maximum.
    pub fn new(number: u16) -> Result<Self, VersionNumberRefused> {
        match (1..=Self::MAXIMUM).contains(&number) {
            true => Ok(Self(number)),
            false => Err(VersionNumberRefused { given: number }),
        }
    }

    /// The number.
    pub const fn get(self) -> u16 {
        self.0
    }

    /// The number as the stored 16-bit column holds it.
    pub const fn stored(self) -> i16 {
        self.0 as i16
    }
}

/// The nanoseconds of one microsecond.
const NANOSECONDS_PER_MICROSECOND: u32 = 1_000;

/// Why an end window is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum EndWindowRefused {
    /// The window is zero.
    #[error("an end window is above 0")]
    NotAboveZero,
    /// The window passes the time that the database represents.
    #[error("an end window of {window:?} passes the representable time")]
    NotRepresentable { window: Duration },
    /// The window has a part below one microsecond: the database and the
    /// record of a lost command keep whole microseconds.
    #[error("an end window is a whole number of microseconds; {window:?} is not")]
    NotWholeMicroseconds { window: Duration },
}

impl EndWindowRefused {
    /// The `InvalidCall` code and argument that name this refusal. Pure.
    pub const fn invalid_call(&self) -> (InvalidCallCode, CallField) {
        (InvalidCallCode::DurationOutOfRange, CallField::Window)
    }
}

/// The end window of an end request: above 0, with no maximum below the time
/// that the database represents.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EndWindow(Duration);

impl EndWindow {
    /// The end window `window`.
    ///
    /// Errors: [`EndWindowRefused`] for zero, a window with a part below one
    /// microsecond, or a window that `chrono::Duration` cannot hold.
    pub fn new(window: Duration) -> Result<Self, EndWindowRefused> {
        if window.is_zero() {
            return Err(EndWindowRefused::NotAboveZero);
        }
        if !window
            .subsec_nanos()
            .is_multiple_of(NANOSECONDS_PER_MICROSECOND)
        {
            return Err(EndWindowRefused::NotWholeMicroseconds { window });
        }
        match chrono::Duration::from_std(window) {
            Ok(_) => Ok(Self(window)),
            Err(_) => Err(EndWindowRefused::NotRepresentable { window }),
        }
    }

    /// The window.
    pub const fn get(self) -> Duration {
        self.0
    }
}

/// Why a run limit bound is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a run limit holds 1 to {maximum} runs per key; the bound is {given}", maximum = RUN_LIMIT_MAXIMUM)]
pub struct MaxOpenRefused {
    pub given: u32,
}

impl MaxOpenRefused {
    /// The `InvalidCall` code and argument that name this refusal. Pure.
    pub const fn invalid_call(&self) -> (InvalidCallCode, CallField) {
        (InvalidCallCode::CountOutOfRange, CallField::MaxOpen)
    }
}

/// The live bound of a run limit: 1 to [`RUN_LIMIT_MAXIMUM`] runs per key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MaxOpen(u32);

impl MaxOpen {
    /// The bound `bound`.
    ///
    /// Errors: [`MaxOpenRefused`] for 0 or a bound above the maximum.
    pub fn new(bound: u32) -> Result<Self, MaxOpenRefused> {
        match (1..=RUN_LIMIT_MAXIMUM).contains(&bound) {
            true => Ok(Self(bound)),
            false => Err(MaxOpenRefused { given: bound }),
        }
    }

    /// The bound.
    pub const fn get(self) -> u32 {
        self.0
    }

    /// The bound as the stored 32-bit column holds it. The maximum is far
    /// below `i32::MAX`.
    pub const fn stored(self) -> i32 {
        self.0 as i32
    }
}

/// What a command did, as the core knows it. A client reads `applied_at`; the
/// effect tells a test and a repeat which answer it got.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandEffect {
    /// This copy of the command changed the target and recorded itself.
    Applied,
    /// A repeat found the row of its first copy: the stored answer.
    AlreadyApplied,
    /// The target was in the state that the command sets already, set by
    /// another command or by the engine. This copy wrote nothing.
    AlreadyInTargetState,
}

/// The answer of a command that did what it names: v9 `CommandApplied`.
///
/// A command whose target was in its state already commits nothing, so it
/// has no time of its own: it is a variant with no time, never a time that the
/// core makes up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandApplied {
    /// A copy of the command committed at `applied_at`. `repeat`: whether this
    /// call committed it, or a repeat found the stored answer of the first
    /// copy.
    Applied {
        applied_at: DateTime<Utc>,
        repeat: AppliedByRepeat,
    },
    /// The target was in the state that the command sets already, set by
    /// another command or by the engine. This copy wrote nothing.
    AlreadyInTargetState,
}

/// The answer of a command that always writes, also when it writes the values that
/// the target holds already: the change and the removal of a schedule. It has no
/// "already in its state" answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommandCommitted {
    /// When a copy of the command committed.
    pub applied_at: DateTime<Utc>,
    pub repeat: AppliedByRepeat,
}

/// Whether the call that answered committed the command, or found it
/// committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppliedByRepeat {
    /// This call committed the command.
    ThisCall,
    /// A repeat of the call found the stored answer of the first copy.
    FirstCopyFound,
}

impl CommandApplied {
    /// The answer of a command that this call committed at `applied_at`.
    pub const fn committed(applied_at: DateTime<Utc>) -> Self {
        Self::Applied {
            applied_at,
            repeat: AppliedByRepeat::ThisCall,
        }
    }

    /// The answer of a repeat that found the first copy, committed at
    /// `applied_at`.
    pub const fn first_copy_found(applied_at: DateTime<Utc>) -> Self {
        Self::Applied {
            applied_at,
            repeat: AppliedByRepeat::FirstCopyFound,
        }
    }

    /// The answer of a command whose target was in its state already.
    pub const fn already_in_target_state() -> Self {
        Self::AlreadyInTargetState
    }

    /// When the command committed. `None`: it committed nothing.
    pub const fn applied_at(&self) -> Option<DateTime<Utc>> {
        match self {
            Self::Applied { applied_at, .. } => Some(*applied_at),
            Self::AlreadyInTargetState => None,
        }
    }

    /// What the command did, as the core knows it.
    pub const fn effect(&self) -> CommandEffect {
        match self {
            Self::Applied {
                repeat: AppliedByRepeat::ThisCall,
                ..
            } => CommandEffect::Applied,
            Self::Applied {
                repeat: AppliedByRepeat::FirstCopyFound,
                ..
            } => CommandEffect::AlreadyApplied,
            Self::AlreadyInTargetState => CommandEffect::AlreadyInTargetState,
        }
    }

    /// The answer for `effect` of a command that committed at `applied_at`.
    /// The time is read only when the effect is a commit. Pure.
    pub const fn of_effect(effect: CommandEffect, applied_at: DateTime<Utc>) -> Self {
        match effect {
            CommandEffect::Applied => Self::committed(applied_at),
            CommandEffect::AlreadyApplied => Self::first_copy_found(applied_at),
            CommandEffect::AlreadyInTargetState => Self::already_in_target_state(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_reason_of_one_byte_and_of_the_maximum_is_valid() {
        assert!(OperatorReason::new("x".to_owned()).is_ok());
        assert!(OperatorReason::new("x".repeat(OPERATOR_REASON_MAXIMUM)).is_ok());
    }

    #[test]
    fn an_empty_reason_and_a_reason_above_the_maximum_are_refused() {
        assert_eq!(
            OperatorReason::new(String::new()),
            Err(OperatorReasonRefused::Empty)
        );
        assert_eq!(
            OperatorReason::new("x".repeat(OPERATOR_REASON_MAXIMUM + 1)),
            Err(OperatorReasonRefused::AboveMaximum {
                given: OPERATOR_REASON_MAXIMUM + 1
            })
        );
    }

    /// PostgreSQL refuses the character in each statement that stores the
    /// reason, so the call is refused before it.
    #[test]
    fn a_reason_with_the_character_nul_is_refused_with_its_own_code() {
        let refused = OperatorReason::new("import failed: \0".to_owned()).expect_err("a NUL");
        assert_eq!(
            refused,
            OperatorReasonRefused::HasNul(TextHasNul { offset: 15 })
        );
        assert_eq!(
            refused.invalid_call(),
            (InvalidCallCode::TextHasNul, CallField::Reason)
        );
    }

    #[test]
    fn a_version_is_one_to_the_signed_sixteen_bit_maximum() {
        assert!(VersionNumber::new(1).is_ok());
        assert_eq!(
            VersionNumber::new(32_767).map(VersionNumber::stored),
            Ok(32_767)
        );
        assert_eq!(
            VersionNumber::new(0),
            Err(VersionNumberRefused { given: 0 })
        );
        assert_eq!(
            VersionNumber::new(32_768),
            Err(VersionNumberRefused { given: 32_768 })
        );
    }

    #[test]
    fn a_run_limit_bound_is_one_to_the_maximum() {
        assert!(MaxOpen::new(1).is_ok());
        assert_eq!(
            MaxOpen::new(RUN_LIMIT_MAXIMUM).map(MaxOpen::get),
            Ok(RUN_LIMIT_MAXIMUM)
        );
        assert_eq!(MaxOpen::new(0), Err(MaxOpenRefused { given: 0 }));
        assert_eq!(
            MaxOpen::new(RUN_LIMIT_MAXIMUM + 1),
            Err(MaxOpenRefused {
                given: RUN_LIMIT_MAXIMUM + 1
            })
        );
    }

    #[test]
    fn an_end_window_is_above_zero_and_representable() {
        assert!(EndWindow::new(Duration::from_secs(1)).is_ok());
        assert_eq!(
            EndWindow::new(Duration::ZERO),
            Err(EndWindowRefused::NotAboveZero)
        );
        assert!(matches!(
            EndWindow::new(Duration::from_secs(u64::MAX)),
            Err(EndWindowRefused::NotRepresentable { .. })
        ));
    }

    #[test]
    fn an_end_window_with_a_part_below_one_microsecond_is_refused() {
        assert!(EndWindow::new(Duration::from_nanos(1_000)).is_ok());
        for nanos in [1_u64, 999, 1_001] {
            assert_eq!(
                EndWindow::new(Duration::from_nanos(nanos)),
                Err(EndWindowRefused::NotWholeMicroseconds {
                    window: Duration::from_nanos(nanos)
                }),
                "{nanos} ns"
            );
        }
        assert_eq!(
            EndWindowRefused::NotWholeMicroseconds {
                window: Duration::from_nanos(1)
            }
            .invalid_call(),
            (InvalidCallCode::DurationOutOfRange, CallField::Window)
        );
    }

    #[test]
    fn a_minted_command_id_is_valid_and_another_version_is_refused() {
        let minted = CommandId::mint().expect("the clock is in range");
        assert_eq!(CommandId::new(minted.uuid()), Ok(minted));
        let random = Uuid::from_u128(0x1234_5678_1234_4678_9234_5678_1234_5678);
        assert_eq!(
            CommandId::new(random),
            Err(CommandIdRefused { given: random })
        );
    }
}

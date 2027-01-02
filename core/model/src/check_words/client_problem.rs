//! The problems that only a client can find, as typed values.
//!
//! A client passes its problems to the core as [`ClientCheckProblem`]s. The
//! code is a [`ClientCheckCode`], so a client cannot pass a code of the core
//! rules or of the live check. The subject is a [`CheckSubject`], so the text
//! of a subject is the same for the three clients: the core renders it.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::catalog::CodeEnum;
use crate::check_words::declared::DeclaredNumber;
use crate::check_words::problem::{
    CheckProblem, CheckSeverity, CheckText, NoSourceCause, ProblemLocation,
};
use crate::check_words::problem_code::CheckProblemCode;

/// The check problem codes that only a client produces. The members are the
/// codes whose origin is [`perennial_core::check::CheckOrigin::Client`]; a test pins
/// the equality.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ClientCheckCode {
    NodeValueUsedOutsideInput,
    NodeOfAnotherBuilder,
    GraphBuilderReadsClock,
    GraphBuilderRaisedOnCheckInput,
    GraphCheckInputDoesNotEncode,
    NodeInputTypeMismatch,
    TypeCannotCrossWire,
    RunLimitKeyOfAnotherInput,
    RunLimitKeyFieldNotTextOrInteger,
    ScheduleInputDoesNotFit,
    EndHookInputTypeMismatch,
    ChildNestingCannotEnd,
    DurableBodyReadsClock,
    DurableBodyReadsRandomness,
    DurableBodyCallsNetwork,
    DurableBodyCallsDatabase,
    DurableBodyReadsEnvironment,
    DurableBodyReadsFile,
    DurableBodyUnorderedIteration,
    DurableBodyConcurrencyPrimitive,
    DurableBodySwallowsSuspend,
    BodySourceNotAvailable,
    BodyScanBoundReached,
    RecordFunctionCallsEngine,
    RecordFunctionDoesIo,
    BlockingDurableBodyNeedsPanicUnwind,
    PanicStrategyIsAbort,
    PatchNotDeclared,
    NewSegmentOfAnotherWorkflow,
    AppImportRaised,
    OutcomeDiscardedWithoutIgnore,
    DeclaredErrorIsFinal,
    ScheduleOptionNotForTarget,
    TextNotUtf8,
    ConfigKeyUnknown,
    RecordUnionMembersOverlap,
    UnionMembersShareJsonForm,
    WaitTargetsNotDeclared,
    ErrorDataMemberReserved,
    WaitTargetNotNamed,
    StopRequestNotRead,
    WaitMemberNameRepeated,
    WaitMemberNameNotLiteral,
    WaitMemberNameEmpty,
    WaitMemberNameNotIdentifier,
    WaitMemberCountAboveMaximum,
    WaitMemberListNotLiteral,
}

/// Why a code is not a client check code.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ClientCheckCodeRefused {
    /// The text is not a member of the closed catalog of check problem codes.
    #[error("`{text}` is not a check problem code")]
    UnknownCode { text: String },
    /// The code is a member of the catalog, and a client does not produce it.
    #[error("`{}` is a code of the core, not of a client", code.as_text())]
    ProducedByTheCore { code: CheckProblemCode },
}

impl ClientCheckCode {
    /// Every client check code, in the order of the catalog.
    pub const ALL: [ClientCheckCode; 47] = [
        ClientCheckCode::NodeValueUsedOutsideInput,
        ClientCheckCode::NodeOfAnotherBuilder,
        ClientCheckCode::GraphBuilderReadsClock,
        ClientCheckCode::GraphBuilderRaisedOnCheckInput,
        ClientCheckCode::GraphCheckInputDoesNotEncode,
        ClientCheckCode::NodeInputTypeMismatch,
        ClientCheckCode::TypeCannotCrossWire,
        ClientCheckCode::RunLimitKeyOfAnotherInput,
        ClientCheckCode::RunLimitKeyFieldNotTextOrInteger,
        ClientCheckCode::ScheduleInputDoesNotFit,
        ClientCheckCode::EndHookInputTypeMismatch,
        ClientCheckCode::ChildNestingCannotEnd,
        ClientCheckCode::DurableBodyReadsClock,
        ClientCheckCode::DurableBodyReadsRandomness,
        ClientCheckCode::DurableBodyCallsNetwork,
        ClientCheckCode::DurableBodyCallsDatabase,
        ClientCheckCode::DurableBodyReadsEnvironment,
        ClientCheckCode::DurableBodyReadsFile,
        ClientCheckCode::DurableBodyUnorderedIteration,
        ClientCheckCode::DurableBodyConcurrencyPrimitive,
        ClientCheckCode::DurableBodySwallowsSuspend,
        ClientCheckCode::BodySourceNotAvailable,
        ClientCheckCode::BodyScanBoundReached,
        ClientCheckCode::RecordFunctionCallsEngine,
        ClientCheckCode::RecordFunctionDoesIo,
        ClientCheckCode::BlockingDurableBodyNeedsPanicUnwind,
        ClientCheckCode::PanicStrategyIsAbort,
        ClientCheckCode::PatchNotDeclared,
        ClientCheckCode::NewSegmentOfAnotherWorkflow,
        ClientCheckCode::AppImportRaised,
        ClientCheckCode::OutcomeDiscardedWithoutIgnore,
        ClientCheckCode::DeclaredErrorIsFinal,
        ClientCheckCode::ScheduleOptionNotForTarget,
        ClientCheckCode::TextNotUtf8,
        ClientCheckCode::ConfigKeyUnknown,
        ClientCheckCode::RecordUnionMembersOverlap,
        ClientCheckCode::UnionMembersShareJsonForm,
        ClientCheckCode::WaitTargetsNotDeclared,
        ClientCheckCode::ErrorDataMemberReserved,
        ClientCheckCode::WaitTargetNotNamed,
        ClientCheckCode::StopRequestNotRead,
        ClientCheckCode::WaitMemberNameRepeated,
        ClientCheckCode::WaitMemberNameNotLiteral,
        ClientCheckCode::WaitMemberNameEmpty,
        ClientCheckCode::WaitMemberNameNotIdentifier,
        ClientCheckCode::WaitMemberCountAboveMaximum,
        ClientCheckCode::WaitMemberListNotLiteral,
    ];

    /// The member of the closed catalog of check problem codes. Pure.
    pub const fn code(self) -> CheckProblemCode {
        match self {
            Self::NodeValueUsedOutsideInput => CheckProblemCode::NodeValueUsedOutsideInput,
            Self::NodeOfAnotherBuilder => CheckProblemCode::NodeOfAnotherBuilder,
            Self::GraphBuilderReadsClock => CheckProblemCode::GraphBuilderReadsClock,
            Self::GraphBuilderRaisedOnCheckInput => {
                CheckProblemCode::GraphBuilderRaisedOnCheckInput
            }
            Self::GraphCheckInputDoesNotEncode => CheckProblemCode::GraphCheckInputDoesNotEncode,
            Self::NodeInputTypeMismatch => CheckProblemCode::NodeInputTypeMismatch,
            Self::TypeCannotCrossWire => CheckProblemCode::TypeCannotCrossWire,
            Self::RunLimitKeyOfAnotherInput => CheckProblemCode::RunLimitKeyOfAnotherInput,
            Self::RunLimitKeyFieldNotTextOrInteger => {
                CheckProblemCode::RunLimitKeyFieldNotTextOrInteger
            }
            Self::ScheduleInputDoesNotFit => CheckProblemCode::ScheduleInputDoesNotFit,
            Self::EndHookInputTypeMismatch => CheckProblemCode::EndHookInputTypeMismatch,
            Self::ChildNestingCannotEnd => CheckProblemCode::ChildNestingCannotEnd,
            Self::DurableBodyReadsClock => CheckProblemCode::DurableBodyReadsClock,
            Self::DurableBodyReadsRandomness => CheckProblemCode::DurableBodyReadsRandomness,
            Self::DurableBodyCallsNetwork => CheckProblemCode::DurableBodyCallsNetwork,
            Self::DurableBodyCallsDatabase => CheckProblemCode::DurableBodyCallsDatabase,
            Self::DurableBodyReadsEnvironment => CheckProblemCode::DurableBodyReadsEnvironment,
            Self::DurableBodyReadsFile => CheckProblemCode::DurableBodyReadsFile,
            Self::DurableBodyUnorderedIteration => CheckProblemCode::DurableBodyUnorderedIteration,
            Self::DurableBodyConcurrencyPrimitive => {
                CheckProblemCode::DurableBodyConcurrencyPrimitive
            }
            Self::DurableBodySwallowsSuspend => CheckProblemCode::DurableBodySwallowsSuspend,
            Self::BodySourceNotAvailable => CheckProblemCode::BodySourceNotAvailable,
            Self::BodyScanBoundReached => CheckProblemCode::BodyScanBoundReached,
            Self::RecordFunctionCallsEngine => CheckProblemCode::RecordFunctionCallsEngine,
            Self::RecordFunctionDoesIo => CheckProblemCode::RecordFunctionDoesIo,
            Self::BlockingDurableBodyNeedsPanicUnwind => {
                CheckProblemCode::BlockingDurableBodyNeedsPanicUnwind
            }
            Self::PanicStrategyIsAbort => CheckProblemCode::PanicStrategyIsAbort,
            Self::PatchNotDeclared => CheckProblemCode::PatchNotDeclared,
            Self::NewSegmentOfAnotherWorkflow => CheckProblemCode::NewSegmentOfAnotherWorkflow,
            Self::AppImportRaised => CheckProblemCode::AppImportRaised,
            Self::OutcomeDiscardedWithoutIgnore => CheckProblemCode::OutcomeDiscardedWithoutIgnore,
            Self::DeclaredErrorIsFinal => CheckProblemCode::DeclaredErrorIsFinal,
            Self::ScheduleOptionNotForTarget => CheckProblemCode::ScheduleOptionNotForTarget,
            Self::TextNotUtf8 => CheckProblemCode::TextNotUtf8,
            Self::RecordUnionMembersOverlap => CheckProblemCode::RecordUnionMembersOverlap,
            Self::UnionMembersShareJsonForm => CheckProblemCode::UnionMembersShareJsonForm,
            Self::WaitTargetsNotDeclared => CheckProblemCode::WaitTargetsNotDeclared,
            Self::ErrorDataMemberReserved => CheckProblemCode::ErrorDataMemberReserved,
            Self::WaitTargetNotNamed => CheckProblemCode::WaitTargetNotNamed,
            Self::StopRequestNotRead => CheckProblemCode::StopRequestNotRead,
            Self::WaitMemberNameRepeated => CheckProblemCode::WaitMemberNameRepeated,
            Self::WaitMemberNameNotLiteral => CheckProblemCode::WaitMemberNameNotLiteral,
            Self::WaitMemberNameEmpty => CheckProblemCode::WaitMemberNameEmpty,
            Self::WaitMemberNameNotIdentifier => CheckProblemCode::WaitMemberNameNotIdentifier,
            Self::WaitMemberCountAboveMaximum => CheckProblemCode::WaitMemberCountAboveMaximum,
            Self::WaitMemberListNotLiteral => CheckProblemCode::WaitMemberListNotLiteral,
            Self::ConfigKeyUnknown => CheckProblemCode::ConfigKeyUnknown,
        }
    }

    /// Whether a problem of this code blocks `create`. A body that the scan
    /// could not read is a finding of `check`: an app that ships without its
    /// sources still starts. A discarded outcome is a finding too: `check`
    /// names the line, and `create` does not refuse the app. A call whose
    /// target the scan cannot name beside an `other_targets`, and a body that leaves
    /// a stop request unread, are findings: the check does not prove a
    /// mistake. Pure.
    pub const fn severity(self) -> CheckSeverity {
        match self {
            ClientCheckCode::BodySourceNotAvailable
            | ClientCheckCode::BodyScanBoundReached
            | ClientCheckCode::OutcomeDiscardedWithoutIgnore
            | ClientCheckCode::WaitTargetNotNamed
            | ClientCheckCode::StopRequestNotRead => CheckSeverity::Finding,
            ClientCheckCode::NodeValueUsedOutsideInput
            | ClientCheckCode::NodeOfAnotherBuilder
            | ClientCheckCode::GraphBuilderReadsClock
            | ClientCheckCode::GraphBuilderRaisedOnCheckInput
            | ClientCheckCode::GraphCheckInputDoesNotEncode
            | ClientCheckCode::NodeInputTypeMismatch
            | ClientCheckCode::TypeCannotCrossWire
            | ClientCheckCode::RunLimitKeyOfAnotherInput
            | ClientCheckCode::RunLimitKeyFieldNotTextOrInteger
            | ClientCheckCode::ScheduleInputDoesNotFit
            | ClientCheckCode::EndHookInputTypeMismatch
            | ClientCheckCode::ChildNestingCannotEnd
            | ClientCheckCode::DurableBodyReadsClock
            | ClientCheckCode::DurableBodyReadsRandomness
            | ClientCheckCode::DurableBodyCallsNetwork
            | ClientCheckCode::DurableBodyCallsDatabase
            | ClientCheckCode::DurableBodyReadsEnvironment
            | ClientCheckCode::DurableBodyReadsFile
            | ClientCheckCode::DurableBodyUnorderedIteration
            | ClientCheckCode::WaitMemberNameRepeated
            | ClientCheckCode::WaitMemberNameNotLiteral
            | ClientCheckCode::WaitMemberNameEmpty
            | ClientCheckCode::WaitMemberNameNotIdentifier
            | ClientCheckCode::WaitMemberCountAboveMaximum
            | ClientCheckCode::WaitMemberListNotLiteral
            | ClientCheckCode::DurableBodyConcurrencyPrimitive
            | ClientCheckCode::DurableBodySwallowsSuspend
            | ClientCheckCode::RecordFunctionCallsEngine
            | ClientCheckCode::RecordFunctionDoesIo
            | ClientCheckCode::BlockingDurableBodyNeedsPanicUnwind
            | ClientCheckCode::PanicStrategyIsAbort
            | ClientCheckCode::PatchNotDeclared
            | ClientCheckCode::NewSegmentOfAnotherWorkflow
            | ClientCheckCode::AppImportRaised
            | ClientCheckCode::DeclaredErrorIsFinal
            | ClientCheckCode::ScheduleOptionNotForTarget
            | ClientCheckCode::TextNotUtf8
            | ClientCheckCode::RecordUnionMembersOverlap
            | ClientCheckCode::UnionMembersShareJsonForm
            | ClientCheckCode::WaitTargetsNotDeclared
            | ClientCheckCode::ErrorDataMemberReserved
            | ClientCheckCode::ConfigKeyUnknown => CheckSeverity::Problem,
        }
    }

    /// The client check code that has `text` as its wire text.
    ///
    /// Errors: [`ClientCheckCodeRefused`] when `text` is not a check problem
    /// code, or is a code that a client does not produce. Pure.
    pub fn from_wire_text(text: &str) -> Result<ClientCheckCode, ClientCheckCodeRefused> {
        let code = CheckProblemCode::VARIANTS
            .iter()
            .copied()
            .find(|code| code.as_text() == text)
            .ok_or_else(|| ClientCheckCodeRefused::UnknownCode {
                text: text.to_owned(),
            })?;
        ClientCheckCode::ALL
            .iter()
            .copied()
            .find(|client_code| client_code.code() == code)
            .ok_or(ClientCheckCodeRefused::ProducedByTheCore { code })
    }
}

/// What a client problem is about. The core renders the one subject text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckSubject {
    /// A task, by its name.
    Task { name: String },
    /// A version of a workflow, with the version as the client declares it.
    WorkflowVersion {
        name: String,
        version: DeclaredNumber,
    },
    /// One check input of the graph builder of a workflow version, by its
    /// position in the list of check inputs.
    CheckInput {
        name: String,
        version: DeclaredNumber,
        index: u16,
    },
    /// A code schedule, by its name.
    Schedule { name: String },
    /// The module that holds the app, by its name.
    AppModule { name: String },
    /// The program that the check runs in, as a whole.
    Program,
}

impl CheckSubject {
    /// The text of the subject: the same for every client. Pure.
    pub fn rendered(&self) -> String {
        match self {
            CheckSubject::Task { name } => format!("task {name}"),
            CheckSubject::WorkflowVersion { name, version } => {
                format!("workflow {name} version {version}")
            }
            CheckSubject::CheckInput {
                name,
                version,
                index,
            } => format!("workflow {name} version {version} check input {index}"),
            CheckSubject::Schedule { name } => format!("schedule {name}"),
            CheckSubject::AppModule { name } => format!("app module {name}"),
            CheckSubject::Program => "program".to_owned(),
        }
    }
}

/// A problem that a client found, with a typed code and a typed subject.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientCheckProblem {
    pub code: ClientCheckCode,
    pub subject: CheckSubject,
    /// What the client found: the language construct and its source position.
    /// The parity tests do not compare it.
    pub detail: CheckText,
    /// Where the problem is in the user's source, or why the client could not
    /// read the site.
    pub location: ProblemLocation,
}

impl ClientCheckProblem {
    /// The problem `code` about `subject`, with its `detail` and a location
    /// the client did not capture. Pure.
    pub fn new(code: ClientCheckCode, subject: CheckSubject, detail: &str) -> Self {
        Self {
            code,
            subject,
            detail: CheckText::new(detail),
            location: ProblemLocation::NoSource(NoSourceCause::NotCaptured),
        }
    }

    /// The problem `code` about `subject`, with its `detail` and `location`.
    /// Pure.
    pub fn located(
        code: ClientCheckCode,
        subject: CheckSubject,
        detail: &str,
        location: ProblemLocation,
    ) -> Self {
        Self {
            code,
            subject,
            detail: CheckText::new(detail),
            location,
        }
    }

    /// The same problem with `location`. Pure.
    pub fn with_location(mut self, location: ProblemLocation) -> Self {
        self.location = location;
        self
    }

    /// The problem as the check lists it. Its severity is the severity of its
    /// code. Pure.
    pub fn listed(&self) -> CheckProblem {
        CheckProblem::new(
            self.code.code(),
            self.code.severity(),
            &self.subject.rendered(),
            self.detail.as_str(),
            self.location.clone(),
        )
    }
}

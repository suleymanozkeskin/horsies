//! The arguments of the reads and the waits on the wire: the bound of a wait,
//! a page, a step address, the definition of a step, a sent signal, a change
//! token, a page cursor and an output position.
//!
//! Each reads into the final typed value of its operation at this boundary.
//! The two opaque texts (a change token, a page cursor) cross in their text
//! form; a text that does not read is the `InvalidCall` code of its text form
//! error, on the argument `after`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use serde_json::{json, Value};
use uuid::Uuid;

use crate::broker::repeat::{ChangeTokenText, PageCursorText, TextFormError, TextFormKind};
use crate::broker::workflow_reads::{StepSelector, WorkflowRunLocation};
use crate::broker::workflow_waits::{ChangeAfter, ChangeToken};
use crate::catalog::InvalidCallCode;
use crate::core::defaults::PAGE_MAXIMUM;
use crate::operations::reads::{OutputPosition, OutputStart, PageAsked};
use crate::operations::wire::read::{read_member, ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::scalars::{
    Int, IntegerOutsideRange, LengthRefused, Span, Text, TextAboveBound,
};
use crate::operations::wire::shape::{
    Presence, WireField, WireShape, WireType, WireVariant, JSON_INTEGER_MAXIMUM,
};
use crate::operations::wire::write::{RecordOut, WireOut, WriteWire};
use crate::refusal::{
    CallField, ContractDefect, CoreComponent, DefectCause, DefectSubject, HorsiesDefect, NameKind,
    NamedTarget, RegisteredName,
};
use crate::wire_request;
use crate::workflow_engine::graph_runtime::GRAPH_NODE_ID_MAX_BYTES;
use crate::workflow_engine::signals::SentSignalRef;

use super::codes::{StoredInteger, StoredSmallint};

/// The most microseconds of a wait. v9 states no maximum of `max_wait` (above
/// 0, no maximum); the bound is the widest JSON integer, about 285 years.
pub const WAIT_MICROS_MAXIMUM: i64 = JSON_INTEGER_MAXIMUM;

/// The bound of a wait: above zero, at most [`WAIT_MICROS_MAXIMUM`]
/// microseconds. Zero is refused, with `DurationOutOfRange`, so the connect
/// of a wait never runs with a bound of zero. Only [`MaxWait::new`] and the
/// reader of the wire make one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MaxWait(pub(crate) Duration);

/// Why a length of time is not the bound of a wait. The reader of the wire
/// refuses it with `DURATION_OUT_OF_RANGE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum MaxWaitRefused {
    /// The bound is zero.
    #[error("max_wait must be above 0")]
    NotAboveZero,
    /// The bound is above [`WAIT_MICROS_MAXIMUM`] microseconds, or has a part
    /// below one microsecond.
    #[error(transparent)]
    Length(LengthRefused),
}

impl MaxWaitRefused {
    /// The `InvalidCall` code of the refusal.
    pub const fn invalid_call(&self) -> InvalidCallCode {
        InvalidCallCode::DurationOutOfRange
    }
}

impl MaxWait {
    /// The bound `wait`.
    ///
    /// Errors: [`MaxWaitRefused`] for zero and for a bound above
    /// [`WAIT_MICROS_MAXIMUM`] microseconds.
    pub fn new(wait: Duration) -> Result<Self, MaxWaitRefused> {
        let span = Span::<WAIT_MICROS_MAXIMUM>::new(wait).map_err(MaxWaitRefused::Length)?;
        match span.get().is_zero() {
            true => Err(MaxWaitRefused::NotAboveZero),
            false => Ok(Self(wait)),
        }
    }

    /// The bound.
    pub const fn get(self) -> Duration {
        self.0
    }
}

impl WireShape for MaxWait {
    const SHAPE: WireType = WireType::Micros {
        min: 1,
        max: WAIT_MICROS_MAXIMUM,
    };
}

impl ReadWire for MaxWait {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let length = Span::<WAIT_MICROS_MAXIMUM>::read(from)?;
        Self::new(length.get())
            .map_err(|refused| from.refuse(refused.invalid_call(), refused.to_string()))
    }
}

impl WriteWire for MaxWait {
    fn write(&self, _out: &mut WireOut) -> Value {
        json!(i64::try_from(self.0.as_micros()).unwrap_or(i64::MAX))
    }
}

impl From<MaxWait> for Duration {
    fn from(wait: MaxWait) -> Self {
        wait.0
    }
}

/// The chunk number of an output position: 0 (before the first chunk) to the
/// largest stored chunk number.
type OutputPositionNumber = Int<0, { i32::MAX as i64 }>;

/// The attempt of an output position: 1 to the largest stored attempt.
type OutputPositionAttempt = Int<1, { i16::MAX as i64 }>;

/// Where an output wait starts on the wire: no position (the first chunk of
/// the newest attempt), or a record `{attempt, number}`. A number below 0 or
/// past the stored chunk numbers, and an attempt outside 1 to 32,767, are
/// refused with `CountOutOfRange`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputStartWire(pub(crate) OutputStart);

impl OutputStartWire {
    /// The start at the first chunk of the newest attempt.
    pub const fn beginning() -> Self {
        Self(OutputStart::Beginning)
    }

    /// The start after chunk `number` of attempt `attempt`.
    ///
    /// Errors: [`IntegerOutsideRange`] for an attempt below 1 or a number below
    /// 0. Pure.
    pub fn after(attempt: i16, number: i32) -> Result<Self, IntegerOutsideRange> {
        OutputPositionAttempt::new(i64::from(attempt))?;
        OutputPositionNumber::new(i64::from(number))?;
        Ok(Self(OutputStart::After(OutputPosition { attempt, number })))
    }
}

impl WireShape for OutputStartWire {
    const SHAPE: WireType = WireType::Optional(&WireType::Record(&[
        WireField {
            name: "attempt",
            ty: <OutputPositionAttempt as WireShape>::SHAPE,
            presence: Presence::Required,
        },
        WireField {
            name: "number",
            ty: <OutputPositionNumber as WireShape>::SHAPE,
            presence: Presence::Required,
        },
    ]));
    const PRESENCE: Presence = Presence::Optional;
}

impl ReadWire for OutputStartWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        match from.is_null() {
            true => Ok(Self(OutputStart::Beginning)),
            false => {
                from.only_members(&["attempt", "number"])?;
                let Int(attempt) =
                    read_member::<OutputPositionAttempt>(from, "attempt", CallField::After)?;
                let Int(number) =
                    read_member::<OutputPositionNumber>(from, "number", CallField::After)?;
                match (i16::try_from(attempt), i32::try_from(number)) {
                    (Ok(attempt), Ok(number)) => {
                        Ok(Self(OutputStart::After(OutputPosition { attempt, number })))
                    }
                    (Err(_), _) | (_, Err(_)) => {
                        Err(from.shape(ShapeCause::IntegerOutsideWireRange))
                    }
                }
            }
        }
    }

    fn read_absent() -> Option<Self> {
        Some(Self(OutputStart::Beginning))
    }
}

impl WriteWire for OutputStartWire {
    fn write(&self, out: &mut WireOut) -> Value {
        match self.0 {
            OutputStart::Beginning => Value::Null,
            OutputStart::After(position) => RecordOut::new(out)
                .member(
                    "attempt",
                    &Int::<1, { i16::MAX as i64 }>(i64::from(position.attempt)),
                )
                .member(
                    "number",
                    &Int::<0, { i32::MAX as i64 }>(i64::from(position.number)),
                )
                .finish(),
        }
    }
}

impl From<OutputStart> for OutputStartWire {
    /// The wire form of a start that the core holds. A client makes one with
    /// [`OutputStartWire::beginning`] or [`OutputStartWire::after`].
    fn from(start: OutputStart) -> Self {
        Self(start)
    }
}

impl From<OutputStartWire> for OutputStart {
    fn from(start: OutputStartWire) -> Self {
        start.0
    }
}

/// Raises the defect of an answer that the wire cannot write: an opaque text
/// that the core made and cannot encode.
fn raise_unwritable() -> ! {
    HorsiesDefect {
        subject: DefectSubject::Component(CoreComponent::Dispatch),
        cause: DefectCause::ContractBroken {
            what: ContractDefect::WireAnswerNotWritable,
        },
    }
    .raise()
}

/// The value refusal of a text that does not read as its text form.
fn text_form_refused(from: &Reader<'_>, error: &TextFormError) -> ReadFailure {
    from.refuse(error.invalid_call_code(), error.to_string())
}

/// A change token on the wire: its opaque text form (`ct_...`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChangeTokenWire(pub ChangeToken);

impl WireShape for ChangeTokenWire {
    const SHAPE: WireType = WireType::Text {
        max_bytes: TextFormKind::ChangeToken.max_bytes(),
    };
}

impl ReadWire for ChangeTokenWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = ChangeTokenText::parse(from.text()?)
            .map_err(|error| text_form_refused(from, &error))?;
        ChangeToken::from_bytes(&text.0)
            .map(Self)
            .map_err(|error| from.refuse(InvalidCallCode::TextFormMalformed, error.to_string()))
    }
}

impl WriteWire for ChangeTokenWire {
    fn write(&self, _out: &mut WireOut) -> Value {
        match ChangeTokenText(self.0.to_bytes().to_vec()).to_text() {
            Ok(text) => Value::String(text),
            Err(_) => raise_unwritable(),
        }
    }
}

impl From<ChangeTokenWire> for ChangeToken {
    fn from(token: ChangeTokenWire) -> Self {
        token.0
    }
}

impl From<ChangeToken> for ChangeTokenWire {
    fn from(token: ChangeToken) -> Self {
        Self(token)
    }
}

impl From<ChangeAfter> for Option<ChangeTokenWire> {
    fn from(after: ChangeAfter) -> Self {
        match after {
            ChangeAfter::Token(token) => Some(ChangeTokenWire(token)),
            ChangeAfter::NotSeenYet => None,
        }
    }
}

impl From<Option<ChangeTokenWire>> for ChangeAfter {
    fn from(token: Option<ChangeTokenWire>) -> Self {
        match token {
            Some(token) => ChangeAfter::Token(token.0),
            None => ChangeAfter::NotSeenYet,
        }
    }
}

/// A page cursor on the wire: its opaque text form (`pc_...`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageCursorWire(pub PageCursorText);

impl WireShape for PageCursorWire {
    const SHAPE: WireType = WireType::Text {
        max_bytes: TextFormKind::PageCursor.max_bytes(),
    };
}

impl ReadWire for PageCursorWire {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        PageCursorText::parse(from.text()?)
            .map(Self)
            .map_err(|error| text_form_refused(from, &error))
    }
}

impl WriteWire for PageCursorWire {
    fn write(&self, _out: &mut WireOut) -> Value {
        match self.0.to_text() {
            Ok(text) => Value::String(text),
            Err(_) => raise_unwritable(),
        }
    }
}

/// The number of items of a page: 1 to `PAGE_MAXIMUM`. Another number is
/// refused with `CountOutOfRange`. Only [`PageSize::new`] and the reader of
/// the wire make one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageSize(pub(crate) usize);

impl PageSize {
    /// The page size `size`.
    ///
    /// Errors: [`IntegerOutsideRange`] for a size outside 1 to
    /// `PAGE_MAXIMUM`.
    pub fn new(size: usize) -> Result<Self, IntegerOutsideRange> {
        PageSizeNumber::new(i64::try_from(size).unwrap_or(i64::MAX)).map(|_| Self(size))
    }

    /// The number of items.
    pub const fn get(self) -> usize {
        self.0
    }
}

/// The range of a page size on the wire.
type PageSizeNumber = Int<1, { PAGE_MAXIMUM as i64 }>;

impl WireShape for PageSize {
    const SHAPE: WireType = <PageSizeNumber as WireShape>::SHAPE;
}

impl ReadWire for PageSize {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let size = PageSizeNumber::read(from)?;
        usize::try_from(size.get())
            .map(Self)
            .map_err(|_| from.shape(ShapeCause::IntegerOutsideWireRange))
    }
}

/// The page that a list read asks for: its size, and the cursor of the page
/// before it (none: the first page).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageArguments {
    pub size: PageSize,
    pub after: Option<PageCursorWire>,
}

wire_request!(PageArguments {
    size: PageSize => CallField::PageSize,
    after: Option<PageCursorWire> => CallField::After,
});

impl From<PageArguments> for PageAsked {
    fn from(page: PageArguments) -> Self {
        PageAsked {
            size: page.size,
            after: page.after.map(|cursor| cursor.0),
        }
    }
}

impl WriteWire for PageSize {
    fn write(&self, out: &mut WireOut) -> Value {
        match i64::try_from(self.0) {
            Ok(size) => Int::<1, { PAGE_MAXIMUM as i64 }>(size).write(out),
            Err(_) => raise_unwritable(),
        }
    }
}

impl From<PageAsked> for PageArguments {
    fn from(page: PageAsked) -> Self {
        PageArguments {
            size: page.size,
            after: page.after.map(PageCursorWire),
        }
    }
}

/// The tag of a step address that names a graph node.
const STEP_NODE: &str = "node";
/// The tag of a step address that names a step number.
const STEP_NUMBER: &str = "number";

/// A graph node id on the wire.
type NodeIdText = Text<GRAPH_NODE_ID_MAX_BYTES>;

/// The step that a read names: a graph node id of at most
/// `GRAPH_NODE_ID_MAX_BYTES` bytes, or the step number that the run stores
/// (`StepSelector`). Only [`StepAddress::node`], [`StepAddress::number`] and
/// the reader of the wire make one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepAddress(pub(crate) StepSelector);

impl StepAddress {
    /// The step of the graph node `node`.
    ///
    /// Errors: [`TextAboveBound`] for a node id above
    /// `GRAPH_NODE_ID_MAX_BYTES` bytes.
    pub fn node(node: String) -> Result<Self, TextAboveBound> {
        NodeIdText::new(node).map(|node| Self(StepSelector::ByNodeId(node.into())))
    }

    /// The step of the stored step number `number`.
    pub const fn number(number: i32) -> Self {
        Self(StepSelector::BySeq(number))
    }

    /// The step, as the reads of the core select it.
    pub fn selector(&self) -> &StepSelector {
        &self.0
    }
}

impl WireShape for StepAddress {
    const SHAPE: WireType = WireType::Tagged {
        tag: "kind",
        variants: &[
            WireVariant {
                tag: STEP_NODE,
                fields: &[WireField {
                    name: STEP_NODE,
                    ty: <NodeIdText as WireShape>::SHAPE,
                    presence: Presence::Required,
                }],
            },
            WireVariant {
                tag: STEP_NUMBER,
                fields: &[WireField {
                    name: STEP_NUMBER,
                    ty: <StoredInteger as WireShape>::SHAPE,
                    presence: Presence::Required,
                }],
            },
        ],
    };
}

impl ReadWire for StepAddress {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let kind = from.member("kind")?;
        match kind.text()? {
            STEP_NODE => {
                from.only_members(&["kind", STEP_NODE])?;
                let node = read_member::<NodeIdText>(from, STEP_NODE, CallField::Step)?;
                Ok(Self(StepSelector::ByNodeId(node.into())))
            }
            STEP_NUMBER => {
                from.only_members(&["kind", STEP_NUMBER])?;
                let number = read_member::<StoredInteger>(from, STEP_NUMBER, CallField::Step)?;
                i32::try_from(number.get())
                    .map(|number| Self(StepSelector::BySeq(number)))
                    .map_err(|_| from.shape(ShapeCause::IntegerOutsideWireRange))
            }
            _ => Err(kind.shape(ShapeCause::VariantUnknown)),
        }
    }
}

impl WriteWire for StepAddress {
    fn write(&self, out: &mut WireOut) -> Value {
        let mut object = serde_json::Map::new();
        match &self.0 {
            StepSelector::ByNodeId(node) => {
                object.insert("kind".to_owned(), Value::String(STEP_NODE.to_owned()));
                object.insert(STEP_NODE.to_owned(), Value::String(node.clone()));
            }
            StepSelector::BySeq(number) => {
                object.insert("kind".to_owned(), Value::String(STEP_NUMBER.to_owned()));
                object.insert(
                    STEP_NUMBER.to_owned(),
                    Int::<{ i32::MIN as i64 }, { i32::MAX as i64 }>(i64::from(*number)).write(out),
                );
            }
        }
        Value::Object(object)
    }
}

impl From<StepAddress> for StepSelector {
    fn from(address: StepAddress) -> Self {
        address.0
    }
}

/// The kind of the definition of a task step.
const DEFINITION_TASK: &str = "task";
/// The kind of the definition of a child workflow step.
const DEFINITION_WORKFLOW: &str = "workflow";

/// The definition that a step read expects of its step: a task (or a
/// database step task) or a workflow, by name. Only
/// [`StepDefinition::task`], [`StepDefinition::workflow`] and the reader of
/// the wire make one, so it never names a definition of another kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StepDefinition(pub(crate) NamedTarget);

impl StepDefinition {
    /// A step of the task (or database step task) `name`.
    pub fn task(name: RegisteredName) -> Self {
        Self(NamedTarget {
            kind: NameKind::Task,
            name,
        })
    }

    /// A step of the workflow `name`.
    pub fn workflow(name: RegisteredName) -> Self {
        Self(NamedTarget {
            kind: NameKind::Workflow,
            name,
        })
    }

    /// The definition, as a named target.
    pub fn target(&self) -> &NamedTarget {
        &self.0
    }
}

impl WireShape for StepDefinition {
    const SHAPE: WireType = WireType::Record(&[
        WireField {
            name: "kind",
            ty: WireType::Choice(&[DEFINITION_TASK, DEFINITION_WORKFLOW]),
            presence: Presence::Required,
        },
        WireField {
            name: "name",
            ty: <RegisteredName as WireShape>::SHAPE,
            presence: Presence::Required,
        },
    ]);
}

impl ReadWire for StepDefinition {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        from.only_members(&["kind", "name"])?;
        let kind_member = from.member("kind")?;
        let kind = match kind_member.text()? {
            DEFINITION_TASK => NameKind::Task,
            DEFINITION_WORKFLOW => NameKind::Workflow,
            _ => return Err(kind_member.shape(ShapeCause::VariantUnknown)),
        };
        let name = read_member::<RegisteredName>(from, "name", CallField::Step)?;
        Ok(Self(NamedTarget { kind, name }))
    }
}

impl WriteWire for StepDefinition {
    fn write(&self, out: &mut WireOut) -> Value {
        let kind = match self.0.kind {
            NameKind::Task => DEFINITION_TASK,
            NameKind::Workflow => DEFINITION_WORKFLOW,
            NameKind::Schedule | NameKind::Queue | NameKind::RunLimit => raise_unwritable(),
        };
        let mut object = serde_json::Map::new();
        object.insert("kind".to_owned(), Value::String(kind.to_owned()));
        object.insert("name".to_owned(), self.0.name.write(out));
        Value::Object(object)
    }
}

impl From<StepDefinition> for NamedTarget {
    fn from(definition: StepDefinition) -> Self {
        definition.0
    }
}

/// The retention class of a run, as the run stores it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionClassNumber(pub i16);

impl WireShape for RetentionClassNumber {
    const SHAPE: WireType = <StoredSmallint as WireShape>::SHAPE;
}

impl ReadWire for RetentionClassNumber {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let class = StoredSmallint::read(from)?;
        i16::try_from(class.get())
            .map(Self)
            .map_err(|_| from.shape(ShapeCause::IntegerOutsideWireRange))
    }
}

impl WriteWire for RetentionClassNumber {
    fn write(&self, out: &mut WireOut) -> Value {
        Int::<{ i16::MIN as i64 }, { i16::MAX as i64 }>(i64::from(self.0)).write(out)
    }
}

/// The workflow run that got a signal: its id and the retention class that
/// names its leaves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReceiverArguments {
    pub workflow_run_id: Uuid,
    pub retention_class_id: RetentionClassNumber,
}

wire_request!(ReceiverArguments {
    workflow_run_id: Uuid => CallField::Sent,
    retention_class_id: RetentionClassNumber => CallField::Sent,
});

/// A sent signal that a reply wait names: the receiver and the dedup digest
/// of the signal (`SentSignalRef`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SentSignalArguments {
    pub receiver: ReceiverArguments,
    pub dedup_digest: Uuid,
}

wire_request!(SentSignalArguments {
    receiver: ReceiverArguments => CallField::Sent,
    dedup_digest: Uuid => CallField::Sent,
});

impl From<SentSignalArguments> for SentSignalRef {
    fn from(sent: SentSignalArguments) -> Self {
        SentSignalRef {
            receiver: WorkflowRunLocation {
                workflow_run_id: sent.receiver.workflow_run_id,
                retention_class_id: sent.receiver.retention_class_id.0,
            },
            dedup_digest: sent.dedup_digest,
        }
    }
}

impl From<SentSignalRef> for SentSignalArguments {
    fn from(sent: SentSignalRef) -> Self {
        SentSignalArguments {
            receiver: ReceiverArguments {
                workflow_run_id: sent.receiver.workflow_run_id,
                retention_class_id: RetentionClassNumber(sent.receiver.retention_class_id),
            },
            dedup_digest: sent.dedup_digest,
        }
    }
}

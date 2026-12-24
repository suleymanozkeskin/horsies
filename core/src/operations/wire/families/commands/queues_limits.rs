//! The queue and run limit operations on the wire: v9 `queues.state`,
//! `queues.pause`, `queues.resume`, `limits.set_max_open`, `limits.state` and
//! `limits.list_runs`.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::{DateTime, Utc};
use serde_json::Value;
use uuid::Uuid;

use super::values::{
    build_refused, named, new_command_id, refused_as, tag_of, tagged_object, NameArgs,
    NamedCommandArgs, TAG,
};
use crate::broker::ops::limits::{
    LimitKeyFilter, LimitKeyValue, LimitRole, LimitRunsCursor, LimitRunsRequest,
    LimitRunsRequestError, LimitStanding,
};
use crate::broker::registries::RunLimitWhenFull;
use crate::broker::repeat::FeedPositionText;
use crate::catalog::InvalidCallCode;
use crate::core::defaults::{PAGE_MAXIMUM, TEXT_FORM_MAX_PAGE_CURSOR};
use crate::operations::commands::support::page_field;
use crate::operations::commands::types::{CommandEffect, MaxOpen, OperatorReason};
use crate::operations::commands::{
    ListLimitRuns, MaxOpenChanged, PauseQueue, QueueClaiming, QueueState, ReadLimitState,
    ReadQueueState, ResumeQueue, RunLimitState, SetMaxOpen,
};
use crate::operations::ops::public_runs::{
    PublicLimitRunsPage, PublicLimitedRun, PublicRunSummary,
};
use crate::operations::wire::families::reads::PageSize;
use crate::operations::wire::operation::{
    built, BuildContext, BuildFuture, ReachedFrom, WireCallKind, WireOperation,
};
use crate::operations::wire::read::{read_member, ReadFailure, ReadWire, Reader, ShapeCause};
use crate::operations::wire::scalars::{Decimal, Items, Text, UserJson};
use crate::operations::wire::shape::{Presence, WireField, WireShape, WireType, WireVariant};
use crate::operations::wire::shared::{count_of_text, count_text, cursor_text, INT8_MAXIMUM};
use crate::operations::wire::write::{WireOut, WriteWire};
use crate::refusal::{
    CallField, Failure, NameKind, RefusalKind, RegisteredName, RunId, SubjectTarget,
};
use crate::{wire_answer_rw, wire_choice, wire_request, wire_union_rw};

impl WireOperation for ReadQueueState {
    const NAME: &'static str = "read_queue_state";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = NameArgs;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::named(NameKind::Queue, &request.name)
    }

    fn build<'a>(request: NameArgs, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(ReadQueueState {
            queue: request.name,
        })
    }
}

/// States a command on one queue: `pause`, `resume`.
macro_rules! queue_command {
    ($op:ident, $name:literal) => {
        impl WireOperation for $op {
            const NAME: &'static str = $name;
            const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
            type Request = NamedCommandArgs;
            const KIND: WireCallKind = WireCallKind::Write;

            fn target_of(request: &Self::Request) -> SubjectTarget {
                SubjectTarget::named(NameKind::Queue, &request.name)
            }

            fn build<'a>(
                request: NamedCommandArgs,
                context: &'a BuildContext<'a>,
            ) -> BuildFuture<'a, Self> {
                Box::pin(async move {
                    let subject = named(NameKind::Queue, &request.name);
                    let command_id = new_command_id::<Self>(&subject, context).await?;
                    Ok($op {
                        queue: request.name,
                        command_id,
                        reason: request.reason,
                    })
                })
            }
        }
    };
}

queue_command!(PauseQueue, "pause_queue");
queue_command!(ResumeQueue, "resume_queue");

wire_union_rw!(QueueClaiming, "code", {
    QueueClaiming::Claiming => "CLAIMING" {} => QueueClaiming::Claiming,
    QueueClaiming::Paused { paused_at } => "PAUSED" { paused_at: DateTime<Utc> = *paused_at } => QueueClaiming::Paused { paused_at },
});

wire_answer_rw!(QueueState {
    state: QueueClaiming = |answer| answer.claiming,
    waiting: Decimal<0, INT8_MAXIMUM> = |answer| count_text(answer.waiting),
    claimed: Decimal<0, INT8_MAXIMUM> = |answer| count_text(answer.claimed),
} reads QueueState { claiming: state, waiting: count_of_text(waiting), claimed: count_of_text(claimed) });

/// The arguments of `set_max_open`.
pub struct SetMaxOpenArgs {
    pub name: RegisteredName,
    pub max_open: MaxOpen,
    pub reason: OperatorReason,
}

wire_request!(SetMaxOpenArgs {
    name: RegisteredName => CallField::Name,
    max_open: MaxOpen => CallField::MaxOpen,
    reason: OperatorReason => CallField::Reason,
});

impl WireOperation for SetMaxOpen {
    const NAME: &'static str = "set_max_open";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = SetMaxOpenArgs;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::named(NameKind::RunLimit, &request.name)
    }

    fn build<'a>(request: SetMaxOpenArgs, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let subject = named(NameKind::RunLimit, &request.name);
            let command_id = new_command_id::<Self>(&subject, context).await?;
            Ok(SetMaxOpen {
                limit: request.name,
                max_open: request.max_open,
                command_id,
                reason: request.reason,
            })
        })
    }
}

wire_answer_rw!(MaxOpenChanged {
    max_open: MaxOpen = |answer| answer.max_open,
    holders_above: Decimal<0, INT8_MAXIMUM> = |answer| count_text(u64::from(answer.holders_above)),
    effect: CommandEffect = |answer| answer.effect,
} reads MaxOpenChanged {
    max_open,
    holders_above: holders_above_of(holders_above),
    effect,
});

/// The count of holders above the bound that a wire count holds. The core
/// wrote it from a `u32`, so a count above 32 bits is a defect of the reply.
fn holders_above_of(count: Decimal<0, INT8_MAXIMUM>) -> u32 {
    match u32::try_from(count.0) {
        Ok(holders) => holders,
        Err(_) => crate::operations::wire::families::sends::answers::raise_unreadable(),
    }
}

impl WireOperation for ReadLimitState {
    const NAME: &'static str = "read_limit_state";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = NameArgs;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::named(NameKind::RunLimit, &request.name)
    }

    fn build<'a>(request: NameArgs, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(ReadLimitState {
            limit: request.name,
        })
    }
}

wire_choice!(RunLimitWhenFull {
    RunLimitWhenFull::Wait => "WAIT",
    RunLimitWhenFull::Refuse => "REFUSE",
});

wire_answer_rw!(RunLimitState {
    max_open: MaxOpen = |answer| answer.max_open,
    initial_max_open: MaxOpen = |answer| answer.initial_max_open,
    when_full: RunLimitWhenFull = |answer| answer.when_full,
} reads RunLimitState { max_open, initial_max_open, when_full });

wire_choice!(LimitRole {
    LimitRole::HoldsPlace => "HOLDS_PLACE",
    LimitRole::WaitsForPlace => "WAITS_FOR_PLACE",
});

/// Which keys of a run limit a list reads (v9 `key`): every key, the value
/// of the input field that keys the limit (a user value in a slot: a JSON
/// text or integer), the runs of one creating run, or the runs created
/// outside any run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LimitKeyArgs {
    EveryKey,
    InputValue(LimitKeyValue),
    /// The run that created the limited runs, of either kind.
    CreatingRun(RunId),
    CreatedByNoRun,
}

impl LimitKeyArgs {
    /// The filter that the page request takes.
    fn filter(self) -> LimitKeyFilter {
        match self {
            Self::EveryKey => LimitKeyFilter::EveryKey,
            Self::InputValue(value) => LimitKeyFilter::InputValue(value),
            Self::CreatingRun(run) => LimitKeyFilter::CreatingRun(run_uuid(run)),
            Self::CreatedByNoRun => LimitKeyFilter::CreatedByNoRun,
        }
    }
}

impl WireShape for LimitKeyArgs {
    const SHAPE: WireType = WireType::Tagged {
        tag: TAG,
        variants: &[
            WireVariant {
                tag: "every_key",
                fields: &[],
            },
            WireVariant {
                tag: "input_value",
                fields: &[WireField {
                    name: "value",
                    ty: <UserJson as WireShape>::SHAPE,
                    presence: Presence::Required,
                }],
            },
            WireVariant {
                tag: "creating_run",
                fields: &[WireField {
                    name: "run",
                    ty: <RunId as WireShape>::SHAPE,
                    presence: Presence::Required,
                }],
            },
            WireVariant {
                tag: "created_by_no_run",
                fields: &[],
            },
        ],
    };
}

/// A JSON limit key decoded directly from its bytes without `serde_json::Value`.
enum DecodedLimitKey {
    Text(String),
    Int(i64),
    NumberOutOfRange,
    Other,
}

struct LimitKeyVisitor;

impl<'de> serde::de::Visitor<'de> for LimitKeyVisitor {
    type Value = DecodedLimitKey;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a JSON text or 64-bit integer limit key")
    }

    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
        Ok(DecodedLimitKey::Text(value.to_owned()))
    }

    fn visit_string<E: serde::de::Error>(self, value: String) -> Result<Self::Value, E> {
        Ok(DecodedLimitKey::Text(value))
    }

    fn visit_i64<E: serde::de::Error>(self, value: i64) -> Result<Self::Value, E> {
        Ok(DecodedLimitKey::Int(value))
    }

    fn visit_u64<E: serde::de::Error>(self, value: u64) -> Result<Self::Value, E> {
        Ok(match i64::try_from(value) {
            Ok(int) => DecodedLimitKey::Int(int),
            Err(_) => DecodedLimitKey::NumberOutOfRange,
        })
    }

    fn visit_f64<E: serde::de::Error>(self, _value: f64) -> Result<Self::Value, E> {
        Ok(DecodedLimitKey::NumberOutOfRange)
    }

    fn visit_bool<E: serde::de::Error>(self, _value: bool) -> Result<Self::Value, E> {
        Ok(DecodedLimitKey::Other)
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(DecodedLimitKey::Other)
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
        Ok(DecodedLimitKey::Other)
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        while map
            .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
            .is_some()
        {}
        Ok(DecodedLimitKey::Other)
    }
}

impl<'de> serde::Deserialize<'de> for DecodedLimitKey {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(LimitKeyVisitor)
    }
}

/// The key value of the user value `bytes`: a JSON text or an integer of 64 bits.
///
/// Errors: `INPUT_REFUSED` for invalid JSON or another JSON value;
/// `COUNT_OUT_OF_RANGE` for a number outside 64-bit signed integers.
fn key_value_of(from: &Reader<'_>, bytes: &[u8]) -> Result<LimitKeyValue, ReadFailure> {
    let refused = |code, detail: &str| refused_as(from, (code, CallField::Key), detail);
    let decoded: DecodedLimitKey = serde_json::from_slice(bytes).map_err(|error| {
        refused_as(from, (InvalidCallCode::InputRefused, CallField::Key), error)
    })?;
    match decoded {
        DecodedLimitKey::Text(text) => Ok(LimitKeyValue::Text(text)),
        DecodedLimitKey::Int(int) => Ok(LimitKeyValue::Int(int)),
        DecodedLimitKey::NumberOutOfRange => Err(refused(
            InvalidCallCode::CountOutOfRange,
            "a key is a text or an integer of 64 bits",
        )),
        DecodedLimitKey::Other => Err(refused(
            InvalidCallCode::InputRefused,
            "a key is a text or an integer",
        )),
    }
}

impl ReadWire for LimitKeyArgs {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let (tag, at) = tag_of(from)?;
        let filter = match tag {
            "every_key" => {
                from.only_members(&[TAG])?;
                LimitKeyArgs::EveryKey
            }
            "input_value" => {
                from.only_members(&[TAG, "value"])?;
                let value: UserJson = read_member(from, "value", CallField::Key)?;
                LimitKeyArgs::InputValue(key_value_of(from, &value.0)?)
            }
            "creating_run" => {
                from.only_members(&[TAG, "run"])?;
                let run: RunId = read_member(from, "run", CallField::Key)?;
                LimitKeyArgs::CreatingRun(run)
            }
            "created_by_no_run" => {
                from.only_members(&[TAG])?;
                LimitKeyArgs::CreatedByNoRun
            }
            _ => return Err(at.shape(ShapeCause::VariantUnknown)),
        };
        Ok(filter)
    }
}

impl WriteWire for LimitKeyArgs {
    fn write(&self, out: &mut WireOut) -> Value {
        match self {
            Self::EveryKey => tagged_object("every_key", Vec::new()),
            Self::InputValue(value) => {
                let json = match value {
                    LimitKeyValue::Text(text) => Value::String(text.clone()),
                    LimitKeyValue::Int(number) => Value::from(*number),
                };
                let bytes = json.to_string().into_bytes();
                tagged_object("input_value", vec![("value", out.slot(&bytes))])
            }
            Self::CreatingRun(run) => tagged_object("creating_run", vec![("run", run.write(out))]),
            Self::CreatedByNoRun => tagged_object("created_by_no_run", Vec::new()),
        }
    }
}

/// The id of a run of either kind.
fn run_uuid(run: RunId) -> Uuid {
    match run {
        RunId::Task(id) => id.uuid(),
        RunId::Workflow(id) => id.uuid(),
    }
}

/// The cursor of the next page of a limit run list: its text form.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LimitRunsAfter(pub LimitRunsCursor);

impl WireShape for LimitRunsAfter {
    const SHAPE: WireType = WireType::Text {
        max_bytes: TEXT_FORM_MAX_PAGE_CURSOR,
    };
}

impl WriteWire for LimitRunsAfter {
    fn write(&self, out: &mut WireOut) -> Value {
        cursor_text(self.0.to_text()).write(out)
    }
}

impl ReadWire for LimitRunsAfter {
    fn read(from: &Reader<'_>) -> Result<Self, ReadFailure> {
        let text = Text::<TEXT_FORM_MAX_PAGE_CURSOR>::read(from)?.0;
        LimitRunsCursor::parse(&text).map(Self).map_err(|refused| {
            refused_as(
                from,
                (refused.invalid_call_code(), CallField::After),
                refused,
            )
        })
    }
}

/// The arguments of `list_runs`.
pub struct LimitRunsArgs {
    pub name: RegisteredName,
    pub key: LimitKeyArgs,
    pub role: Option<LimitRole>,
    pub page_size: PageSize,
    pub after: Option<LimitRunsAfter>,
}

wire_request!(LimitRunsArgs {
    name: RegisteredName => CallField::Name,
    key: LimitKeyArgs => CallField::Key,
    role: Option<LimitRole> => CallField::Role,
    page_size: PageSize => CallField::PageSize,
    after: Option<LimitRunsAfter> => CallField::After,
});

/// The refusal of a page request that its constructor refused.
fn request_refused(error: &LimitRunsRequestError) -> Failure {
    let (code, field) = match error {
        LimitRunsRequestError::Page(page) => (page.invalid_call_code(), page_field(page)),
        LimitRunsRequestError::NameOutOfRange { .. } => {
            (InvalidCallCode::NameInvalid, CallField::Name)
        }
    };
    Failure::refused(RefusalKind::InvalidCall { code, field }, &error.to_string())
}

impl WireOperation for ListLimitRuns {
    const NAME: &'static str = "list_limit_runs";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = LimitRunsArgs;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::named(NameKind::RunLimit, &request.name)
    }

    fn build<'a>(request: LimitRunsArgs, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        let page = LimitRunsRequest::new(
            request.name.as_str(),
            request.key.filter(),
            request.role,
            request.page_size.0,
            request.after.map(|after| after.0),
        );
        Box::pin(std::future::ready(match page {
            Ok(page) => Ok(ListLimitRuns { request: page }),
            Err(error) => Err(build_refused::<Self>(
                named(NameKind::RunLimit, &request.name),
                request_refused(&error),
            )),
        }))
    }
}

wire_union_rw!(LimitStanding, "kind", {
    LimitStanding::HoldsPlace { place } => "holds_place" {
        place: Decimal<1, INT8_MAXIMUM> = Decimal(*place),
    } => LimitStanding::HoldsPlace { place: place.0 },
    LimitStanding::WaitsForPlace { arrival_seq } => "waits_for_place" {
        arrival_seq: Decimal<1, INT8_MAXIMUM> = Decimal(*arrival_seq),
    } => LimitStanding::WaitsForPlace { arrival_seq: arrival_seq.0 },
});

wire_answer_rw!(PublicLimitedRun {
    summary: PublicRunSummary = |run| run.summary.clone(),
    key_digest: Uuid = |run| run.key_digest,
    standing: LimitStanding = |run| run.standing,
} reads PublicLimitedRun { summary, key_digest, standing });

wire_answer_rw!(PublicLimitRunsPage {
    runs: Items<PublicLimitedRun, PAGE_MAXIMUM> = |page| Items(page.runs.clone()),
    next: Option<LimitRunsAfter> = |page| page.next.map(LimitRunsAfter),
    position: FeedPositionText = |page| page.position,
} reads PublicLimitRunsPage {
    runs: runs.0,
    next: next.map(|cursor| cursor.0),
    position,
});

#[cfg(test)]
mod tests {
    use super::DecodedLimitKey;

    #[test]
    fn limit_key_decodes_text_and_i64_without_value_and_classifies_out_of_range_and_other() {
        assert!(matches!(
            serde_json::from_slice::<DecodedLimitKey>(br#""tenant-a""#),
            Ok(DecodedLimitKey::Text(ref t)) if t == "tenant-a"
        ));
        assert!(matches!(
            serde_json::from_slice::<DecodedLimitKey>(b"9223372036854775807"),
            Ok(DecodedLimitKey::Int(i64::MAX))
        ));
        assert!(matches!(
            serde_json::from_slice::<DecodedLimitKey>(b"-9223372036854775808"),
            Ok(DecodedLimitKey::Int(i64::MIN))
        ));
        assert!(matches!(
            serde_json::from_slice::<DecodedLimitKey>(b"9223372036854775808"),
            Ok(DecodedLimitKey::NumberOutOfRange)
        ));
        assert!(matches!(
            serde_json::from_slice::<DecodedLimitKey>(b"1.5"),
            Ok(DecodedLimitKey::NumberOutOfRange)
        ));
        for bytes in [b"true".as_slice(), b"null", b"[1,2]", b"{\"a\":1}"] {
            assert!(matches!(
                serde_json::from_slice::<DecodedLimitKey>(bytes),
                Ok(DecodedLimitKey::Other)
            ));
        }
        assert!(serde_json::from_slice::<DecodedLimitKey>(b"{bad").is_err());
    }
}

//! The check of the bytes of a value against a [`CompiledTypePlan`], in one pass over the text.
//!
//! - It uses the scanner and the key tracker of `strict_read`, so a fault of the text is the same one, at the same place, as
//!   in the strict check. It builds no tree of the value, and no string for a key or a field.
//! - The open arrays and objects stand in a list, so the call stack does not grow with the depth of the value: 200 levels
//!   for `UserValue`, 300 for `Stored`.
//! - It names each place that `JSON.parse` of JavaScript does not keep ([`JsonParseHazardKind`]): as a list of values
//!   ([`CheckOk`]), or as one list of bytes ([`PackedCheckOk`]), which the TypeScript client gets as one object.
//! - [`ByteCheckStepper`] makes the same check in steps of a given time, so the event loop of a client turns between them.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::parse_ranges::{word, OpenContainer, ParseRanges, RangeSplits};
use super::union_scan::{RecordUnionMatch, UnionMemberScan, UnionScanBuffers};
use super::{
    CompiledLiteralSet, CompiledNode, CompiledTypePlan, CompiledUnionMember,
    FastRecordDiscriminant, IntRange, NodeId, OpaqueIdKind, KIND_ARRAY, KIND_BOOL, KIND_FLOAT,
    KIND_INT, KIND_NULL, KIND_OBJECT, KIND_STR,
};
use crate::core::codec::strict_read::{
    check_json_bytes_with, is_ecmascript_array_index, JsonKind, KeySpan, KeyTracker, NumKind,
    ObjectKeyMark, SkipStop, StrictJsonError, StrictScanner, SyntaxReason, TextRule,
    MAX_JSON_DEPTH,
};
use crate::core::codec::user_value::{is_engine_key, MAX_VALUE_JSON_DEPTH};
use crate::core::id_texts::{
    ChangeTokenText, ChildProcessIncidentIdText, FeedPositionText, PageCursorText,
    QuarantineIdText, TaskRunIdText, WorkerIdText, WorkflowRunIdText,
};

/// JavaScript `Number.MAX_SAFE_INTEGER` (`2^53 - 1`).
const JS_MAX_SAFE_INT: i64 = 9_007_199_254_740_991;
const JS_MIN_SAFE_INT: i64 = -JS_MAX_SAFE_INT;

/// The bytes that a stepper looks at for UTF-8 between two looks at the clock: 0.1 to 0.3 ms of work. Engine tuning: a
/// larger value makes a step run longer past its budget, and the answer is the same.
const UTF8_STEP_CHUNK_BYTES: usize = 4 * 1024 * 1024;

/// A stepper looks at the clock each time this count of parts, less one, is read: a part of a container, or a value that a
/// union scan goes over. So it is also the longest slice of a union scan. Engine tuning, a power of two less one: a larger
/// value makes a step run longer past its budget, and a smaller one reads the clock more often. The answer is the same,
/// because a stop saves the place and the next step goes on from it.
const STEP_OPS_MASK: u32 = 1023;

/// Packed hazard binary tags (shared with the TypeScript client).
const PACKED_TAG_BIG_INT: u8 = 0;
const PACKED_TAG_INDEX_KEY_ORDER: u8 = 1;
const PACKED_TAG_INTEGRAL_FLOAT: u8 = 2;
const PACKED_TAG_NEGATIVE_ZERO_INT: u8 = 3;

/// Packed hazard path segment kinds.
const PACKED_SEG_INDEX: u8 = 0;
const PACKED_SEG_KEY: u8 = 1;

/// Depth and key rule applied by [`CompiledTypePlan::check_bytes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckMode {
    /// Stored bytes on read/decode (`MAX_JSON_DEPTH = 300`, any key allowed).
    Stored,
    /// User-built value on write/encode (`MAX_VALUE_JSON_DEPTH = 200`, no engine keys).
    UserValue,
}

impl CheckMode {
    pub const fn max_depth(self) -> usize {
        match self {
            Self::Stored => MAX_JSON_DEPTH,
            Self::UserValue => MAX_VALUE_JSON_DEPTH,
        }
    }

    pub(crate) const fn text_rule(self) -> TextRule {
        match self {
            Self::Stored => TextRule::Stored,
            Self::UserValue => TextRule::UserValue,
        }
    }
}

/// Closed failure code returned by [`CompiledTypePlan::check_bytes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckFailureCode {
    NotUtf8,
    BytesNotJson,
    DuplicateKey,
    LoneSurrogate,
    NonStandardConstant,
    NonFiniteFloat,
    IntegerTooLong,
    TooDeep,
    EngineKey,
    WrongKind,
    MemberMissing,
    MemberNotInType,
    ValueRefused,
    NoUnionBranch,
}

impl CheckFailureCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NotUtf8 => "NOT_UTF8",
            Self::BytesNotJson => "BYTES_NOT_JSON",
            Self::DuplicateKey => "DUPLICATE_KEY",
            Self::LoneSurrogate => "LONE_SURROGATE",
            Self::NonStandardConstant => "NON_STANDARD_CONSTANT",
            Self::NonFiniteFloat => "NON_FINITE_FLOAT",
            Self::IntegerTooLong => "INTEGER_TOO_LONG",
            Self::TooDeep => "TOO_DEEP",
            Self::EngineKey => "ENGINE_KEY",
            Self::WrongKind => "WRONG_KIND",
            Self::MemberMissing => "MEMBER_MISSING",
            Self::MemberNotInType => "MEMBER_NOT_IN_TYPE",
            Self::ValueRefused => "VALUE_REFUSED",
            Self::NoUnionBranch => "NO_UNION_BRANCH",
        }
    }

    const fn is_strict_json(self) -> bool {
        matches!(
            self,
            Self::NotUtf8
                | Self::BytesNotJson
                | Self::DuplicateKey
                | Self::LoneSurrogate
                | Self::NonStandardConstant
                | Self::NonFiniteFloat
                | Self::IntegerTooLong
                | Self::TooDeep
                | Self::EngineKey
        )
    }
}

/// Structured refusal from [`CompiledTypePlan::check_bytes`].
/// `path` and `reason` never contain any part of the user's input value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckFailure {
    pub code: CheckFailureCode,
    pub path: String,
    pub reason: String,
    /// Failing plan node index for typed refusals; `None` for strict JSON faults.
    pub node_id: Option<NodeId>,
    /// Missing required field name for `MemberMissing`; `None` otherwise.
    pub member: Option<String>,
    /// `true` for `NoUnionBranch` when two or more union members matched.
    pub ambiguous: bool,
    /// Byte offset in the input for strict JSON faults when available.
    pub byte_offset: Option<usize>,
}

/// One segment of a navigation path for a [`JsonParseHazard`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HazardPathSeg {
    Key(String),
    Index(usize),
}

/// Kind of place that JavaScript `JSON.parse` cannot preserve faithfully.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonParseHazardKind {
    BigInt,
    IndexKeyOrder,
    IntegralFloat,
    NegativeZeroInt,
}

impl JsonParseHazardKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BigInt => "BIG_INT",
            Self::IndexKeyOrder => "INDEX_KEY_ORDER",
            Self::IntegralFloat => "INTEGRAL_FLOAT",
            Self::NegativeZeroInt => "NEGATIVE_ZERO_INT",
        }
    }

    const fn packed_tag(self) -> u8 {
        match self {
            Self::BigInt => PACKED_TAG_BIG_INT,
            Self::IndexKeyOrder => PACKED_TAG_INDEX_KEY_ORDER,
            Self::IntegralFloat => PACKED_TAG_INTEGRAL_FLOAT,
            Self::NegativeZeroInt => PACKED_TAG_NEGATIVE_ZERO_INT,
        }
    }
}

/// One exact place in the checked bytes that `JSON.parse` cannot read losslessly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonParseHazard {
    pub kind: JsonParseHazardKind,
    pub path: Vec<HazardPathSeg>,
    pub offset: usize,
    pub len: usize,
}

/// Successful byte check outcome.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CheckOk {
    /// Empty for almost all values. Lists exact byte ranges where JS `JSON.parse`
    /// would lose precision (`BIG_INT`), reorder keys (`INDEX_KEY_ORDER`),
    /// collapse `1.0` to `1` (`INTEGRAL_FLOAT`), or preserve `-0` on integer `-0`
    /// (`NEGATIVE_ZERO_INT`).
    pub hazards: Vec<JsonParseHazard>,
}

/// Compact binary form of [`CheckOk`] with an interned path-key table,
/// avoiding per-hazard heap allocations and Node-API object construction.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PackedCheckOk {
    pub hazards_buf: Vec<u8>,
    /// The member names that `hazards_buf` and `splits` name by index.
    pub path_keys: Vec<String>,
    /// Split points for a parse in ranges, in the form that `parse_ranges` states. Empty unless a
    /// [`ByteCheckStepper`] was made with [`ParseRanges::AtMost`].
    pub splits: Vec<u32>,
    /// A record of the text has its members in another order than its type declares them.
    pub other_member_order: bool,
}

/// One step outcome of [`ByteCheckStepper::step`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PackedCheckStep {
    Paused,
    Done(Result<PackedCheckOk, CheckFailure>),
}

/// Writes hazards into one list of bytes, with each member name one time in a table. `parse_hazards.ts` of the TypeScript
/// client reads it, and states the form of a record.
#[derive(Default)]
struct PackedHazardWriter {
    buf: Vec<u8>,
    keys: Vec<String>,
    key_ids: HashMap<String, u32>,
}

impl PackedHazardWriter {
    #[inline]
    fn intern_key(&mut self, key: &str) -> u32 {
        if let Some(&id) = self.key_ids.get(key) {
            return id;
        }
        let id = word(self.keys.len());
        let owned = key.to_owned();
        self.keys.push(owned.clone());
        let _new = self.key_ids.insert(owned, id);
        id
    }

    fn push_word(&mut self, word: u32) {
        self.buf.extend_from_slice(&word.to_le_bytes());
    }

    #[cold]
    fn push(&mut self, kind: JsonParseHazardKind, range: &Range<usize>, place: ValuePlace<'_>) {
        self.buf.push(kind.packed_tag());
        self.push_word(word(range.start));
        self.push_word(word(range.len()));
        let count_at = self.buf.len();
        self.buf.extend_from_slice(&0_u16.to_le_bytes());
        let mut count = 0_u16;
        for step in place.steps() {
            let (tag, index) = match step {
                PlaceStep::Item(index) => (PACKED_SEG_INDEX, word(index)),
                PlaceStep::Member(name) => (PACKED_SEG_KEY, self.intern_key(name)),
            };
            self.buf.push(tag);
            self.push_word(index);
            count += 1;
        }
        self.buf[count_at..][..2].copy_from_slice(&count.to_le_bytes());
    }

    /// The last part of the record of an `INDEX_KEY_ORDER` hazard: the keys of the object in the order of the text.
    #[cold]
    fn push_key_order(&mut self, order: &[KeySpan], keys: &KeyTracker, input: &[u8]) {
        self.push_word(word(order.len()));
        for key in order {
            let id = self.intern_key(keys.span_str(input, *key));
            self.push_word(id);
        }
    }
}

/// The value that the checker reads: the open frames around it, and what their names are read from.
#[derive(Clone, Copy)]
struct ValuePlace<'a> {
    frames: &'a [CheckFrame],
    plan: &'a CompiledTypePlan,
    keys: &'a KeyTracker,
    input: &'a [u8],
}

/// One step from an array or an object to a value inside it.
enum PlaceStep<'a> {
    Item(usize),
    Member(&'a str),
}

impl<'a> ValuePlace<'a> {
    /// The steps from the whole value to this one. A record that reads none of its fields is the value itself.
    fn steps(self) -> impl Iterator<Item = PlaceStep<'a>> {
        self.frames.iter().filter_map(move |frame| match frame {
            CheckFrame::Array { index, .. }
            | CheckFrame::Tuple { index, .. }
            | CheckFrame::AnyArray { index, .. } => Some(PlaceStep::Item(*index)),
            CheckFrame::Map { cur_key, .. } | CheckFrame::AnyObject { cur_key, .. } => {
                Some(PlaceStep::Member(self.keys.span_str(self.input, *cur_key)))
            }
            CheckFrame::Record {
                node,
                cur_field_idx,
                ..
            } => cur_field_idx.map(|field| PlaceStep::Member(self.plan.field_name(*node, field))),
        })
    }

    fn path(self) -> Vec<HazardPathSeg> {
        self.steps()
            .map(|step| match step {
                PlaceStep::Item(index) => HazardPathSeg::Index(index),
                PlaceStep::Member(name) => HazardPathSeg::Key(name.to_owned()),
            })
            .collect()
    }
}

enum HazardSink {
    Vec(Vec<JsonParseHazard>),
    Packed {
        writer: PackedHazardWriter,
        emit_integral_float_in_any: bool,
    },
}

impl HazardSink {
    #[inline]
    fn emit_integral_float_for_any(&self) -> bool {
        match self {
            Self::Vec(_) => true,
            Self::Packed {
                emit_integral_float_in_any,
                ..
            } => *emit_integral_float_in_any,
        }
    }
}

/// Zero-allocation bitset for tracking seen record fields (up to 64 fields
/// inline in a `u64`; heap `Vec<bool>` only for records with > 64 fields).
enum SeenBits {
    Small(u64),
    Large(Vec<bool>),
}

impl SeenBits {
    #[inline]
    fn new(len: usize) -> Self {
        if len <= 64 {
            Self::Small(0)
        } else {
            Self::Large(vec![false; len])
        }
    }

    #[inline]
    fn is_set(&self, idx: usize) -> bool {
        match self {
            Self::Small(bits) => (bits & (1u64 << idx)) != 0,
            Self::Large(v) => v[idx],
        }
    }

    #[inline]
    fn set(&mut self, idx: usize) {
        match self {
            Self::Small(bits) => *bits |= 1u64 << idx,
            Self::Large(v) => v[idx] = true,
        }
    }
}

/// Safe path segment for failure reporting (never holds map keys or extra member names).
#[derive(Debug, Clone)]
enum SafePathSeg {
    Field(String),
    Index(usize),
    Entry(usize),
    KeyOfEntry(usize),
}

impl SafePathSeg {
    fn format_piece(&self) -> String {
        match self {
            Self::Field(name) => name.clone(),
            Self::Index(i) => format!("[{i}]"),
            Self::Entry(i) => format!("[entry {i}]"),
            Self::KeyOfEntry(i) => format!("[key of entry {i}]"),
        }
    }
}

fn format_safe_path(segs: &[SafePathSeg]) -> String {
    let mut out = String::new();
    for seg in segs {
        let piece = seg.format_piece();
        if out.is_empty() || piece.starts_with('[') {
            out.push_str(&piece);
        } else {
            out.push('.');
            out.push_str(&piece);
        }
    }
    out
}

/// Tracks ECMAScript `OwnPropertyKeys` ordering hazard for one JSON Map object (zero allocations).
#[derive(Debug, Clone, Copy, Default)]
struct IndexOrderTracker {
    obj_start: usize,
    seen_non_index: bool,
    last_index: Option<u32>,
    flagged: bool,
}

impl IndexOrderTracker {
    #[inline]
    fn new(obj_start: usize) -> Self {
        Self {
            obj_start,
            seen_non_index: false,
            last_index: None,
            flagged: false,
        }
    }

    #[inline]
    fn observe_key(&mut self, key: &str) {
        if self.flagged {
            return;
        }
        match is_ecmascript_array_index(key) {
            Some(idx) => {
                if self.seen_non_index || self.last_index.is_some_and(|prev| idx <= prev) {
                    self.flagged = true;
                } else {
                    self.last_index = Some(idx);
                }
            }
            None => {
                self.seen_non_index = true;
            }
        }
    }
}

/// Active container frame on the explicit checker stack (zero per-frame heap
/// allocations on clean objects/records/maps/arrays).
enum CheckFrame {
    Array {
        item: NodeId,
        index: usize,
        need_comma: bool,
    },
    Tuple {
        node: NodeId,
        index: usize,
        need_comma: bool,
    },
    Map {
        key_node: NodeId,
        val_node: NodeId,
        key_is_plain_str: bool,
        entry_pos: usize,
        key_mark: ObjectKeyMark,
        key_span_start: usize,
        cur_key: KeySpan,
        order: IndexOrderTracker,
        need_comma: bool,
    },
    Record {
        node: NodeId,
        seen: SeenBits,
        entry_pos: usize,
        cur_field_idx: Option<usize>,
        cur_val_start: usize,
        deferred_err: Option<(usize, CheckFailure)>,
        need_comma: bool,
    },
    AnyArray {
        index: usize,
        emit_integral_float: bool,
        need_comma: bool,
    },
    AnyObject {
        entry_pos: usize,
        key_mark: ObjectKeyMark,
        key_span_start: usize,
        cur_key: KeySpan,
        obj_start: usize,
        has_index_key: bool,
        emit_integral_float: bool,
        need_comma: bool,
    },
}

/// Mutable checking state shared by one-shot checks and [`ByteCheckStepper`].
struct CheckEngineState {
    mode: CheckMode,
    rule: TextRule,
    max_depth: usize,
    frames: Vec<CheckFrame>,
    keys: KeyTracker,
    open_obj_keys: Vec<KeySpan>,
    scratch: Vec<u8>,
    /// The scan that chooses a union member, while one runs. The checker goes on with the object after it.
    union_scan: Option<UnionMemberScan>,
    /// The lists of the last union scan, kept for the next one.
    union_buffers: UnionScanBuffers,
    hazards: HazardSink,
    /// As in [`PackedCheckOk::other_member_order`].
    other_member_order: bool,
    ops: u32,
    /// Where the value that the checker entered last begins.
    value_start: usize,
}

impl CheckEngineState {
    fn new(mode: CheckMode, hazards: HazardSink) -> Self {
        Self {
            mode,
            rule: mode.text_rule(),
            max_depth: mode.max_depth(),
            frames: Vec::new(),
            keys: KeyTracker::new(),
            open_obj_keys: Vec::new(),
            scratch: Vec::new(),
            union_scan: None,
            union_buffers: UnionScanBuffers::default(),
            hazards,
            other_member_order: false,
            ops: 0,
            value_start: 0,
        }
    }

    /// The answer of a check with packed hazards that passed. `splits`: the split points that it found.
    fn passed(&mut self, splits: Vec<u32>) -> PackedCheckOk {
        let HazardSink::Packed { writer, .. } = &mut self.hazards else {
            unreachable!("the check was made with packed hazards");
        };
        PackedCheckOk {
            hazards_buf: std::mem::take(&mut writer.buf),
            path_keys: std::mem::take(&mut writer.keys),
            splits,
            other_member_order: self.other_member_order,
        }
    }

    fn pop_frames_to(&mut self, target_len: usize) {
        while self.frames.len() > target_len {
            if let Some(frame) = self.frames.pop() {
                match frame {
                    CheckFrame::Map {
                        key_mark,
                        key_span_start,
                        ..
                    }
                    | CheckFrame::AnyObject {
                        key_mark,
                        key_span_start,
                        ..
                    } => {
                        self.open_obj_keys.truncate(key_span_start);
                        self.keys.exit(key_mark);
                    }
                    CheckFrame::Array { .. }
                    | CheckFrame::Tuple { .. }
                    | CheckFrame::Record { .. }
                    | CheckFrame::AnyArray { .. } => {}
                }
            }
        }
    }
}

impl CompiledTypePlan {
    /// Validate `stored` UTF-8 JSON bytes against this compiled type plan in a
    /// single streaming pass, returning structured [`JsonParseHazard`] values.
    pub fn check_bytes(&self, stored: &[u8], mode: CheckMode) -> Result<CheckOk, CheckFailure> {
        if stored.is_empty() {
            return Err(strict_error_to_check(&StrictJsonError::Empty));
        }
        if let Err(err) = std::str::from_utf8(stored) {
            return Err(strict_error_to_check(&StrictJsonError::NotUtf8 {
                offset: err.valid_up_to(),
            }));
        }
        if matches!(self.nodes[self.root], CompiledNode::EncodedValue) {
            return Ok(CheckOk::default());
        }

        let mut state = CheckEngineState::new(mode, HazardSink::Vec(Vec::new()));
        let mut scanner = StrictScanner::new(stored);
        let outcome = run_checker_to_end(self, &mut state, &mut scanner, self.root);
        match outcome {
            Ok(()) => {
                let HazardSink::Vec(hazards) = state.hazards else {
                    unreachable!("Vec sink");
                };
                Ok(CheckOk { hazards })
            }
            Err(fail) => Err(finalize_failure(stored, mode, fail)),
        }
    }

    /// Validate `stored` UTF-8 JSON bytes in a single streaming pass, encoding
    /// all `JSON.parse` hazards into a flat binary buffer with an interned
    /// path-key table.
    ///
    /// When `emit_integral_float_in_any` is `false`, `INTEGRAL_FLOAT` hazards
    /// are emitted only inside `OpaquePassthrough` nodes (not plain `Any` /
    /// `h.json()`, which unwraps integral floats to plain numbers).
    pub fn check_bytes_packed(
        &self,
        stored: &[u8],
        mode: CheckMode,
        emit_integral_float_in_any: bool,
    ) -> Result<PackedCheckOk, CheckFailure> {
        if stored.is_empty() {
            return Err(strict_error_to_check(&StrictJsonError::Empty));
        }
        if let Err(err) = std::str::from_utf8(stored) {
            return Err(strict_error_to_check(&StrictJsonError::NotUtf8 {
                offset: err.valid_up_to(),
            }));
        }
        if matches!(self.nodes[self.root], CompiledNode::EncodedValue) {
            return Ok(PackedCheckOk::default());
        }

        let mut state = CheckEngineState::new(
            mode,
            HazardSink::Packed {
                writer: PackedHazardWriter::default(),
                emit_integral_float_in_any,
            },
        );
        let mut scanner = StrictScanner::new(stored);
        let outcome = run_checker_to_end(self, &mut state, &mut scanner, self.root);
        match outcome {
            Ok(()) => Ok(state.passed(Vec::new())),
            Err(fail) => Err(finalize_failure(stored, mode, fail)),
        }
    }
}

/// A check of the bytes of one value in steps of a given time, so that the event loop of the caller turns between them.
///
/// It borrows the bytes only during each [`step`](Self::step), and copies none.
pub struct ByteCheckStepper {
    plan: Arc<CompiledTypePlan>,
    expected_len: usize,
    place: StepperPlace,
    state: CheckEngineState,
    /// The split points for a caller that parses the text in ranges; none for a caller that parses it whole.
    splits: Option<RangeSplits>,
}

/// What the next step of a [`ByteCheckStepper`] does.
#[derive(Debug, Clone, Copy)]
enum StepperPlace {
    /// It looks whether the bytes from `from` on are UTF-8 text. The value comes after that.
    Utf8 { from: usize },
    /// It goes on in the value at `at`.
    Value { at: usize },
    /// Nothing: the answer is given.
    Ended,
}

/// Why a [`ByteCheckStepper`] stops, when it refuses nothing.
enum StepperStop {
    PausedAt(StepperPlace),
    Passed(PackedCheckOk),
}

impl ByteCheckStepper {
    pub fn new(
        plan: Arc<CompiledTypePlan>,
        expected_len: usize,
        mode: CheckMode,
        emit_integral_float_in_any: bool,
        ranges: ParseRanges,
    ) -> Self {
        Self {
            plan,
            expected_len,
            place: StepperPlace::Utf8 { from: 0 },
            state: CheckEngineState::new(
                mode,
                HazardSink::Packed {
                    writer: PackedHazardWriter::default(),
                    emit_integral_float_in_any,
                },
            ),
            splits: match ranges {
                ParseRanges::Whole => None,
                ParseRanges::AtMost(range_maximum) => Some(RangeSplits::new(range_maximum)),
            },
        }
    }

    /// Goes on with the check for at most `budget`. The caller gives the same bytes `stored` to each step until
    /// [`PackedCheckStep::Done`]. A step after that, and bytes of another length, are refused with `BYTES_NOT_JSON`.
    pub fn step(&mut self, stored: &[u8], budget: Duration) -> PackedCheckStep {
        let deadline = Instant::now() + budget;
        let (place, step) = match self.go_on(stored, deadline) {
            Ok(StepperStop::PausedAt(place)) => (place, PackedCheckStep::Paused),
            Ok(StepperStop::Passed(checked)) => {
                (StepperPlace::Ended, PackedCheckStep::Done(Ok(checked)))
            }
            Err(failure) => {
                let failure = finalize_failure(stored, self.state.mode, failure);
                (StepperPlace::Ended, PackedCheckStep::Done(Err(failure)))
            }
        };
        self.place = place;
        step
    }

    fn go_on(&mut self, stored: &[u8], deadline: Instant) -> Result<StepperStop, CheckFailure> {
        if stored.len() != self.expected_len {
            return Err(refused_step("the bytes of this step have another length"));
        }
        let at = match self.place {
            StepperPlace::Ended => return Err(refused_step("the check has given its answer")),
            StepperPlace::Value { at } => at,
            StepperPlace::Utf8 { from } => {
                match utf8_until(stored, from, deadline).map_err(|e| strict_error_to_check(&e))? {
                    Utf8Stop::PausedAt(from) => {
                        return Ok(StepperStop::PausedAt(StepperPlace::Utf8 { from }))
                    }
                    Utf8Stop::Ended => {}
                }
                if matches!(self.plan.nodes[self.plan.root], CompiledNode::EncodedValue) {
                    return Ok(StepperStop::Passed(PackedCheckOk::default()));
                }
                self.enter_root(stored)?
            }
        };
        self.check_value(stored, at, deadline)
    }

    /// Reads the whole value when it is a scalar, or enters its array or object. Gives the place after it.
    fn enter_root(&mut self, stored: &[u8]) -> Result<usize, CheckFailure> {
        let mut scanner = StrictScanner::new(stored);
        let mut checker = ByteChecker {
            plan: &self.plan,
            state: &mut self.state,
        };
        checker.enter_node(&mut scanner, self.plan.root)?;
        if let Some(splits) = &mut self.splits {
            checker.split_around_string(&scanner, splits);
        }
        Ok(scanner.pos())
    }

    /// Goes on from `at` to the end of the value, or to `deadline`.
    fn check_value(
        &mut self,
        stored: &[u8],
        at: usize,
        deadline: Instant,
    ) -> Result<StepperStop, CheckFailure> {
        let mut scanner = StrictScanner::from_pos(stored, at);
        let mut checker = ByteChecker {
            plan: &self.plan,
            state: &mut self.state,
        };
        while !checker.state.frames.is_empty() || checker.state.union_scan.is_some() {
            match &mut self.splits {
                None => checker.step_or_defer(&mut scanner, 0)?,
                Some(splits) => checker.step_with_splits(&mut scanner, splits)?,
            }
            if (checker.state.ops & STEP_OPS_MASK) == 0 && Instant::now() >= deadline {
                let at = scanner.pos();
                return Ok(StepperStop::PausedAt(StepperPlace::Value { at }));
            }
        }
        scanner
            .expect_eof()
            .map_err(|e| strict_error_to_check(&e))?;
        let splits = match &mut self.splits {
            None => Vec::new(),
            Some(splits) => splits.finish(),
        };
        Ok(StepperStop::Passed(self.state.passed(splits)))
    }
}

/// The refusal of a step that its caller may not make.
#[cold]
fn refused_step(reason: &str) -> CheckFailure {
    CheckFailure {
        code: CheckFailureCode::BytesNotJson,
        path: String::new(),
        reason: reason.to_owned(),
        node_id: None,
        member: None,
        ambiguous: false,
        byte_offset: None,
    }
}

/// Where [`utf8_until`] stopped.
enum Utf8Stop {
    /// The bytes are UTF-8 text to their end.
    Ended,
    /// The deadline passed. The bytes before the place are UTF-8 text.
    PausedAt(usize),
}

/// Looks whether `stored` is UTF-8 text from `from` on, up to `deadline`.
fn utf8_until(
    stored: &[u8],
    mut from: usize,
    deadline: Instant,
) -> Result<Utf8Stop, StrictJsonError> {
    if stored.is_empty() {
        return Err(StrictJsonError::Empty);
    }
    while from < stored.len() {
        let end = stored.len().min(from + UTF8_STEP_CHUNK_BYTES);
        from = match std::str::from_utf8(&stored[from..end]) {
            Ok(_) => end,
            // The chunk ends inside a character. The next chunk begins with it.
            Err(cut) if cut.error_len().is_none() && end < stored.len() => from + cut.valid_up_to(),
            Err(fault) => {
                return Err(StrictJsonError::NotUtf8 {
                    offset: from + fault.valid_up_to(),
                })
            }
        };
        if from < stored.len() && Instant::now() >= deadline {
            return Ok(Utf8Stop::PausedAt(from));
        }
    }
    Ok(Utf8Stop::Ended)
}

fn finalize_failure(stored: &[u8], mode: CheckMode, fail: CheckFailure) -> CheckFailure {
    if !fail.code.is_strict_json() {
        if let Err(strict_err) = check_json_bytes_with(stored, mode.text_rule()) {
            return strict_error_to_check(&strict_err);
        }
    }
    fail
}

fn run_checker_to_end(
    plan: &CompiledTypePlan,
    state: &mut CheckEngineState,
    scanner: &mut StrictScanner<'_>,
    root: NodeId,
) -> Result<(), CheckFailure> {
    let mut checker = ByteChecker { plan, state };
    checker.check_root(scanner, root)?;
    scanner.expect_eof().map_err(|e| strict_error_to_check(&e))
}

struct ByteChecker<'p, 's> {
    plan: &'p CompiledTypePlan,
    state: &'s mut CheckEngineState,
}

impl<'p, 's> ByteChecker<'p, 's> {
    #[cold]
    fn safe_path(&self) -> String {
        let mut segs = Vec::with_capacity(self.state.frames.len());
        for f in &self.state.frames {
            push_safe_seg(&mut segs, f, self.plan);
        }
        format_safe_path(&segs)
    }

    fn check_root(
        &mut self,
        scanner: &mut StrictScanner<'_>,
        root: NodeId,
    ) -> Result<(), CheckFailure> {
        let base_depth = self.state.frames.len();
        self.enter_node(scanner, root)?;
        while self.state.frames.len() > base_depth || self.state.union_scan.is_some() {
            self.step_or_defer(scanner, base_depth)?;
        }
        Ok(())
    }

    /// [`Self::step`]. A refused field of a record above `base_depth` waits until the record is read.
    #[inline]
    fn step_or_defer(
        &mut self,
        scanner: &mut StrictScanner<'_>,
        base_depth: usize,
    ) -> Result<(), CheckFailure> {
        match self.step(scanner) {
            Ok(()) => Ok(()),
            Err(failure) => self.try_defer_record_error(scanner, base_depth, failure),
        }
    }

    /// [`Self::step_or_defer`] from the outermost container, with the split points before and after the step. A check that
    /// refuses gives no split, so a refused field needs none.
    fn step_with_splits(
        &mut self,
        scanner: &mut StrictScanner<'_>,
        splits: &mut RangeSplits,
    ) -> Result<(), CheckFailure> {
        let value_before = self.state.value_start;
        self.split_at_comma(scanner, splits);
        self.step(scanner)
            .or_else(|failure| self.try_defer_record_error(scanner, 0, failure))?;
        if self.state.value_start != value_before {
            self.split_around_string(scanner, splits);
        }
        Ok(())
    }

    /// Goes on by one part of the innermost open container, or by one slice of the union scan. A slice ends where the
    /// stepper looks at the clock again, so a scan has no size of its own.
    #[inline]
    fn step(&mut self, scanner: &mut StrictScanner<'_>) -> Result<(), CheckFailure> {
        if self.state.union_scan.is_some() {
            return self.step_union_scan(scanner);
        }
        self.state.ops = self.state.ops.wrapping_add(1);
        self.step_top_frame(scanner)
    }

    fn step_union_scan(&mut self, scanner: &mut StrictScanner<'_>) -> Result<(), CheckFailure> {
        let Some(mut scan) = self.state.union_scan.take() else {
            unreachable!("step looked for the scan");
        };
        let slice = STEP_OPS_MASK + 1 - (self.state.ops & STEP_OPS_MASK);
        let mut values_left = slice;
        let stop = scan.advance(
            scanner,
            &mut self.state.keys,
            self.state.rule,
            &mut values_left,
        );
        self.state.ops = self.state.ops.wrapping_add(slice - values_left);
        if stop == Ok(SkipStop::Paused) {
            self.state.union_scan = Some(scan);
            return Ok(());
        }
        let (node_id, start) = (scan.node, scan.start);
        let CompiledNode::RecordUnion { members, .. } = &self.plan.nodes[node_id] else {
            unreachable!("a union scan runs for a record union");
        };
        let chosen = match stop {
            Ok(_) => scan.choose(
                scanner.bytes(),
                &mut self.state.keys,
                &mut self.state.scratch,
                members,
                self.state.rule,
            ),
            Err(fault) => Err(strict_error_to_check(&fault)),
        };
        self.state.union_buffers = scan.close(&mut self.state.keys);
        scanner.set_pos(start);
        match chosen? {
            RecordUnionMatch::One(member) => self.enter_node(scanner, member),
            RecordUnionMatch::None => Err(self.no_union_member(node_id, members, false)),
            RecordUnionMatch::Several => Err(self.no_union_member(node_id, members, true)),
        }
    }

    /// The refusal of an object that is no member of a union of records, or that is `ambiguous`: two or more.
    #[cold]
    fn no_union_member(
        &self,
        node_id: NodeId,
        members: &[CompiledUnionMember],
        ambiguous: bool,
    ) -> CheckFailure {
        let reason = match ambiguous {
            true => "more than one record union member matched object".to_owned(),
            false => no_member_reason(members),
        };
        CheckFailure {
            code: CheckFailureCode::NoUnionBranch,
            path: self.safe_path(),
            reason,
            node_id: Some(node_id),
            member: None,
            ambiguous,
            byte_offset: None,
        }
    }

    /// Cold error-recovery inside a `Record` field value: defers the field error
    /// and skips the remainder of the field so an unknown member on the same
    /// record (or a missing earlier required field) wins with exact priority.
    #[cold]
    fn try_defer_record_error(
        &mut self,
        scanner: &mut StrictScanner<'_>,
        base_depth: usize,
        err: CheckFailure,
    ) -> Result<(), CheckFailure> {
        if err.code.is_strict_json() {
            return Err(err);
        }
        let mut rec_idx = None;
        for i in (base_depth..self.state.frames.len()).rev() {
            if let CheckFrame::Record { cur_field_idx, .. } = &self.state.frames[i] {
                if cur_field_idx.is_some() {
                    rec_idx = Some(i);
                    break;
                }
            }
        }
        let Some(idx) = rec_idx else {
            return Err(err);
        };
        // Pop any inner frames above the Record frame and release their KeyTracker marks.
        self.state.pop_frames_to(idx + 1);
        let Some(CheckFrame::Record {
            cur_field_idx,
            cur_val_start,
            deferred_err,
            ..
        }) = self.state.frames.last_mut()
        else {
            unreachable!("the frame at idx is a Record frame");
        };
        let Some(field) = cur_field_idx.take() else {
            unreachable!("the Record frame at idx reads a field");
        };
        // The refusal of the field that the record declares first is kept.
        if deferred_err.as_ref().is_none_or(|(kept, _)| field < *kept) {
            *deferred_err = Some((field, err));
        }
        scanner.set_pos(*cur_val_start);
        let skip_depth = self.state.frames.len();
        let _ = scanner
            .skip_value(&mut self.state.keys, self.state.rule, skip_depth)
            .map_err(|e| strict_error_to_check(&e))?;
        Ok(())
    }

    /// Ends the open range before the next member when it is long enough and a comma follows.
    fn split_at_comma(&mut self, scanner: &mut StrictScanner<'_>, splits: &mut RangeSplits) {
        // A union scan reads ahead: the check comes back to the start of the object.
        if self.state.union_scan.is_some()
            || !splits.ends_at_comma(scanner.pos())
            || scanner.peek_byte() != Some(b',')
        {
            return;
        }
        splits.begin_at_comma(scanner.pos(), self.state.frames.len());
        let innermost = self.state.frames.len() - 1;
        self.push_open_containers(scanner.bytes(), innermost, splits);
    }

    /// Takes the value that the checker just read out of the ranges when it is a long string.
    fn split_around_string(&mut self, scanner: &StrictScanner<'_>, splits: &mut RangeSplits) {
        let (start, end) = (self.state.value_start, scanner.pos());
        if !splits.takes_out_string(end.saturating_sub(start))
            || scanner.bytes().get(start) != Some(&b'"')
        {
            return;
        }
        let open_count = self.state.frames.len();
        splits.begin_around_string(start, end, open_count);
        self.push_open_containers(scanner.bytes(), open_count, splits);
    }

    /// Records the open containers. The first `at_member` of them hold the split in a member of theirs.
    fn push_open_containers(&mut self, input: &[u8], at_member: usize, splits: &mut RangeSplits) {
        let HazardSink::Packed { writer, .. } = &mut self.state.hazards else {
            unreachable!("a stepper writes packed hazards");
        };
        let (at_member, between_members) = self.state.frames.split_at(at_member);
        let place = ValuePlace {
            frames: at_member,
            plan: self.plan,
            keys: &self.state.keys,
            input,
        };
        for step in place.steps() {
            splits.push_open(&match step {
                PlaceStep::Item(_) => OpenContainer::Array,
                PlaceStep::Member(name) => OpenContainer::ObjectAtMember {
                    key_id: writer.intern_key(name),
                },
            });
        }
        for frame in between_members {
            splits.push_open(match frame {
                CheckFrame::Array { .. }
                | CheckFrame::Tuple { .. }
                | CheckFrame::AnyArray { .. } => &OpenContainer::Array,
                CheckFrame::Map { .. }
                | CheckFrame::AnyObject { .. }
                | CheckFrame::Record { .. } => &OpenContainer::ObjectBetweenMembers,
            });
        }
    }

    #[inline]
    fn check_depth(&self) -> Result<(), CheckFailure> {
        if self.state.frames.len() >= self.state.max_depth {
            return Err(strict_error_to_check(&StrictJsonError::TooDeep {
                limit: self.state.max_depth,
            }));
        }
        Ok(())
    }

    fn enter_node(
        &mut self,
        scanner: &mut StrictScanner<'_>,
        node_id: NodeId,
    ) -> Result<(), CheckFailure> {
        let input = scanner.bytes();
        scanner.skip_ws();
        let value_start = scanner.pos();
        self.state.value_start = value_start;
        match &self.plan.nodes[node_id] {
            CompiledNode::None => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Null {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(node_id, "null", found));
                }
                scanner.scan_null().map_err(|e| strict_error_to_check(&e))
            }
            CompiledNode::Never => Err(CheckFailure {
                code: CheckFailureCode::ValueRefused,
                path: self.safe_path(),
                reason: "cannot read a value into Never".to_owned(),
                node_id: Some(node_id),
                member: None,
                ambiguous: false,
                byte_offset: None,
            }),
            CompiledNode::Bool => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Bool {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(node_id, "bool", found));
                }
                let _ = scanner.scan_bool().map_err(|e| strict_error_to_check(&e))?;
                Ok(())
            }
            CompiledNode::Int { range } => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Number {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(node_id, "int", found));
                }
                let num = scanner
                    .scan_number()
                    .map_err(|e| strict_error_to_check(&e))?;
                match num.kind {
                    NumKind::Float(_) => Err(self.wrong_kind(node_id, "int", "float")),
                    NumKind::I64(v) => {
                        if *range == IntRange::SafeI53
                            && !(JS_MIN_SAFE_INT..=JS_MAX_SAFE_INT).contains(&v)
                        {
                            return Err(
                                self.value_refused(node_id, "integer outside safe 53-bit range")
                            );
                        }
                        if !(JS_MIN_SAFE_INT..=JS_MAX_SAFE_INT).contains(&v) {
                            self.push_hazard(input, JsonParseHazardKind::BigInt, num.range);
                        } else if v == 0 && num.lexeme.starts_with('-') {
                            self.push_hazard(
                                input,
                                JsonParseHazardKind::NegativeZeroInt,
                                num.range,
                            );
                        }
                        Ok(())
                    }
                    NumKind::U64(_) | NumKind::BigInt(_) => match *range {
                        IntRange::Any => {
                            self.push_hazard(input, JsonParseHazardKind::BigInt, num.range);
                            Ok(())
                        }
                        IntRange::SafeI53 => {
                            Err(self.value_refused(node_id, "integer outside safe 53-bit range"))
                        }
                        IntRange::I64 => {
                            Err(self.value_refused(node_id, "integer outside signed 64-bit range"))
                        }
                    },
                }
            }
            CompiledNode::Float => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Number {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(node_id, "float", found));
                }
                let num = scanner
                    .scan_number()
                    .map_err(|e| strict_error_to_check(&e))?;
                match num.kind {
                    NumKind::BigInt(s) => {
                        let f = s.parse::<f64>().unwrap_or(f64::INFINITY);
                        if !f.is_finite() {
                            return Err(self
                                .value_refused(node_id, "an integer above the range of a float"));
                        }
                    }
                    NumKind::I64(0) if num.lexeme.starts_with('-') => {
                        self.push_hazard(input, JsonParseHazardKind::NegativeZeroInt, num.range);
                    }
                    NumKind::I64(_) | NumKind::U64(_) | NumKind::Float(_) => {}
                }
                Ok(())
            }
            CompiledNode::Str => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(node_id, "str", found));
                }
                scanner.skip_string().map_err(|e| strict_error_to_check(&e))
            }
            CompiledNode::Bytes => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(node_id, "base64 str for bytes", found));
                }
                let s = scanner
                    .scan_str(&mut self.state.scratch)
                    .map_err(|e| strict_error_to_check(&e))?;
                validate_base64_str(&s).map_err(|msg| self.value_refused(node_id, msg))
            }
            CompiledNode::Uuid => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(node_id, "UUID str", found));
                }
                let s = scanner
                    .scan_str(&mut self.state.scratch)
                    .map_err(|e| strict_error_to_check(&e))?;
                if validate_uuid_hyphenated(&s) {
                    Ok(())
                } else {
                    Err(self.value_refused(node_id, "invalid UUID"))
                }
            }
            CompiledNode::Datetime => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(node_id, "ISO datetime str", found));
                }
                let s = scanner
                    .scan_str(&mut self.state.scratch)
                    .map_err(|e| strict_error_to_check(&e))?;
                validate_iso_datetime(&s).map_err(|msg| self.value_refused(node_id, msg))
            }
            CompiledNode::Date => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(node_id, "ISO date str", found));
                }
                let s = scanner
                    .scan_str(&mut self.state.scratch)
                    .map_err(|e| strict_error_to_check(&e))?;
                if validate_iso_date(&s) {
                    Ok(())
                } else {
                    Err(self.value_refused(node_id, "not an ISO date"))
                }
            }
            CompiledNode::Time => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(node_id, "ISO time str", found));
                }
                let s = scanner
                    .scan_str(&mut self.state.scratch)
                    .map_err(|e| strict_error_to_check(&e))?;
                if validate_iso_time(&s) {
                    Ok(())
                } else {
                    Err(self.value_refused(node_id, "not an ISO time"))
                }
            }
            CompiledNode::PlainDatetime => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(node_id, "ISO plain datetime str", found));
                }
                let s = scanner
                    .scan_str(&mut self.state.scratch)
                    .map_err(|e| strict_error_to_check(&e))?;
                if validate_plain_datetime(&s) {
                    Ok(())
                } else {
                    Err(self.value_refused(node_id, "not an ISO plain datetime"))
                }
            }
            CompiledNode::Duration => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Number {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(node_id, "int microseconds for duration", found));
                }
                let num = scanner
                    .scan_number()
                    .map_err(|e| strict_error_to_check(&e))?;
                match num.kind {
                    NumKind::Float(_) => {
                        Err(self.wrong_kind(node_id, "int microseconds for duration", "float"))
                    }
                    NumKind::I64(v) => {
                        if !(JS_MIN_SAFE_INT..=JS_MAX_SAFE_INT).contains(&v) {
                            self.push_hazard(input, JsonParseHazardKind::BigInt, num.range);
                        } else if v == 0 && num.lexeme.starts_with('-') {
                            self.push_hazard(
                                input,
                                JsonParseHazardKind::NegativeZeroInt,
                                num.range,
                            );
                        }
                        Ok(())
                    }
                    NumKind::U64(_) | NumKind::BigInt(_) => {
                        self.push_hazard(input, JsonParseHazardKind::BigInt, num.range);
                        Ok(())
                    }
                }
            }
            CompiledNode::Decimal => {
                let kind = scanner.peek_kind().map_err(|e| strict_error_to_check(&e))?;
                match kind {
                    JsonKind::String => {
                        let s = scanner
                            .scan_str(&mut self.state.scratch)
                            .map_err(|e| strict_error_to_check(&e))?;
                        if validate_decimal_str(&s) {
                            Ok(())
                        } else {
                            Err(self.value_refused(node_id, "invalid Decimal"))
                        }
                    }
                    JsonKind::Number => {
                        let num = scanner
                            .scan_number()
                            .map_err(|e| strict_error_to_check(&e))?;
                        if num.kind.is_float() {
                            return Err(self.wrong_kind(node_id, "Decimal str", "float"));
                        }
                        if matches!(num.kind, NumKind::U64(_) | NumKind::BigInt(_))
                            || matches!(num.kind, NumKind::I64(v) if !(JS_MIN_SAFE_INT..=JS_MAX_SAFE_INT).contains(&v))
                        {
                            self.push_hazard(input, JsonParseHazardKind::BigInt, num.range);
                        }
                        Ok(())
                    }
                    JsonKind::Null | JsonKind::Bool | JsonKind::Array | JsonKind::Object => {
                        let found = peek_found_name(scanner)?;
                        Err(self.wrong_kind(node_id, "Decimal str", found))
                    }
                }
            }
            CompiledNode::OpaqueId(kind) => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(
                        node_id,
                        &format!("str for {}", kind.class_name()),
                        found,
                    ));
                }
                let s = scanner
                    .scan_str(&mut self.state.scratch)
                    .map_err(|e| strict_error_to_check(&e))?;
                if validate_opaque_id(*kind, &s) {
                    Ok(())
                } else {
                    Err(self.value_refused(
                        node_id,
                        &format!("not the text form of a {}", kind.class_name()),
                    ))
                }
            }
            CompiledNode::TaskRunRef => self.check_task_run_ref(scanner, node_id),
            CompiledNode::DurableRunRef => self.check_workflow_run_ref(scanner, node_id, true),
            CompiledNode::GraphRunRef => self.check_workflow_run_ref(scanner, node_id, false),
            CompiledNode::Literal { set, display } => {
                match check_literal_set(
                    scanner,
                    &mut self.state.keys,
                    &mut self.state.scratch,
                    set,
                    false,
                    self.state.rule,
                    self.state.frames.len(),
                )? {
                    LiteralMatch::Yes => Ok(()),
                    LiteralMatch::YesNegZero(range) => {
                        self.push_hazard(input, JsonParseHazardKind::NegativeZeroInt, range);
                        Ok(())
                    }
                    LiteralMatch::No => {
                        Err(self.value_refused(node_id, &format!("value does not match {display}")))
                    }
                }
            }
            CompiledNode::Enum {
                name,
                set,
                allow_int_for_float,
                open_fallback,
            } => {
                let kind = scanner.peek_kind().map_err(|e| strict_error_to_check(&e))?;
                let kind_bit = peek_kind_bit(scanner, kind)?;
                if (set.allowed_kinds & kind_bit) == 0 {
                    let found = peek_found_name(scanner)?;
                    return Err(
                        self.value_refused(node_id, &format!("a {found} is no value of {name}"))
                    );
                }
                match check_literal_set(
                    scanner,
                    &mut self.state.keys,
                    &mut self.state.scratch,
                    set,
                    *allow_int_for_float,
                    self.state.rule,
                    self.state.frames.len(),
                )? {
                    LiteralMatch::Yes => Ok(()),
                    LiteralMatch::YesNegZero(range) => {
                        self.push_hazard(input, JsonParseHazardKind::NegativeZeroInt, range);
                        Ok(())
                    }
                    LiteralMatch::No if *open_fallback => Ok(()),
                    LiteralMatch::No => {
                        Err(self.value_refused(node_id, &format!("not a value of {name}")))
                    }
                }
            }
            CompiledNode::Optional { inner } => {
                if scanner.peek_byte() == Some(b'n') {
                    return scanner.scan_null().map_err(|e| strict_error_to_check(&e));
                }
                self.enter_node(scanner, *inner)
            }
            CompiledNode::Array { item } => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Array {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(node_id, "list", found));
                }
                self.check_depth()?;
                scanner.set_pos(scanner.pos() + 1);
                self.state.frames.push(CheckFrame::Array {
                    item: *item,
                    index: 0,
                    need_comma: false,
                });
                Ok(())
            }
            CompiledNode::Tuple { .. } => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Array {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(node_id, "list for tuple", found));
                }
                self.check_depth()?;
                scanner.set_pos(scanner.pos() + 1);
                self.state.frames.push(CheckFrame::Tuple {
                    node: node_id,
                    index: 0,
                    need_comma: false,
                });
                Ok(())
            }
            CompiledNode::Map {
                key,
                value,
                key_is_plain_str,
            } => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Object {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(node_id, "dict", found));
                }
                self.check_depth()?;
                let obj_start = scanner.pos();
                scanner.set_pos(obj_start + 1);
                let key_mark = self.state.keys.enter();
                let key_span_start = self.state.open_obj_keys.len();
                self.state.frames.push(CheckFrame::Map {
                    key_node: *key,
                    val_node: *value,
                    key_is_plain_str: *key_is_plain_str,
                    entry_pos: 0,
                    key_mark,
                    key_span_start,
                    cur_key: KeySpan::EMPTY,
                    order: IndexOrderTracker::new(obj_start),
                    need_comma: false,
                });
                Ok(())
            }
            CompiledNode::Record(rec) => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Object {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(
                        node_id,
                        &format!("object for {}", rec.name),
                        found,
                    ));
                }
                self.check_depth()?;
                scanner.set_pos(scanner.pos() + 1);
                self.state.frames.push(CheckFrame::Record {
                    node: node_id,
                    seen: SeenBits::new(rec.fields.len()),
                    entry_pos: 0,
                    cur_field_idx: None,
                    cur_val_start: 0,
                    deferred_err: None,
                    need_comma: false,
                });
                Ok(())
            }
            CompiledNode::RecordUnion {
                takes_none,
                members,
                fast_discriminant,
            } => {
                let kind = scanner.peek_kind().map_err(|e| strict_error_to_check(&e))?;
                if kind == JsonKind::Null && *takes_none {
                    return scanner.scan_null().map_err(|e| strict_error_to_check(&e));
                }
                if kind != JsonKind::Object {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(node_id, "object for record union", found));
                }
                self.check_depth()?;
                let start = scanner.pos();
                if let Some(fd) = fast_discriminant {
                    match try_fast_record_discriminant(scanner, fd, &mut self.state.scratch) {
                        FastDiscriminantOutcome::Matched(member_node) => {
                            scanner.set_pos(start);
                            return self.enter_node(scanner, member_node);
                        }
                        FastDiscriminantOutcome::NoMatch => {
                            return Err(self.no_union_member(node_id, members, false));
                        }
                        FastDiscriminantOutcome::Fallback => {
                            scanner.set_pos(start);
                        }
                    }
                }
                self.state.union_scan = Some(UnionMemberScan::begin(
                    scanner,
                    &self.state.keys,
                    node_id,
                    self.state.frames.len(),
                    std::mem::take(&mut self.state.union_buffers),
                ));
                Ok(())
            }
            CompiledNode::Union {
                takes_none,
                members,
            } => {
                let kind = scanner.peek_kind().map_err(|e| strict_error_to_check(&e))?;
                if kind == JsonKind::Null && *takes_none {
                    return scanner.scan_null().map_err(|e| strict_error_to_check(&e));
                }
                let start = scanner.pos();
                let range = scanner
                    .skip_value(
                        &mut self.state.keys,
                        self.state.rule,
                        self.state.frames.len(),
                    )
                    .map_err(|e| strict_error_to_check(&e))?;
                let mut tried = Vec::new();
                for m in members {
                    let mut sub_scan = StrictScanner::from_pos(scanner.bytes(), start);
                    let mut sub_state =
                        CheckEngineState::new(self.state.mode, HazardSink::Vec(Vec::new()));
                    sub_state.max_depth =
                        self.state.max_depth.saturating_sub(self.state.frames.len());
                    let mut sub = ByteChecker {
                        plan: self.plan,
                        state: &mut sub_state,
                    };
                    match sub.check_root(&mut sub_scan, m.node) {
                        Ok(()) => {
                            self.state.other_member_order |= sub_state.other_member_order;
                            let HazardSink::Vec(sub_hazards) = sub_state.hazards else {
                                unreachable!("Vec sink");
                            };
                            if !sub_hazards.is_empty() {
                                if matches!(self.state.hazards, HazardSink::Packed { .. }) {
                                    scanner.set_pos(start);
                                    return self.enter_node(scanner, m.node);
                                }
                                self.merge_sub_hazards(input, sub_hazards);
                            }
                            scanner.set_pos(range.end);
                            return Ok(());
                        }
                        Err(fail) => tried.push(format!("{}: {}", m.repr, fail.reason)),
                    }
                }
                let found = {
                    let mut peek = StrictScanner::from_pos(scanner.bytes(), start);
                    peek_found_name(&mut peek)?
                };
                Err(CheckFailure {
                    code: CheckFailureCode::NoUnionBranch,
                    path: self.safe_path(),
                    reason: format!("no union branch matched {found}: {}", tried.join("; ")),
                    node_id: Some(node_id),
                    member: None,
                    ambiguous: false,
                    byte_offset: None,
                })
            }
            CompiledNode::Completed { inner } => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Object {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(node_id, "graph outcome ok object", found));
                }
                self.check_depth()?;
                let start = scanner.pos();
                scanner.set_pos(start + 1);
                let mut kind_ok = false;
                let mut val_start: Option<usize> = None;
                let mut mark = self.state.keys.enter();
                let base_depth = self.state.frames.len() + 1;
                let outcome: Result<(), CheckFailure> = (|| {
                    if !scanner.consume_byte(b'}') {
                        loop {
                            scanner.skip_ws();
                            let kp = scanner.pos();
                            let span = scanner
                                .scan_key_span(&mut self.state.keys.arena)
                                .map_err(|e| strict_error_to_check(&e))?;
                            if self.state.mode == CheckMode::UserValue
                                && is_engine_key(self.state.keys.span_str(input, span))
                            {
                                return Err(strict_error_to_check(&StrictJsonError::EngineKey {
                                    offset: kp,
                                }));
                            }
                            if !self.state.keys.insert(&mut mark, input, span) {
                                return Err(strict_error_to_check(
                                    &StrictJsonError::DuplicateKey { offset: kp },
                                ));
                            }
                            if !scanner.consume_byte(b':') {
                                return Err(expected_byte_error(scanner));
                            }
                            let key_is_kind = self.state.keys.span_bytes(input, span) == b"kind";
                            let key_is_value = self.state.keys.span_bytes(input, span) == b"value";
                            if key_is_kind {
                                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))?
                                    == JsonKind::String
                                {
                                    let s = scanner
                                        .scan_str(&mut self.state.scratch)
                                        .map_err(|e| strict_error_to_check(&e))?;
                                    kind_ok = s == "ok";
                                } else {
                                    let _ = scanner
                                        .skip_value(
                                            &mut self.state.keys,
                                            self.state.rule,
                                            base_depth,
                                        )
                                        .map_err(|e| strict_error_to_check(&e))?;
                                }
                            } else if key_is_value {
                                scanner.skip_ws();
                                let vs = scanner.pos();
                                let _ = scanner
                                    .skip_value(&mut self.state.keys, self.state.rule, base_depth)
                                    .map_err(|e| strict_error_to_check(&e))?;
                                val_start = Some(vs);
                            } else {
                                let _ = scanner
                                    .skip_value(&mut self.state.keys, self.state.rule, base_depth)
                                    .map_err(|e| strict_error_to_check(&e))?;
                            }
                            if scanner.consume_byte(b',') {
                                continue;
                            }
                            if scanner.consume_byte(b'}') {
                                break;
                            }
                            return Err(expected_byte_error(scanner));
                        }
                    }
                    Ok(())
                })();
                self.state.keys.exit(mark);
                outcome?;
                let Some(vs) = val_start else {
                    return Err(self.wrong_kind(node_id, "graph outcome ok object", "dict"));
                };
                if !kind_ok {
                    return Err(self.wrong_kind(node_id, "graph outcome ok object", "dict"));
                }
                let end = scanner.pos();
                let mut sub_scan = StrictScanner::from_pos(scanner.bytes(), vs);
                self.check_root(&mut sub_scan, *inner)?;
                scanner.set_pos(end);
                // The value that ended here is the envelope, not the last value inside it.
                self.state.value_start = value_start;
                Ok(())
            }
            CompiledNode::Any | CompiledNode::EncodedValue => {
                let emit_if = self.state.hazards.emit_integral_float_for_any();
                self.enter_any(scanner, emit_if)
            }
            CompiledNode::OpaquePassthrough => {
                // Opaque envelopes (NodeOutcome, end-hook inputs) are revived by
                // typed JS helpers that still distinguish `7.0` (`IntegralFloat`)
                // from integer `7`, so always report `INTEGRAL_FLOAT` inside them.
                self.enter_any(scanner, true)
            }
        }
    }

    #[cold]
    fn merge_sub_hazards(&mut self, input: &[u8], sub_hazards: Vec<JsonParseHazard>) {
        if let HazardSink::Vec(out) = &mut self.state.hazards {
            let prefix = ValuePlace {
                frames: &self.state.frames,
                plan: self.plan,
                keys: &self.state.keys,
                input,
            }
            .path();
            for mut h in sub_hazards {
                let mut full = prefix.clone();
                full.extend(h.path);
                h.path = full;
                out.push(h);
            }
        }
    }

    fn enter_any(
        &mut self,
        scanner: &mut StrictScanner<'_>,
        emit_integral_float: bool,
    ) -> Result<(), CheckFailure> {
        let input = scanner.bytes();
        scanner.skip_ws();
        self.state.value_start = scanner.pos();
        match scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? {
            JsonKind::Null => scanner.scan_null().map_err(|e| strict_error_to_check(&e)),
            JsonKind::Bool => {
                let _ = scanner.scan_bool().map_err(|e| strict_error_to_check(&e))?;
                Ok(())
            }
            JsonKind::Number => {
                let num = scanner
                    .scan_number()
                    .map_err(|e| strict_error_to_check(&e))?;
                match num.kind {
                    NumKind::I64(v) => {
                        if !(JS_MIN_SAFE_INT..=JS_MAX_SAFE_INT).contains(&v) {
                            self.push_hazard(input, JsonParseHazardKind::BigInt, num.range);
                        } else if v == 0 && num.lexeme.starts_with('-') {
                            self.push_hazard(
                                input,
                                JsonParseHazardKind::NegativeZeroInt,
                                num.range,
                            );
                        }
                    }
                    NumKind::U64(_) | NumKind::BigInt(_) => {
                        self.push_hazard(input, JsonParseHazardKind::BigInt, num.range);
                    }
                    NumKind::Float(f) => {
                        if emit_integral_float && f.fract() == 0.0 {
                            self.push_hazard(input, JsonParseHazardKind::IntegralFloat, num.range);
                        }
                    }
                }
                Ok(())
            }
            JsonKind::String => scanner.skip_string().map_err(|e| strict_error_to_check(&e)),
            JsonKind::Array => {
                self.check_depth()?;
                scanner.set_pos(scanner.pos() + 1);
                self.state.frames.push(CheckFrame::AnyArray {
                    index: 0,
                    emit_integral_float,
                    need_comma: false,
                });
                Ok(())
            }
            JsonKind::Object => {
                self.check_depth()?;
                let obj_start = scanner.pos();
                scanner.set_pos(obj_start + 1);
                let key_mark = self.state.keys.enter();
                let key_span_start = self.state.open_obj_keys.len();
                self.state.frames.push(CheckFrame::AnyObject {
                    entry_pos: 0,
                    key_mark,
                    key_span_start,
                    cur_key: KeySpan::EMPTY,
                    obj_start,
                    has_index_key: false,
                    emit_integral_float,
                    need_comma: false,
                });
                Ok(())
            }
        }
    }

    fn step_top_frame(&mut self, scanner: &mut StrictScanner<'_>) -> Result<(), CheckFailure> {
        let input = scanner.bytes();
        let Some(frame) = self.state.frames.last_mut() else {
            return Ok(());
        };
        match frame {
            CheckFrame::Array {
                item,
                index,
                need_comma,
            } => {
                let item_node = *item;
                if *need_comma {
                    if scanner.consume_byte(b',') {
                        *index += 1;
                        return self.enter_node(scanner, item_node);
                    }
                    if scanner.consume_byte(b']') {
                        let _ = self.state.frames.pop();
                        return Ok(());
                    }
                    return Err(expected_byte_error(scanner));
                }
                if scanner.consume_byte(b']') {
                    let _ = self.state.frames.pop();
                    return Ok(());
                }
                *need_comma = true;
                self.enter_node(scanner, item_node)
            }
            CheckFrame::Tuple {
                node,
                index,
                need_comma,
            } => {
                let node_id = *node;
                let CompiledNode::Tuple { items } = &self.plan.nodes[node_id] else {
                    unreachable!("Tuple node");
                };
                let expected = items.len();
                if *need_comma {
                    if scanner.consume_byte(b',') {
                        *index += 1;
                        let Some(&child) = items.get(*index) else {
                            let _ = self.state.frames.pop();
                            return Err(self.value_refused(
                                node_id,
                                &format!("expected tuple of length {expected}"),
                            ));
                        };
                        return self.enter_node(scanner, child);
                    }
                    if scanner.consume_byte(b']') {
                        let actual = *index + 1;
                        let _ = self.state.frames.pop();
                        if actual != expected {
                            return Err(self.value_refused(
                                node_id,
                                &format!("expected tuple of length {expected}, got {actual}"),
                            ));
                        }
                        return Ok(());
                    }
                    return Err(expected_byte_error(scanner));
                }
                if scanner.consume_byte(b']') {
                    let _ = self.state.frames.pop();
                    if expected != 0 {
                        return Err(self.value_refused(
                            node_id,
                            &format!("expected tuple of length {expected}, got 0"),
                        ));
                    }
                    return Ok(());
                }
                *need_comma = true;
                let Some(&child) = items.first() else {
                    let _ = self.state.frames.pop();
                    return Err(self.value_refused(node_id, "expected tuple of length 0"));
                };
                self.enter_node(scanner, child)
            }
            CheckFrame::Map {
                key_node,
                val_node,
                key_is_plain_str,
                entry_pos,
                key_mark,
                key_span_start,
                cur_key,
                order,
                need_comma,
            } => {
                let (kn, vn, plain_str) = (*key_node, *val_node, *key_is_plain_str);
                if *need_comma {
                    if !scanner.consume_byte(b',') {
                        if scanner.consume_byte(b'}') {
                            let flagged = order.flagged;
                            let start = order.obj_start;
                            let end = scanner.pos();
                            let mark = *key_mark;
                            let span_start = *key_span_start;
                            let _ = self.state.frames.pop();
                            if flagged {
                                self.push_key_order_hazard(input, start..end, span_start);
                            }
                            self.state.open_obj_keys.truncate(span_start);
                            self.state.keys.exit(mark);
                            return Ok(());
                        }
                        return Err(expected_byte_error(scanner));
                    }
                } else if scanner.consume_byte(b'}') {
                    let mark = *key_mark;
                    let span_start = *key_span_start;
                    let _ = self.state.frames.pop();
                    self.state.open_obj_keys.truncate(span_start);
                    self.state.keys.exit(mark);
                    return Ok(());
                } else {
                    *need_comma = true;
                }
                scanner.skip_ws();
                let key_pos = scanner.pos();
                let span = scanner
                    .scan_key_span(&mut self.state.keys.arena)
                    .map_err(|e| strict_error_to_check(&e))?;
                let key_str = self.state.keys.span_str(input, span);
                if self.state.mode == CheckMode::UserValue && is_engine_key(key_str) {
                    return Err(strict_error_to_check(&StrictJsonError::EngineKey {
                        offset: key_pos,
                    }));
                }
                order.observe_key(key_str);
                if !self.state.keys.insert(key_mark, input, span) {
                    return Err(strict_error_to_check(&StrictJsonError::DuplicateKey {
                        offset: key_pos,
                    }));
                }
                self.state.open_obj_keys.push(span);
                let pos_idx = *entry_pos;
                *entry_pos += 1;
                *cur_key = span;
                if !scanner.consume_byte(b':') {
                    return Err(expected_byte_error(scanner));
                }
                if !plain_str {
                    let key_owned = self.state.keys.span_str(input, span).to_owned();
                    let key_json = serde_json::to_string(&key_owned).unwrap_or_default();
                    let mut ks = StrictScanner::new(key_json.as_bytes());
                    let mut sub_state =
                        CheckEngineState::new(self.state.mode, HazardSink::Vec(Vec::new()));
                    let mut sub = ByteChecker {
                        plan: self.plan,
                        state: &mut sub_state,
                    };
                    if let Err(mut fail) = sub.check_root(&mut ks, kn) {
                        let mut segs = Vec::new();
                        for f in &self.state.frames[..self.state.frames.len() - 1] {
                            push_safe_seg(&mut segs, f, self.plan);
                        }
                        segs.push(SafePathSeg::KeyOfEntry(pos_idx));
                        fail.path = format_safe_path(&segs);
                        return Err(fail);
                    }
                }
                self.enter_node(scanner, vn)
            }
            CheckFrame::Record { .. } => self.step_record_frame(scanner),
            CheckFrame::AnyArray {
                index,
                emit_integral_float,
                need_comma,
            } => {
                let emit_if = *emit_integral_float;
                if *need_comma {
                    if scanner.consume_byte(b',') {
                        *index += 1;
                        return self.enter_any(scanner, emit_if);
                    }
                    if scanner.consume_byte(b']') {
                        let _ = self.state.frames.pop();
                        return Ok(());
                    }
                    return Err(expected_byte_error(scanner));
                }
                if scanner.consume_byte(b']') {
                    let _ = self.state.frames.pop();
                    return Ok(());
                }
                *need_comma = true;
                self.enter_any(scanner, emit_if)
            }
            CheckFrame::AnyObject {
                entry_pos,
                key_mark,
                key_span_start,
                cur_key,
                obj_start,
                has_index_key,
                emit_integral_float,
                need_comma,
            } => {
                let emit_if = *emit_integral_float;
                if *need_comma {
                    if !scanner.consume_byte(b',') {
                        if scanner.consume_byte(b'}') {
                            let flagged = *has_index_key;
                            let start = *obj_start;
                            let end = scanner.pos();
                            let mark = *key_mark;
                            let span_start = *key_span_start;
                            let _ = self.state.frames.pop();
                            if flagged {
                                self.push_key_order_hazard(input, start..end, span_start);
                            }
                            self.state.open_obj_keys.truncate(span_start);
                            self.state.keys.exit(mark);
                            return Ok(());
                        }
                        return Err(expected_byte_error(scanner));
                    }
                } else if scanner.consume_byte(b'}') {
                    let mark = *key_mark;
                    let span_start = *key_span_start;
                    let _ = self.state.frames.pop();
                    self.state.open_obj_keys.truncate(span_start);
                    self.state.keys.exit(mark);
                    return Ok(());
                } else {
                    *need_comma = true;
                }
                scanner.skip_ws();
                let key_pos = scanner.pos();
                let span = scanner
                    .scan_key_span(&mut self.state.keys.arena)
                    .map_err(|e| strict_error_to_check(&e))?;
                let key_str = self.state.keys.span_str(input, span);
                if self.state.mode == CheckMode::UserValue && is_engine_key(key_str) {
                    return Err(strict_error_to_check(&StrictJsonError::EngineKey {
                        offset: key_pos,
                    }));
                }
                if !*has_index_key && is_ecmascript_array_index(key_str).is_some() {
                    *has_index_key = true;
                }
                if !self.state.keys.insert(key_mark, input, span) {
                    return Err(strict_error_to_check(&StrictJsonError::DuplicateKey {
                        offset: key_pos,
                    }));
                }
                self.state.open_obj_keys.push(span);
                *entry_pos += 1;
                *cur_key = span;
                if !scanner.consume_byte(b':') {
                    return Err(expected_byte_error(scanner));
                }
                self.enter_any(scanner, emit_if)
            }
        }
    }

    fn step_record_frame(&mut self, scanner: &mut StrictScanner<'_>) -> Result<(), CheckFailure> {
        let Some(CheckFrame::Record {
            node,
            need_comma,
            entry_pos,
            cur_field_idx,
            ..
        }) = self.state.frames.last_mut()
        else {
            unreachable!("expected Record frame");
        };
        let field_before = cur_field_idx.take();
        let (node_id, need_comma, entry_pos) = (*node, *need_comma, *entry_pos);

        let is_end = if need_comma {
            if scanner.consume_byte(b',') {
                false
            } else if scanner.consume_byte(b'}') {
                true
            } else {
                return Err(expected_byte_error(scanner));
            }
        } else if scanner.consume_byte(b'}') {
            true
        } else {
            if let Some(CheckFrame::Record { need_comma: nc, .. }) = self.state.frames.last_mut() {
                *nc = true;
            }
            false
        };

        if is_end {
            let Some(CheckFrame::Record {
                node,
                seen,
                deferred_err,
                ..
            }) = self.state.frames.pop()
            else {
                unreachable!("Record frame");
            };
            let CompiledNode::Record(rec) = &self.plan.nodes[node] else {
                unreachable!("Record node");
            };
            let deferred_fidx = deferred_err.as_ref().map(|(fi, _)| *fi);
            if !rec.allow_missing {
                for (i, f) in rec.fields.iter().enumerate() {
                    if deferred_fidx.is_some_and(|df| i >= df) {
                        break;
                    }
                    if f.required && !seen.is_set(i) {
                        return Err(CheckFailure {
                            code: CheckFailureCode::MemberMissing,
                            path: self.safe_path(),
                            reason: format!("{} missing required member '{}'", rec.name, f.name),
                            node_id: Some(node),
                            member: Some(f.name.clone()),
                            ambiguous: false,
                            byte_offset: None,
                        });
                    }
                }
            }
            if let Some((_, err)) = deferred_err {
                return Err(err);
            }
            return Ok(());
        }

        scanner.skip_ws();
        let key_pos = scanner.pos();
        let key_cow = scanner
            .scan_str(&mut self.state.scratch)
            .map_err(|e| strict_error_to_check(&e))?;
        if self.state.mode == CheckMode::UserValue && is_engine_key(&key_cow) {
            return Err(strict_error_to_check(&StrictJsonError::EngineKey {
                offset: key_pos,
            }));
        }

        let CompiledNode::Record(rec) = &self.plan.nodes[node_id] else {
            unreachable!("Record node");
        };
        // Fast path for canonical JSON where keys appear in exact declaration order.
        let found_idx = if entry_pos < rec.fields.len()
            && rec.fields[entry_pos].name.as_str() == key_cow.as_ref()
        {
            Some(entry_pos)
        } else {
            rec.lookup(&key_cow)
        };
        let Some(fidx) = found_idx else {
            let mut segs = Vec::new();
            for f in &self.state.frames[..self.state.frames.len() - 1] {
                push_safe_seg(&mut segs, f, self.plan);
            }
            segs.push(SafePathSeg::Entry(entry_pos));
            return Err(CheckFailure {
                code: CheckFailureCode::MemberNotInType,
                path: format_safe_path(&segs),
                reason: "the member is not named by its type, so it would be dropped".to_owned(),
                node_id: Some(node_id),
                member: None,
                ambiguous: false,
                byte_offset: None,
            });
        };

        if field_before.is_some_and(|before| fidx < before) {
            self.state.other_member_order = true;
        }
        let fnode = rec.fields[fidx].node;
        if !scanner.consume_byte(b':') {
            return Err(expected_byte_error(scanner));
        }
        scanner.skip_ws();
        let val_start = scanner.pos();
        if let Some(CheckFrame::Record {
            seen,
            entry_pos: ep,
            cur_field_idx,
            cur_val_start,
            ..
        }) = self.state.frames.last_mut()
        {
            if seen.is_set(fidx) {
                return Err(strict_error_to_check(&StrictJsonError::DuplicateKey {
                    offset: key_pos,
                }));
            }
            seen.set(fidx);
            *ep += 1;
            *cur_field_idx = Some(fidx);
            *cur_val_start = val_start;
        }
        self.enter_node(scanner, fnode)
    }

    fn check_task_run_ref(
        &mut self,
        scanner: &mut StrictScanner<'_>,
        node_id: NodeId,
    ) -> Result<(), CheckFailure> {
        let input = scanner.bytes();
        if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Object {
            let found = peek_found_name(scanner)?;
            return Err(self.wrong_kind(node_id, "object for TaskRunRef", found));
        }
        self.check_depth()?;
        scanner.set_pos(scanner.pos() + 1);
        let mut seen_id = false;
        let mut seen_name = false;
        let mut mark = self.state.keys.enter();
        let base_depth = self.state.frames.len() + 1;
        let outcome: Result<(), CheckFailure> = (|| {
            if !scanner.consume_byte(b'}') {
                loop {
                    scanner.skip_ws();
                    let kp = scanner.pos();
                    let span = scanner
                        .scan_key_span(&mut self.state.keys.arena)
                        .map_err(|e| strict_error_to_check(&e))?;
                    if self.state.mode == CheckMode::UserValue
                        && is_engine_key(self.state.keys.span_str(input, span))
                    {
                        return Err(strict_error_to_check(&StrictJsonError::EngineKey {
                            offset: kp,
                        }));
                    }
                    if !self.state.keys.insert(&mut mark, input, span) {
                        return Err(strict_error_to_check(&StrictJsonError::DuplicateKey {
                            offset: kp,
                        }));
                    }
                    if !scanner.consume_byte(b':') {
                        return Err(expected_byte_error(scanner));
                    }
                    match self.state.keys.span_bytes(input, span) {
                        b"id" => {
                            seen_id = true;
                            if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))?
                                != JsonKind::String
                            {
                                let found = peek_found_name(scanner)?;
                                return Err(self.wrong_kind(node_id, "str for TaskRunId", found));
                            }
                            let s = scanner
                                .scan_str(&mut self.state.scratch)
                                .map_err(|e| strict_error_to_check(&e))?;
                            if TaskRunIdText::parse(&s).is_err() {
                                return Err(
                                    self.value_refused(node_id, "not the text form of a TaskRunId")
                                );
                            }
                        }
                        b"task_name" => {
                            seen_name = true;
                            match scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? {
                                JsonKind::Null => {
                                    scanner.scan_null().map_err(|e| strict_error_to_check(&e))?;
                                }
                                JsonKind::String => {
                                    scanner
                                        .skip_string()
                                        .map_err(|e| strict_error_to_check(&e))?;
                                }
                                JsonKind::Bool
                                | JsonKind::Number
                                | JsonKind::Array
                                | JsonKind::Object => {
                                    let found = peek_found_name(scanner)?;
                                    return Err(self.wrong_kind(node_id, "str or None", found));
                                }
                            }
                        }
                        _ => {
                            let _ = scanner
                                .skip_value(&mut self.state.keys, self.state.rule, base_depth)
                                .map_err(|e| strict_error_to_check(&e))?;
                        }
                    }
                    if scanner.consume_byte(b',') {
                        continue;
                    }
                    if scanner.consume_byte(b'}') {
                        break;
                    }
                    return Err(expected_byte_error(scanner));
                }
            }
            Ok(())
        })();
        self.state.keys.exit(mark);
        outcome?;
        if !seen_id {
            return Err(CheckFailure {
                code: CheckFailureCode::MemberMissing,
                path: self.safe_path(),
                reason: "TaskRunRef missing required member 'id'".to_owned(),
                node_id: Some(node_id),
                member: Some("id".to_owned()),
                ambiguous: false,
                byte_offset: None,
            });
        }
        if !seen_name {
            return Err(CheckFailure {
                code: CheckFailureCode::MemberMissing,
                path: self.safe_path(),
                reason: "TaskRunRef missing required member 'task_name'".to_owned(),
                node_id: Some(node_id),
                member: Some("task_name".to_owned()),
                ambiguous: false,
                byte_offset: None,
            });
        }
        Ok(())
    }

    fn check_workflow_run_ref(
        &mut self,
        scanner: &mut StrictScanner<'_>,
        node_id: NodeId,
        is_durable: bool,
    ) -> Result<(), CheckFailure> {
        let input = scanner.bytes();
        let cls = if is_durable {
            "DurableRunRef"
        } else {
            "GraphRunRef"
        };
        let expected_form = if is_durable {
            "DURABLE_FUNCTION"
        } else {
            "GRAPH"
        };
        if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Object {
            let found = peek_found_name(scanner)?;
            return Err(self.wrong_kind(node_id, &format!("object for {cls}"), found));
        }
        self.check_depth()?;
        scanner.set_pos(scanner.pos() + 1);
        let (mut seen_id, mut seen_form, mut seen_name, mut seen_ver) =
            (false, false, false, false);
        let mut mark = self.state.keys.enter();
        let base_depth = self.state.frames.len() + 1;
        let outcome: Result<(), CheckFailure> = (|| {
            if !scanner.consume_byte(b'}') {
                loop {
                    scanner.skip_ws();
                    let kp = scanner.pos();
                    let span = scanner
                        .scan_key_span(&mut self.state.keys.arena)
                        .map_err(|e| strict_error_to_check(&e))?;
                    if self.state.mode == CheckMode::UserValue
                        && is_engine_key(self.state.keys.span_str(input, span))
                    {
                        return Err(strict_error_to_check(&StrictJsonError::EngineKey {
                            offset: kp,
                        }));
                    }
                    if !self.state.keys.insert(&mut mark, input, span) {
                        return Err(strict_error_to_check(&StrictJsonError::DuplicateKey {
                            offset: kp,
                        }));
                    }
                    if !scanner.consume_byte(b':') {
                        return Err(expected_byte_error(scanner));
                    }
                    match self.state.keys.span_bytes(input, span) {
                        b"id" => {
                            seen_id = true;
                            if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))?
                                != JsonKind::String
                            {
                                let found = peek_found_name(scanner)?;
                                return Err(self.wrong_kind(
                                    node_id,
                                    "str for WorkflowRunId",
                                    found,
                                ));
                            }
                            let s = scanner
                                .scan_str(&mut self.state.scratch)
                                .map_err(|e| strict_error_to_check(&e))?;
                            if WorkflowRunIdText::parse(&s).is_err() {
                                return Err(self.value_refused(
                                    node_id,
                                    "not the text form of a WorkflowRunId",
                                ));
                            }
                        }
                        b"form" => {
                            seen_form = true;
                            if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))?
                                != JsonKind::String
                            {
                                let found = peek_found_name(scanner)?;
                                return Err(self.wrong_kind(node_id, "str", found));
                            }
                            let s = scanner
                                .scan_str(&mut self.state.scratch)
                                .map_err(|e| strict_error_to_check(&e))?;
                            if s != expected_form {
                                return Err(self.value_refused(
                                    node_id,
                                    &format!(
                                        "a {cls} needs form {expected_form:?}, got another form"
                                    ),
                                ));
                            }
                        }
                        b"workflow_name" => {
                            seen_name = true;
                            match scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? {
                                JsonKind::Null => {
                                    scanner.scan_null().map_err(|e| strict_error_to_check(&e))?;
                                }
                                JsonKind::String => {
                                    scanner
                                        .skip_string()
                                        .map_err(|e| strict_error_to_check(&e))?;
                                }
                                JsonKind::Bool
                                | JsonKind::Number
                                | JsonKind::Array
                                | JsonKind::Object => {
                                    let found = peek_found_name(scanner)?;
                                    return Err(self.wrong_kind(node_id, "str or None", found));
                                }
                            }
                        }
                        b"workflow_version" => {
                            seen_ver = true;
                            match scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? {
                                JsonKind::Null => {
                                    scanner.scan_null().map_err(|e| strict_error_to_check(&e))?;
                                }
                                JsonKind::Number => {
                                    let n = scanner
                                        .scan_number()
                                        .map_err(|e| strict_error_to_check(&e))?;
                                    if n.kind.is_float() {
                                        return Err(self.wrong_kind(
                                            node_id,
                                            "int or None",
                                            "float",
                                        ));
                                    }
                                }
                                JsonKind::Bool
                                | JsonKind::String
                                | JsonKind::Array
                                | JsonKind::Object => {
                                    let found = peek_found_name(scanner)?;
                                    return Err(self.wrong_kind(node_id, "int or None", found));
                                }
                            }
                        }
                        _ => {
                            let _ = scanner
                                .skip_value(&mut self.state.keys, self.state.rule, base_depth)
                                .map_err(|e| strict_error_to_check(&e))?;
                        }
                    }
                    if scanner.consume_byte(b',') {
                        continue;
                    }
                    if scanner.consume_byte(b'}') {
                        break;
                    }
                    return Err(expected_byte_error(scanner));
                }
            }
            Ok(())
        })();
        self.state.keys.exit(mark);
        outcome?;
        for (ok, field) in [
            (seen_id, "id"),
            (seen_form, "form"),
            (seen_name, "workflow_name"),
            (seen_ver, "workflow_version"),
        ] {
            if !ok {
                return Err(CheckFailure {
                    code: CheckFailureCode::MemberMissing,
                    path: self.safe_path(),
                    reason: format!("{cls} missing required member '{field}'"),
                    node_id: Some(node_id),
                    member: Some(field.to_owned()),
                    ambiguous: false,
                    byte_offset: None,
                });
            }
        }
        Ok(())
    }

    #[cold]
    fn push_hazard(&mut self, input: &[u8], kind: JsonParseHazardKind, range: Range<usize>) {
        let place = ValuePlace {
            frames: &self.state.frames,
            plan: self.plan,
            keys: &self.state.keys,
            input,
        };
        match &mut self.state.hazards {
            HazardSink::Vec(out) => out.push(JsonParseHazard {
                kind,
                path: place.path(),
                offset: range.start,
                len: range.len(),
            }),
            HazardSink::Packed { writer, .. } => writer.push(kind, &range, place),
        }
    }

    /// Names the object of `range`, whose keys `JSON.parse` puts into another order. They are the open keys from
    /// `first_key` on.
    #[cold]
    fn push_key_order_hazard(&mut self, input: &[u8], range: Range<usize>, first_key: usize) {
        self.push_hazard(input, JsonParseHazardKind::IndexKeyOrder, range);
        match &mut self.state.hazards {
            HazardSink::Vec(_) => {}
            HazardSink::Packed { writer, .. } => {
                writer.push_key_order(
                    &self.state.open_obj_keys[first_key..],
                    &self.state.keys,
                    input,
                );
            }
        }
    }

    #[cold]
    fn wrong_kind(&self, node_id: NodeId, expected: &str, found: &str) -> CheckFailure {
        CheckFailure {
            code: CheckFailureCode::WrongKind,
            path: self.safe_path(),
            reason: format!("expected {expected}, got {found}"),
            node_id: Some(node_id),
            member: None,
            ambiguous: false,
            byte_offset: None,
        }
    }

    #[cold]
    fn value_refused(&self, node_id: NodeId, reason: &str) -> CheckFailure {
        CheckFailure {
            code: CheckFailureCode::ValueRefused,
            path: self.safe_path(),
            reason: reason.to_owned(),
            node_id: Some(node_id),
            member: None,
            ambiguous: false,
            byte_offset: None,
        }
    }
}

fn push_safe_seg(segs: &mut Vec<SafePathSeg>, f: &CheckFrame, plan: &CompiledTypePlan) {
    match f {
        CheckFrame::Array { index, .. }
        | CheckFrame::Tuple { index, .. }
        | CheckFrame::AnyArray { index, .. } => segs.push(SafePathSeg::Index(*index)),
        CheckFrame::Map { entry_pos, .. } | CheckFrame::AnyObject { entry_pos, .. } => {
            segs.push(SafePathSeg::Entry(entry_pos.saturating_sub(1)));
        }
        CheckFrame::Record {
            node,
            cur_field_idx,
            ..
        } => {
            if let (Some(idx), CompiledNode::Record(rec)) = (*cur_field_idx, &plan.nodes[*node]) {
                segs.push(SafePathSeg::Field(rec.fields[idx].name.clone()));
            }
        }
    }
}

#[cold]
fn expected_byte_error(scanner: &mut StrictScanner<'_>) -> CheckFailure {
    let reason = match scanner.peek_byte() {
        None => SyntaxReason::UnexpectedEnd,
        Some(_) => SyntaxReason::UnexpectedCharacter,
    };
    strict_error_to_check(&scanner.syntax(reason))
}

#[cold]
pub(super) fn strict_error_to_check(err: &StrictJsonError) -> CheckFailure {
    let (code, byte_offset) = match err {
        StrictJsonError::Empty => (CheckFailureCode::BytesNotJson, Some(0)),
        StrictJsonError::Syntax { offset, .. } => (CheckFailureCode::BytesNotJson, Some(*offset)),
        StrictJsonError::NotUtf8 { offset } => (CheckFailureCode::NotUtf8, Some(*offset)),
        StrictJsonError::NonStandardConstant { offset, .. } => {
            (CheckFailureCode::NonStandardConstant, Some(*offset))
        }
        StrictJsonError::IntegerTooLong { offset, .. } => {
            (CheckFailureCode::IntegerTooLong, Some(*offset))
        }
        StrictJsonError::NonFiniteFloat { offset } => {
            (CheckFailureCode::NonFiniteFloat, Some(*offset))
        }
        StrictJsonError::LoneSurrogate { offset } => {
            (CheckFailureCode::LoneSurrogate, Some(*offset))
        }
        StrictJsonError::TooDeep { .. } => (CheckFailureCode::TooDeep, None),
        StrictJsonError::EngineKey { offset } => (CheckFailureCode::EngineKey, Some(*offset)),
        StrictJsonError::DuplicateKey { offset } => (CheckFailureCode::DuplicateKey, Some(*offset)),
    };
    CheckFailure {
        code,
        path: String::new(),
        reason: err.to_string(),
        node_id: None,
        member: None,
        ambiguous: false,
        byte_offset,
    }
}

fn peek_found_name(scanner: &mut StrictScanner<'_>) -> Result<&'static str, CheckFailure> {
    let saved = scanner.pos();
    let kind = scanner.peek_kind().map_err(|e| strict_error_to_check(&e))?;
    if kind != JsonKind::Number {
        return Ok(kind.found_name(false));
    }
    let num = scanner
        .scan_number()
        .map_err(|e| strict_error_to_check(&e))?;
    scanner.set_pos(saved);
    Ok(num.kind.found_name())
}

fn peek_kind_bit(scanner: &mut StrictScanner<'_>, kind: JsonKind) -> Result<u8, CheckFailure> {
    match kind {
        JsonKind::Null => Ok(KIND_NULL),
        JsonKind::Bool => Ok(KIND_BOOL),
        JsonKind::String => Ok(KIND_STR),
        JsonKind::Array => Ok(KIND_ARRAY),
        JsonKind::Object => Ok(KIND_OBJECT),
        JsonKind::Number => {
            let saved = scanner.pos();
            let num = scanner
                .scan_number()
                .map_err(|e| strict_error_to_check(&e))?;
            scanner.set_pos(saved);
            Ok(if num.kind.is_float() {
                KIND_FLOAT
            } else {
                KIND_INT
            })
        }
    }
}

/// The reason of a refused object: it names the members of the union, and no
/// value of the object. Pure.
fn no_member_reason(members: &[CompiledUnionMember]) -> String {
    const NO_MEMBER: &str = "no record union member matched object";
    if members.is_empty() {
        return NO_MEMBER.to_owned();
    }
    let names: Vec<&str> = members.iter().map(|member| member.name.as_str()).collect();
    format!("{NO_MEMBER}; members: {}", names.join(", "))
}

enum FastDiscriminantOutcome {
    Matched(NodeId),
    NoMatch,
    Fallback,
}

/// Single-pass fast discriminant check for `record_union` when the first key of
/// the object is the shared disjoint string discriminant field (e.g. `"kind"`).
fn try_fast_record_discriminant(
    scanner: &mut StrictScanner<'_>,
    fd: &FastRecordDiscriminant,
    scratch: &mut Vec<u8>,
) -> FastDiscriminantOutcome {
    scanner.set_pos(scanner.pos() + 1); // skip '{'
    scanner.skip_ws();
    let bytes = scanner.bytes();
    let pos = scanner.pos();
    let field_bytes = fd.field.as_bytes();
    // Fast unescaped match of `"<field>"`:
    let key_end = pos + 1 + field_bytes.len();
    if key_end >= bytes.len()
        || bytes[pos] != b'"'
        || bytes[key_end] != b'"'
        || &bytes[pos + 1..key_end] != field_bytes
    {
        return FastDiscriminantOutcome::Fallback;
    }
    scanner.set_pos(key_end + 1);
    if !scanner.consume_byte(b':') {
        return FastDiscriminantOutcome::Fallback;
    }
    if scanner.peek_byte() != Some(b'"') {
        return FastDiscriminantOutcome::Fallback;
    }
    let Ok(val) = scanner.scan_str(scratch) else {
        return FastDiscriminantOutcome::Fallback;
    };
    for (lit, node_id) in &fd.by_str {
        if lit.as_str() == val.as_ref() {
            return FastDiscriminantOutcome::Matched(*node_id);
        }
    }
    FastDiscriminantOutcome::NoMatch
}

/// Whether a value is one of the literals of a set.
pub(super) enum LiteralMatch {
    No,
    Yes,
    /// It is the literal 0, and its text is `-0`, which stands in the range.
    YesNegZero(Range<usize>),
}

impl LiteralMatch {
    const fn of(is_literal: bool) -> Self {
        match is_literal {
            true => Self::Yes,
            false => Self::No,
        }
    }
}

pub(super) fn check_literal_set(
    scanner: &mut StrictScanner<'_>,
    key_tracker: &mut KeyTracker,
    scratch: &mut Vec<u8>,
    set: &CompiledLiteralSet,
    allow_int_for_float: bool,
    rule: TextRule,
    base_depth: usize,
) -> Result<LiteralMatch, CheckFailure> {
    let is_literal = match scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? {
        JsonKind::Null => {
            scanner.scan_null().map_err(|e| strict_error_to_check(&e))?;
            set.has_null
        }
        JsonKind::Bool => match scanner.scan_bool().map_err(|e| strict_error_to_check(&e))? {
            true => set.has_true,
            false => set.has_false,
        },
        JsonKind::String => {
            let text = scanner
                .scan_str(scratch)
                .map_err(|e| strict_error_to_check(&e))?;
            set.strs.contains(text.as_ref())
        }
        JsonKind::Number => return number_literal(scanner, set, allow_int_for_float),
        JsonKind::Array | JsonKind::Object => {
            let range = scanner
                .skip_value(key_tracker, rule, base_depth)
                .map_err(|e| strict_error_to_check(&e))?;
            let raw = std::str::from_utf8(&scanner.bytes()[range]).unwrap_or("");
            set.json_canonicals.contains(raw)
        }
    };
    Ok(LiteralMatch::of(is_literal))
}

/// [`check_literal_set`] of a number. `-0` is the integer 0.
fn number_literal(
    scanner: &mut StrictScanner<'_>,
    set: &CompiledLiteralSet,
    allow_int_for_float: bool,
) -> Result<LiteralMatch, CheckFailure> {
    let number = scanner
        .scan_number()
        .map_err(|e| strict_error_to_check(&e))?;
    Ok(match number.kind {
        NumKind::Float(value) => LiteralMatch::of(set.floats.contains(&value)),
        NumKind::U64(_) | NumKind::BigInt(_) => LiteralMatch::of(set.ints.contains(number.lexeme)),
        NumKind::I64(value) => {
            let is_negative_zero = value == 0 && number.lexeme.starts_with('-');
            let integer = if is_negative_zero { "0" } else { number.lexeme };
            let is_literal = set.ints.contains(integer)
                || (allow_int_for_float && set.floats.contains(&(value as f64)));
            match is_literal && is_negative_zero {
                true => LiteralMatch::YesNegZero(number.range),
                false => LiteralMatch::of(is_literal),
            }
        }
    })
}

// --- Shared zero-allocation byte-level scalar format validators ---

const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_DAY: i64 = 86_400_000_000;
/// `0001-01-01T00:00:00.000000Z` in microseconds since 1970-01-01T00:00:00Z.
const FIRST_INSTANT_MICROS: i64 = -62_135_596_800_000_000;
/// `9999-12-31T23:59:59.999999Z` in microseconds since 1970-01-01T00:00:00Z.
const LAST_INSTANT_MICROS: i64 = 253_402_300_799_999_999;

const B64_VALID: [bool; 256] = {
    let mut t = [false; 256];
    let alpha = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut i = 0;
    while i < 64 {
        t[alpha[i] as usize] = true;
        i += 1;
    }
    t
};

fn validate_base64_str(text: &str) -> Result<(), &'static str> {
    let b = text.as_bytes();
    if !b.is_ascii() {
        return Err("invalid base64 bytes: a character that is not ASCII");
    }
    let len = b.len();
    if len == 0 {
        return Ok(());
    }
    if !len.is_multiple_of(4) {
        return Err("invalid base64 bytes: Incorrect padding");
    }
    let pad = if b[len - 1] == b'=' {
        if b[len - 2] == b'=' {
            2
        } else {
            1
        }
    } else {
        0
    };
    for &ch in &b[..len - pad] {
        if !B64_VALID[usize::from(ch)] {
            return Err("invalid base64 bytes: Only base64 data is allowed");
        }
    }
    Ok(())
}

#[inline]
fn validate_uuid_hyphenated(text: &str) -> bool {
    let b = text.as_bytes();
    if b.len() != 36 || b[8] != b'-' || b[13] != b'-' || b[18] != b'-' || b[23] != b'-' {
        return false;
    }
    for (i, &ch) in b.iter().enumerate() {
        if i == 8 || i == 13 || i == 18 || i == 23 {
            continue;
        }
        if !ch.is_ascii_hexdigit() {
            return false;
        }
    }
    true
}

#[inline]
fn parse_ascii_2(b: &[u8], i: usize) -> Option<u8> {
    let d0 = b[i].wrapping_sub(b'0');
    let d1 = b[i + 1].wrapping_sub(b'0');
    if d0 < 10 && d1 < 10 {
        Some(d0 * 10 + d1)
    } else {
        None
    }
}

#[inline]
fn parse_ascii_4(b: &[u8], i: usize) -> Option<i32> {
    let d0 = b[i].wrapping_sub(b'0');
    let d1 = b[i + 1].wrapping_sub(b'0');
    let d2 = b[i + 2].wrapping_sub(b'0');
    let d3 = b[i + 3].wrapping_sub(b'0');
    if d0 < 10 && d1 < 10 && d2 < 10 && d3 < 10 {
        Some(i32::from(d0) * 1000 + i32::from(d1) * 100 + i32::from(d2) * 10 + i32::from(d3))
    } else {
        None
    }
}

#[inline]
const fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

#[inline]
const fn days_in_month(year: i32, month: u8) -> u8 {
    match month {
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

#[inline]
const fn days_from_civil(year: i32, month: u8, day: u8) -> i64 {
    let y = (if month <= 2 { year - 1 } else { year }) as i64;
    let m = month as i64;
    let d = day as i64;
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

#[inline]
fn parse_iso_date_bytes(b: &[u8]) -> Option<(i32, u8, u8)> {
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let year = parse_ascii_4(b, 0)?;
    let month = parse_ascii_2(b, 5)?;
    let day = parse_ascii_2(b, 8)?;
    if !(1..=9999).contains(&year)
        || !(1..=12).contains(&month)
        || day < 1
        || day > days_in_month(year, month)
    {
        return None;
    }
    Some((year, month, day))
}

#[inline]
fn parse_iso_time_bytes(b: &[u8]) -> Option<(u8, u8, u8, u32)> {
    let len = b.len();
    if len < 5 || b[2] != b':' {
        return None;
    }
    let hour = parse_ascii_2(b, 0)?;
    let minute = parse_ascii_2(b, 3)?;
    if hour > 23 || minute > 59 {
        return None;
    }
    if len == 5 {
        return Some((hour, minute, 0, 0));
    }
    if len < 8 || b[5] != b':' {
        return None;
    }
    let second = parse_ascii_2(b, 6)?;
    if second > 59 {
        return None;
    }
    if len == 8 {
        return Some((hour, minute, second, 0));
    }
    if b[8] != b'.' {
        return None;
    }
    let frac_len = len - 9;
    if !(1..=6).contains(&frac_len) {
        return None;
    }
    let mut micros = 0u32;
    let mut scale = 100_000u32;
    for &ch in &b[9..] {
        let d = ch.wrapping_sub(b'0');
        if d >= 10 {
            return None;
        }
        micros += u32::from(d) * scale;
        scale /= 10;
    }
    Some((hour, minute, second, micros))
}

#[inline]
fn validate_iso_datetime(text: &str) -> Result<(), &'static str> {
    let b = text.as_bytes();
    let len = b.len();
    if len < 17 || b[10] != b'T' {
        return Err("not an ISO datetime");
    }
    let Some((year, month, day)) = parse_iso_date_bytes(&b[..10]) else {
        return Err("not an ISO datetime");
    };
    let (time_slice, offset_micros) = if b[len - 1] == b'Z' {
        (&b[11..len - 1], 0i64)
    } else if len >= 22 && (b[len - 6] == b'+' || b[len - 6] == b'-') && b[len - 3] == b':' {
        let (Some(oh), Some(om)) = (parse_ascii_2(b, len - 5), parse_ascii_2(b, len - 2)) else {
            return Err("not an ISO datetime");
        };
        if oh > 23 || om > 59 {
            return Err("not an ISO datetime");
        }
        let mag = (i64::from(oh) * 3600 + i64::from(om) * 60) * MICROS_PER_SECOND;
        let off = if b[len - 6] == b'-' { -mag } else { mag };
        (&b[11..len - 6], off)
    } else {
        if parse_iso_time_bytes(&b[11..]).is_some() {
            return Err("datetime must be timezone-aware");
        }
        return Err("not an ISO datetime");
    };
    let Some((hour, minute, second, micros)) = parse_iso_time_bytes(time_slice) else {
        return Err("not an ISO datetime");
    };
    let local = days_from_civil(year, month, day) * MICROS_PER_DAY
        + (i64::from(hour) * 3600 + i64::from(minute) * 60 + i64::from(second)) * MICROS_PER_SECOND
        + i64::from(micros);
    let utc = local - offset_micros;
    if !(FIRST_INSTANT_MICROS..=LAST_INSTANT_MICROS).contains(&utc) {
        return Err("datetime outside years 1 to 9999");
    }
    Ok(())
}

#[inline]
fn validate_iso_date(text: &str) -> bool {
    parse_iso_date_bytes(text.as_bytes()).is_some()
}

#[inline]
fn validate_iso_time(text: &str) -> bool {
    parse_iso_time_bytes(text.as_bytes()).is_some()
}

#[inline]
fn validate_plain_datetime(text: &str) -> bool {
    let b = text.as_bytes();
    b.len() >= 16
        && b[10] == b'T'
        && parse_iso_date_bytes(&b[..10]).is_some()
        && parse_iso_time_bytes(&b[11..]).is_some()
}

fn validate_decimal_str(text: &str) -> bool {
    let b = text.as_bytes();
    let len = b.len();
    if len == 0 {
        return false;
    }
    let mut i = 0usize;
    if b[i] == b'+' || b[i] == b'-' {
        i += 1;
    }
    let mut digits = 0usize;
    while i < len && b[i].is_ascii_digit() {
        i += 1;
        digits += 1;
    }
    if i < len && b[i] == b'.' {
        i += 1;
        while i < len && b[i].is_ascii_digit() {
            i += 1;
            digits += 1;
        }
    }
    if digits == 0 {
        return false;
    }
    if i < len && (b[i] == b'e' || b[i] == b'E') {
        i += 1;
        if i < len && (b[i] == b'+' || b[i] == b'-') {
            i += 1;
        }
        let exp_start = i;
        while i < len && b[i].is_ascii_digit() {
            i += 1;
        }
        if i == exp_start {
            return false;
        }
    }
    i == len
}

fn validate_opaque_id(kind: OpaqueIdKind, text: &str) -> bool {
    match kind {
        OpaqueIdKind::TaskRunId => TaskRunIdText::parse(text).is_ok(),
        OpaqueIdKind::WorkflowRunId => WorkflowRunIdText::parse(text).is_ok(),
        OpaqueIdKind::QuarantineId => QuarantineIdText::parse(text).is_ok(),
        OpaqueIdKind::WorkerId => WorkerIdText::parse(text).is_ok(),
        OpaqueIdKind::ChildProcessIncidentId => ChildProcessIncidentIdText::parse(text).is_ok(),
        OpaqueIdKind::FeedPosition => FeedPositionText::parse(text).is_ok(),
        OpaqueIdKind::ChangeToken => ChangeTokenText::parse(text).is_ok(),
        OpaqueIdKind::PageCursor => PageCursorText::parse(text).is_ok(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_order_plan() -> CompiledTypePlan {
        let desc = r#"{
            "root": 0,
            "nodes": [
                {
                    "kind": "record",
                    "name": "Order",
                    "fields": [
                        {"name": "order_id", "node": 1, "required": true},
                        {"name": "price", "node": 2, "required": true},
                        {"name": "payment", "node": 3, "required": true},
                        {"name": "meta", "node": 6, "required": true}
                    ]
                },
                {"kind": "int", "range": "i64"},
                {"kind": "decimal"},
                {
                    "kind": "record_union",
                    "members": [
                        {
                            "node": 4,
                            "name": "CardPayment",
                            "fields": ["kind", "last4"],
                            "required": ["kind", "last4"],
                            "literals": [{"name": "kind", "values": [{"kind": "str", "value": "card"}]}]
                        },
                        {
                            "node": 5,
                            "name": "WalletPayment",
                            "fields": ["kind", "provider"],
                            "required": ["kind", "provider"],
                            "literals": [{"name": "kind", "values": [{"kind": "str", "value": "wallet"}]}]
                        }
                    ]
                },
                {
                    "kind": "record",
                    "name": "CardPayment",
                    "fields": [
                        {"name": "kind", "node": 7, "required": true, "is_literal": true},
                        {"name": "last4", "node": 9, "required": true}
                    ]
                },
                {
                    "kind": "record",
                    "name": "WalletPayment",
                    "fields": [
                        {"name": "kind", "node": 8, "required": true, "is_literal": true},
                        {"name": "provider", "node": 9, "required": true}
                    ]
                },
                {"kind": "map", "key": 9, "value": 9, "key_is_plain_str": true},
                {"kind": "literal", "values": [{"kind": "str", "value": "card"}]},
                {"kind": "literal", "values": [{"kind": "str", "value": "wallet"}]},
                {"kind": "str"}
            ]
        }"#;
        CompiledTypePlan::from_json(desc).expect("valid plan")
    }

    #[test]
    fn clean_order_checks_with_zero_hazards() {
        let plan = sample_order_plan();
        let raw = br#"{"order_id":42,"price":"19.99","payment":{"kind":"card","last4":"4242"},"meta":{"source":"web"}}"#;
        let ok = plan.check_bytes(raw, CheckMode::Stored).expect("valid");
        assert!(ok.hazards.is_empty());
        let packed = plan
            .check_bytes_packed(raw, CheckMode::Stored, false)
            .expect("valid packed");
        assert!(packed.hazards_buf.is_empty());
        assert!(packed.path_keys.is_empty());
    }

    #[test]
    fn big_int_and_index_key_order_hazards_report_exact_byte_slices() {
        let plan = sample_order_plan();
        let raw = br#"{"order_id":9007199254740993,"price":"19.99","payment":{"kind":"wallet","provider":"pay"},"meta":{"source":"web","1":"first"}}"#;
        let ok = plan.check_bytes(raw, CheckMode::Stored).expect("valid");
        assert_eq!(ok.hazards.len(), 2);
        assert_eq!(ok.hazards[0].kind, JsonParseHazardKind::BigInt);
        assert_eq!(
            ok.hazards[0].path,
            vec![HazardPathSeg::Key("order_id".to_owned())]
        );
        assert_eq!(
            &raw[ok.hazards[0].offset..ok.hazards[0].offset + ok.hazards[0].len],
            b"9007199254740993"
        );
        assert_eq!(ok.hazards[1].kind, JsonParseHazardKind::IndexKeyOrder);
        assert_eq!(
            ok.hazards[1].path,
            vec![HazardPathSeg::Key("meta".to_owned())]
        );
        assert_eq!(
            &raw[ok.hazards[1].offset..ok.hazards[1].offset + ok.hazards[1].len],
            br#"{"source":"web","1":"first"}"#
        );

        let packed = plan
            .check_bytes_packed(raw, CheckMode::Stored, false)
            .expect("packed valid");
        assert!(!packed.hazards_buf.is_empty());
        // Packed stream interns "order_id", "meta", "source", "1".
        assert!(packed.path_keys.contains(&"order_id".to_owned()));
        assert!(packed.path_keys.contains(&"meta".to_owned()));
        assert!(packed.path_keys.contains(&"source".to_owned()));
        assert!(packed.path_keys.contains(&"1".to_owned()));
    }

    #[test]
    fn integral_float_hazard_is_reported_inside_any_node() {
        let plan = CompiledTypePlan::from_json(r#"{"root":0,"nodes":[{"kind":"any"}]}"#)
            .expect("valid plan");
        let raw = br#"{"a":1,"b":1.0,"c":1.5}"#;
        let ok = plan.check_bytes(raw, CheckMode::Stored).expect("valid");
        assert_eq!(ok.hazards.len(), 1);
        assert_eq!(ok.hazards[0].kind, JsonParseHazardKind::IntegralFloat);
        assert_eq!(ok.hazards[0].path, vec![HazardPathSeg::Key("b".to_owned())]);
        assert_eq!(
            &raw[ok.hazards[0].offset..ok.hazards[0].offset + ok.hazards[0].len],
            b"1.0"
        );
        // Packed check with emit_integral_float_in_any = false skips INTEGRAL_FLOAT in plain Any.
        let packed_no_if = plan
            .check_bytes_packed(raw, CheckMode::Stored, false)
            .expect("packed valid");
        assert!(packed_no_if.hazards_buf.is_empty());
        // Packed check with emit_integral_float_in_any = true emits INTEGRAL_FLOAT.
        let packed_with_if = plan
            .check_bytes_packed(raw, CheckMode::Stored, true)
            .expect("packed valid");
        assert!(!packed_with_if.hazards_buf.is_empty());
    }

    #[test]
    fn refuses_duplicate_keys_lone_surrogates_and_unknown_members_without_leaking_values() {
        let plan = sample_order_plan();
        let dup = br#"{"order_id":1,"order_id":2,"price":"1","payment":{"kind":"card","last4":"1234"},"meta":{}}"#;
        let err = plan.check_bytes(dup, CheckMode::Stored).expect_err("dup");
        assert_eq!(err.code, CheckFailureCode::DuplicateKey);

        let surr =
            br#"{"order_id":1,"price":"1","payment":{"kind":"card","last4":"\uD800"},"meta":{}}"#;
        let err = plan
            .check_bytes(surr, CheckMode::Stored)
            .expect_err("surrogate");
        assert_eq!(err.code, CheckFailureCode::LoneSurrogate);

        let extra = br#"{"order_id":1,"secretKey":99,"price":"1","payment":{"kind":"card","last4":"1234"},"meta":{}}"#;
        let err = plan
            .check_bytes(extra, CheckMode::Stored)
            .expect_err("extra");
        assert_eq!(err.code, CheckFailureCode::MemberNotInType);
        assert_eq!(err.path, "[entry 1]");
        assert!(!err.reason.contains("secretKey") && !err.path.contains("secretKey"));
    }

    #[test]
    fn a_record_union_that_refuses_an_object_names_its_members_and_no_value() {
        let plan = sample_order_plan();
        let raw = br#"{"order_id":1,"price":"1","payment":{"kind":"secret-value"},"meta":{}}"#;
        let err = plan
            .check_bytes(raw, CheckMode::Stored)
            .expect_err("no member has this kind");
        assert_eq!(err.code, CheckFailureCode::NoUnionBranch);
        assert_eq!(
            err.reason,
            "no record union member matched object; members: CardPayment, WalletPayment"
        );
    }

    #[test]
    fn unknown_member_on_record_wins_over_earlier_field_type_mismatch() {
        let desc = r#"{
            "root": 0,
            "nodes": [
                {
                    "kind": "record",
                    "name": "Rec",
                    "fields": [{"name": "a", "node": 1, "required": true}]
                },
                {"kind": "float"}
            ]
        }"#;
        let plan = CompiledTypePlan::from_json(desc).expect("plan");
        let err = plan
            .check_bytes(br#"{"a":"x","z":1}"#, CheckMode::Stored)
            .expect_err("extra wins");
        assert_eq!(err.code, CheckFailureCode::MemberNotInType);
        assert_eq!(err.path, "[entry 1]");
    }

    #[test]
    fn ambiguous_record_union_overlap_is_refused() {
        let desc = r#"{
            "root": 0,
            "nodes": [
                {
                    "kind": "record_union",
                    "members": [
                        {"node": 1, "name": "A", "fields": ["path"], "required": ["path"], "literals": []},
                        {"node": 2, "name": "B", "fields": ["path"], "required": ["path"], "literals": []}
                    ]
                },
                {"kind": "record", "name": "A", "fields": [{"name": "path", "node": 3, "required": true}]},
                {"kind": "record", "name": "B", "fields": [{"name": "path", "node": 3, "required": true}]},
                {"kind": "str"}
            ]
        }"#;
        let plan = CompiledTypePlan::from_json(desc).expect("plan");
        let err = plan
            .check_bytes(br#"{"path":"a"}"#, CheckMode::Stored)
            .expect_err("overlap refused");
        assert_eq!(err.code, CheckFailureCode::NoUnionBranch);
        assert!(err.ambiguous);
    }

    #[test]
    fn record_union_missing_field_of_literal_selected_member_names_member() {
        let plan = sample_order_plan();
        let raw = br#"{"order_id":1,"price":"1","payment":{"kind":"card"},"meta":{}}"#;
        let err = plan
            .check_bytes(raw, CheckMode::Stored)
            .expect_err("missing last4");
        assert_eq!(err.code, CheckFailureCode::MemberMissing);
        assert_eq!(err.path, "payment");
        assert_eq!(err.member.as_deref(), Some("last4"));
    }

    #[test]
    fn strict_json_fault_after_type_mismatch_reports_first_strict_fault() {
        let plan = sample_order_plan();
        let raw = br#"{"order_id":"bad","price":"1","payment":{"kind":"card","last4":"1234"},"meta":{"k":NaN}}"#;
        let err = plan.check_bytes(raw, CheckMode::Stored).expect_err("NaN");
        assert_eq!(err.code, CheckFailureCode::NonStandardConstant);
        assert_eq!(err.reason, "Non-standard JSON constant is not allowed: NaN");

        let any_plan = CompiledTypePlan::from_json(r#"{"root":0,"nodes":[{"kind":"any"}]}"#)
            .expect("any plan");
        let dup_first = br#"{"value":{"a":1,"a":2},"other":NaN}"#;
        let err = any_plan
            .check_bytes(dup_first, CheckMode::Stored)
            .expect_err("dup first");
        assert_eq!(err.code, CheckFailureCode::DuplicateKey);
        assert_eq!(err.reason, "JSON object repeats the key at byte 16");

        let nan_first = br#"{"value":NaN,"other":{"a":1,"a":2}}"#;
        let err = any_plan
            .check_bytes(nan_first, CheckMode::Stored)
            .expect_err("nan first");
        assert_eq!(err.code, CheckFailureCode::NonStandardConstant);
        assert_eq!(err.reason, "Non-standard JSON constant is not allowed: NaN");
    }

    #[test]
    fn scalar_format_edge_cases_match_strict_client_contract() {
        assert!(validate_iso_datetime("2026-06-01T10:00:00Z").is_ok());
        assert!(validate_iso_datetime("2026-06-01T10:00Z").is_ok());
        assert!(validate_iso_datetime("2026-06-01T10:00:00.123456+02:00").is_ok());
        assert!(validate_iso_datetime("0001-01-01T00:00:00Z").is_ok());
        assert!(validate_iso_datetime("9999-12-31T23:59:59.999999Z").is_ok());
        assert!(validate_iso_datetime("2026-06-01T10:00:00.1234567Z").is_err());
        assert!(validate_iso_datetime("0001-01-01T00:00:00+02:00").is_err());
        assert!(validate_iso_datetime("9999-12-31T23:59:59-02:00").is_err());
        assert!(validate_iso_datetime("2026-06-01T10:00:60Z").is_err());
        assert!(validate_iso_datetime("2026-06-01T10:00:00").is_err());

        assert!(validate_iso_date("2024-02-29"));
        assert!(!validate_iso_date("2026-02-29"));
        assert!(!validate_iso_date("0000-01-01"));
        assert!(!validate_iso_date("20260812"));

        assert!(validate_iso_time("09:10"));
        assert!(validate_iso_time("09:10:12.5"));
        assert!(!validate_iso_time("12:00:00.1234567"));
        assert!(!validate_iso_time("24:00:00"));

        assert!(validate_plain_datetime("2026-08-12T09:10"));
        assert!(validate_plain_datetime("2026-08-12T09:10:12.654321"));
        assert!(!validate_plain_datetime("2026-08-12T09:10:12Z"));

        assert!(validate_uuid_hyphenated(
            "0192f3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6b"
        ));
        assert!(validate_uuid_hyphenated(
            "0192F3B4-5C6D-7E8F-9A0B-1C2D3E4F5A6B"
        ));
        assert!(!validate_uuid_hyphenated(
            "0192f3b45c6d7e8f9a0b1c2d3e4f5a6b"
        ));
        assert!(!validate_uuid_hyphenated(
            "{0192f3b4-5c6d-7e8f-9a0b-1c2d3e4f5a6b}"
        ));
    }

    #[test]
    fn negative_zero_int_reports_hazard_and_matches_zero_in_int_enum() {
        let int_plan = CompiledTypePlan::from_json(
            r#"{"root":0,"nodes":[{"kind":"int","range":"safe_i53"}]}"#,
        )
        .expect("int plan");
        let ok = int_plan
            .check_bytes(b"-0", CheckMode::Stored)
            .expect("-0 int valid");
        assert_eq!(ok.hazards.len(), 1);
        assert_eq!(ok.hazards[0].kind, JsonParseHazardKind::NegativeZeroInt);

        let enum_plan = CompiledTypePlan::from_json(
            r#"{"root":0,"nodes":[{"kind":"enum","name":"E","values":[{"kind":"int","value":"0"},{"kind":"int","value":"1"}]}]}"#,
        )
        .expect("enum plan");
        let ok_e = enum_plan
            .check_bytes(b"-0", CheckMode::Stored)
            .expect("-0 enum valid");
        assert_eq!(ok_e.hazards.len(), 1);
        assert_eq!(ok_e.hazards[0].kind, JsonParseHazardKind::NegativeZeroInt);
    }

    #[test]
    fn recursive_section_respects_200_user_and_300_stored_depth_bounds() {
        let desc = r#"{
            "root": 0,
            "nodes": [
                {
                    "kind": "record",
                    "name": "Section",
                    "fields": [{"name": "child", "node": 1, "required": true}]
                },
                {"kind": "optional", "inner": 0}
            ]
        }"#;
        let plan = CompiledTypePlan::from_json(desc).expect("recursive plan");
        let make_nested = |levels: usize| -> Vec<u8> {
            let mut s = String::from("null");
            for _ in 0..levels {
                s = format!(r#"{{"child":{s}}}"#);
            }
            s.into_bytes()
        };
        let at_200 = make_nested(200);
        assert!(plan.check_bytes(&at_200, CheckMode::UserValue).is_ok());
        let at_201 = make_nested(201);
        assert_eq!(
            plan.check_bytes(&at_201, CheckMode::UserValue)
                .expect_err("over 200")
                .code,
            CheckFailureCode::TooDeep
        );
        assert!(plan.check_bytes(&at_201, CheckMode::Stored).is_ok());
        let at_301 = make_nested(301);
        assert_eq!(
            plan.check_bytes(&at_301, CheckMode::Stored)
                .expect_err("over 300")
                .code,
            CheckFailureCode::TooDeep
        );
    }

    #[test]
    fn byte_check_stepper_matches_one_shot_packed_check() {
        let plan = Arc::new(sample_order_plan());
        let raw = br#"{"order_id":9007199254740993,"price":"19.99","payment":{"kind":"wallet","provider":"pay"},"meta":{"source":"web","1":"first"}}"#;
        let expected = plan
            .check_bytes_packed(raw, CheckMode::Stored, false)
            .expect("one-shot ok");
        let mut stepper = ByteCheckStepper::new(
            Arc::clone(&plan),
            raw.len(),
            CheckMode::Stored,
            false,
            ParseRanges::Whole,
        );
        loop {
            match stepper.step(raw, Duration::from_nanos(1)) {
                PackedCheckStep::Paused => continue,
                PackedCheckStep::Done(res) => {
                    assert_eq!(res.expect("stepper ok"), expected);
                    break;
                }
            }
        }
    }

    #[test]
    fn a_record_with_its_members_in_another_order_is_named_at_once_and_in_steps() {
        let plan = Arc::new(sample_order_plan());
        let declared = br#"{"order_id":1,"price":"1","payment":{"kind":"wallet","provider":"p"},"meta":{"b":"","a":""}}"#;
        let outer =
            br#"{"price":"1","order_id":1,"payment":{"kind":"wallet","provider":"p"},"meta":{}}"#;
        let inner =
            br#"{"order_id":1,"price":"1","payment":{"provider":"p","kind":"wallet"},"meta":{}}"#;

        for (raw, other) in [
            (&declared[..], false),
            (&outer[..], true),
            (&inner[..], true),
        ] {
            let at_once = plan
                .check_bytes_packed(raw, CheckMode::Stored, false)
                .expect("at once");
            let in_steps = splits_of(&plan, raw, raw.len(), Duration::ZERO);

            assert_eq!(at_once.other_member_order, other);
            assert_eq!(in_steps.other_member_order, other);
        }
    }

    /// The splits of `raw` for ranges of at most `range_maximum` bytes. `budget` decides how often the check pauses.
    fn splits_of(
        plan: &Arc<CompiledTypePlan>,
        raw: &[u8],
        range_maximum: usize,
        budget: Duration,
    ) -> PackedCheckOk {
        let ranges =
            ParseRanges::AtMost(std::num::NonZeroUsize::new(range_maximum).expect("not zero"));
        let mut stepper = ByteCheckStepper::new(
            Arc::clone(plan),
            raw.len(),
            CheckMode::Stored,
            false,
            ranges,
        );
        loop {
            if let PackedCheckStep::Done(res) = stepper.step(raw, budget) {
                return res.expect("the text fits the plan");
            }
        }
    }

    #[test]
    fn a_split_names_its_place_and_the_open_containers() {
        let plan = Arc::new(sample_order_plan());
        let raw = br#"{"order_id":1,"price":"19.99","payment":{"kind":"wallet","provider":"a provider of 40 characters in all......"},"meta":{"k":"v","l":"w"}}"#;
        let checked = splits_of(&plan, raw, 80, Duration::from_secs(1));
        let provider = raw.windows(3).position(|w| w == b"\"a ").expect("provider");
        let provider_end = raw.windows(2).position(|w| w == b"\"}").expect("end") + 1;
        let key = |name: &str| -> u32 {
            let found = checked.path_keys.iter().position(|k| k == name);
            u32::try_from(found.expect("an interned key")).expect("small")
        };
        let at = |place: usize| u32::try_from(place).expect("small");

        // The comma after `"kind":"wallet"` ends a range of 40 bytes; the long string then stands alone.
        let comma = raw.windows(2).position(|w| w == b",\"").expect("comma");
        assert!(comma < 40, "the first comma leaves the range open");
        let after_kind = provider - "\"provider\":".len() - 1;
        assert_eq!(
            checked.splits,
            [
                vec![0, at(after_kind), 2, 1, key("payment"), 2],
                vec![
                    1,
                    at(provider),
                    at(provider_end),
                    2,
                    1,
                    key("payment"),
                    1,
                    key("provider")
                ],
            ]
            .concat(),
        );
    }

    #[test]
    fn a_check_that_pauses_gives_the_same_splits() {
        let plan = Arc::new(
            CompiledTypePlan::from_json(r#"{"root":0,"nodes":[{"kind":"any"}]}"#).expect("plan"),
        );
        let row = r#"{"a":[1,2,{"b":"text"}],"c":null}"#;
        let raw = format!("[{}]", vec![row; 5_000].join(","));
        let at_once = splits_of(&plan, raw.as_bytes(), 1_024, Duration::from_secs(60));
        let paused = splits_of(&plan, raw.as_bytes(), 1_024, Duration::from_nanos(1));

        assert!(!at_once.splits.is_empty());
        assert_eq!(at_once, paused);
    }

    /// A union of two records with the literal field `kind`, and of two with no literal field that share `rows`.
    fn late_choice_plan(root: NodeId) -> Arc<CompiledTypePlan> {
        let desc = r#"{
            "root": ROOT,
            "nodes": [
                {"kind": "record_union", "members": [
                    {"node": 2, "name": "A", "fields": ["rows", "kind"], "required": ["rows", "kind"],
                     "literals": [{"name": "kind", "values": [{"kind": "str", "value": "a"}]}]},
                    {"node": 3, "name": "B", "fields": ["rows", "kind"], "required": ["rows", "kind"],
                     "literals": [{"name": "kind", "values": [{"kind": "str", "value": "b"}]}]}
                ]},
                {"kind": "record_union", "members": [
                    {"node": 4, "name": "C", "fields": ["rows", "c"], "required": ["rows"], "literals": []},
                    {"node": 5, "name": "D", "fields": ["rows", "d"], "required": ["rows"], "literals": []}
                ]},
                {"kind": "record", "name": "A", "fields": [
                    {"name": "rows", "node": 6, "required": true}, {"name": "kind", "node": 7, "required": true}]},
                {"kind": "record", "name": "B", "fields": [
                    {"name": "rows", "node": 6, "required": true}, {"name": "kind", "node": 7, "required": true}]},
                {"kind": "record", "name": "C", "fields": [
                    {"name": "rows", "node": 6, "required": true}, {"name": "c", "node": 6, "required": false}]},
                {"kind": "record", "name": "D", "fields": [
                    {"name": "rows", "node": 6, "required": true}, {"name": "d", "node": 6, "required": false}]},
                {"kind": "any"},
                {"kind": "str"}
            ]
        }"#;
        Arc::new(
            CompiledTypePlan::from_json(&desc.replace("ROOT", &root.to_string())).expect("plan"),
        )
    }

    /// The answer of a check that stops at each look at the clock, and how often it stopped. The check in one step gives
    /// the same answer.
    fn answer_and_pauses(
        plan: &Arc<CompiledTypePlan>,
        raw: impl AsRef<[u8]>,
    ) -> (Result<PackedCheckOk, CheckFailure>, usize) {
        let raw = raw.as_ref();
        let mut stepper = ByteCheckStepper::new(
            Arc::clone(plan),
            raw.len(),
            CheckMode::Stored,
            false,
            ParseRanges::Whole,
        );
        let mut pauses = 0;
        loop {
            match stepper.step(raw, Duration::ZERO) {
                PackedCheckStep::Paused => pauses += 1,
                PackedCheckStep::Done(answer) => {
                    assert_eq!(
                        answer,
                        plan.check_bytes_packed(raw, CheckMode::Stored, false)
                    );
                    return (answer, pauses);
                }
            }
        }
    }

    /// `count` rows, so the scan of an object that holds them stops at least once.
    fn rows(count: usize) -> String {
        format!("[{}{{\"n\":0}}]", "0,".repeat(count - 1))
    }

    #[test]
    fn a_union_scan_that_pauses_finds_the_member_by_its_literal() {
        let raw = format!(r#"{{"rows":{},"kind":"b"}}"#, rows(5_000));
        let (answer, pauses) = answer_and_pauses(&late_choice_plan(0), &raw);

        assert!(answer.is_ok());
        assert!(pauses > 0);
    }

    #[test]
    fn a_union_scan_that_pauses_finds_the_member_by_its_names() {
        let raw = format!(r#"{{"rows":{},"d":1}}"#, rows(5_000));
        let (answer, pauses) = answer_and_pauses(&late_choice_plan(1), &raw);

        assert!(answer.is_ok());
        assert!(pauses > 0);
    }

    #[test]
    fn a_union_scan_that_finds_no_member_refuses_the_object() {
        for raw in [
            format!(r#"{{"rows":{},"kind":"c"}}"#, rows(5_000)),
            "{}".to_owned(),
        ] {
            let root = usize::from(raw == "{}");
            let failure = answer_and_pauses(&late_choice_plan(root), &raw)
                .0
                .expect_err("no member");

            assert_eq!(failure.code, CheckFailureCode::NoUnionBranch);
            assert!(!failure.ambiguous);
        }
    }

    #[test]
    fn a_union_scan_that_finds_two_members_refuses_the_object_as_ambiguous() {
        let raw = format!(r#"{{"rows":{}}}"#, rows(5_000));
        let failure = answer_and_pauses(&late_choice_plan(1), &raw)
            .0
            .expect_err("two members");

        assert_eq!(failure.code, CheckFailureCode::NoUnionBranch);
        assert!(failure.ambiguous);
    }

    #[test]
    fn a_union_scan_refuses_a_fault_of_the_text_at_its_place() {
        let rows = rows(5_000);
        for (raw, code) in [
            (
                format!(r#"{{"rows":{rows},"rows":1}}"#),
                CheckFailureCode::DuplicateKey,
            ),
            (
                format!(r#"{{"rows":[{rows},{{"n":1,"n":2}}]}}"#),
                CheckFailureCode::DuplicateKey,
            ),
            (
                format!(r#"{{"rows":{rows} 1}}"#),
                CheckFailureCode::BytesNotJson,
            ),
            (
                format!(r#"{{"rows":{rows}"#),
                CheckFailureCode::BytesNotJson,
            ),
            (
                format!(r#"{{"rows":{}1{}}}"#, "[".repeat(300), "]".repeat(300)),
                CheckFailureCode::TooDeep,
            ),
        ] {
            let failure = answer_and_pauses(&late_choice_plan(0), &raw)
                .0
                .expect_err("a fault");
            let strict =
                check_json_bytes_with(raw.as_bytes(), TextRule::Stored).expect_err("a fault");

            assert_eq!(failure.code, code);
            assert_eq!(failure, strict_error_to_check(&strict));
        }
    }

    /// The scan and the check both go over the values, and each one stops after each 1,024 of them.
    fn any_plan() -> Arc<CompiledTypePlan> {
        let desc = r#"{"root":0,"nodes":[{"kind":"any"}]}"#;
        Arc::new(CompiledTypePlan::from_json(desc).expect("plan"))
    }

    #[test]
    fn a_stepper_reads_a_character_that_stands_in_two_utf8_chunks() {
        let mut text = vec![b'a'; 2 * UTF8_STEP_CHUNK_BYTES];
        text[0] = b'"';
        text[2 * UTF8_STEP_CHUNK_BYTES - 1] = b'"';
        text[UTF8_STEP_CHUNK_BYTES - 1..=UTF8_STEP_CHUNK_BYTES].copy_from_slice("é".as_bytes());

        // The first chunk stops before the character, so the last byte of the text comes in a third chunk.
        assert_eq!(
            answer_and_pauses(&any_plan(), &text),
            (Ok(PackedCheckOk::default()), 2)
        );

        // The first byte of the character alone.
        text[UTF8_STEP_CHUNK_BYTES] = b'a';
        let failure = answer_and_pauses(&any_plan(), &text)
            .0
            .expect_err("no UTF-8 text");

        assert_eq!(failure.code, CheckFailureCode::NotUtf8);
        assert_eq!(failure.byte_offset, Some(UTF8_STEP_CHUNK_BYTES - 1));
    }

    #[test]
    fn a_stepper_refuses_bytes_of_another_length_and_a_step_after_its_answer() {
        let new_stepper =
            || ByteCheckStepper::new(any_plan(), 2, CheckMode::Stored, false, ParseRanges::Whole);
        let refusal_of = |step| match step {
            PackedCheckStep::Done(Err(failure)) => (failure.code, failure.reason),
            other => panic!("the step gave {other:?}"),
        };
        let (mut of_another_length, mut with_its_answer) = (new_stepper(), new_stepper());

        assert_eq!(
            refusal_of(of_another_length.step(b"1", Duration::ZERO)),
            (
                CheckFailureCode::BytesNotJson,
                "the bytes of this step have another length".to_owned()
            )
        );
        assert_eq!(
            with_its_answer.step(b"12", Duration::ZERO),
            PackedCheckStep::Done(Ok(PackedCheckOk::default()))
        );
        assert_eq!(
            refusal_of(with_its_answer.step(b"12", Duration::ZERO)),
            (
                CheckFailureCode::BytesNotJson,
                "the check has given its answer".to_owned()
            )
        );
    }

    /// The lists of a check and of its union scans are made once: a check of 1,000 records has the allocations of a check
    /// of 10. The name of the member stands behind a value with lists and objects, so each record needs a scan.
    #[test]
    fn a_check_allocates_as_often_for_1000_records_as_for_10() {
        use crate::model_test_support::allocator::alloc_count_of_this_thread;

        let member = |name: &str, node: usize| {
            serde_json::json!({
                "node": node, "name": name, "fields": ["note", "kind"], "required": ["note", "kind"],
                "literals": [{"name": "kind", "values": [{"kind": "str", "value": name}]}],
            })
        };
        let record = |name: &str| {
            serde_json::json!({
                "kind": "record", "name": name,
                "fields": [{"name": "note", "node": 4, "required": true}, {"name": "kind", "node": 5, "required": true}],
            })
        };
        let desc = serde_json::json!({
            "root": 0,
            "nodes": [
                {"kind": "array", "item": 1},
                {"kind": "record_union", "members": [member("a", 2), member("b", 3)]},
                record("a"), record("b"), {"kind": "any"}, {"kind": "str"},
            ],
        });
        let plan = CompiledTypePlan::from_json(&desc.to_string()).expect("plan");
        let allocations_for = |records: usize| {
            let row = r#"{"note":[[1],{"x":{"y":[]}}],"kind":"b"}"#;
            let text = format!("[{}]", vec![row; records].join(","));
            let before = alloc_count_of_this_thread();
            let answer = plan.check_bytes_packed(text.as_bytes(), CheckMode::Stored, false);
            let allocations = alloc_count_of_this_thread() - before;

            assert_eq!(answer, Ok(PackedCheckOk::default()));
            allocations
        };

        assert_eq!(allocations_for(1_000), allocations_for(10));
    }

    #[test]
    fn a_union_scan_stops_after_each_slice_of_values() {
        let count = 100 * (STEP_OPS_MASK as usize + 1);
        let raw = format!(r#"{{"rows":{},"kind":"a"}}"#, rows(count));
        let (answer, pauses) = answer_and_pauses(&late_choice_plan(0), &raw);

        assert!(answer.is_ok());
        assert!(pauses >= 200, "{pauses} pauses");
    }

    /// Checking an array of 2,000 nested typed records (including record unions
    /// and maps) allocates constant bounded heap (zero per-record / per-key allocs).
    #[test]
    fn checking_many_typed_orders_uses_constant_heap() {
        use crate::model_test_support::allocator::{
            held_bytes_of_this_thread, peak_bytes_of_this_thread, start_peak_of_this_thread,
        };
        let desc = r#"{
            "root": 0,
            "nodes": [
                {"kind": "array", "item": 1},
                {
                    "kind": "record",
                    "name": "Order",
                    "fields": [
                        {"name": "order_id", "node": 2, "required": true},
                        {"name": "price", "node": 3, "required": true},
                        {"name": "payment", "node": 4, "required": true},
                        {"name": "meta", "node": 7, "required": true}
                    ]
                },
                {"kind": "int", "range": "i64"},
                {"kind": "decimal"},
                {
                    "kind": "record_union",
                    "members": [
                        {
                            "node": 5,
                            "name": "CardPayment",
                            "fields": ["kind", "last4"],
                            "required": ["kind", "last4"],
                            "literals": [{"name": "kind", "values": [{"kind": "str", "value": "card"}]}]
                        },
                        {
                            "node": 6,
                            "name": "WalletPayment",
                            "fields": ["kind", "provider"],
                            "required": ["kind", "provider"],
                            "literals": [{"name": "kind", "values": [{"kind": "str", "value": "wallet"}]}]
                        }
                    ]
                },
                {
                    "kind": "record",
                    "name": "CardPayment",
                    "fields": [
                        {"name": "kind", "node": 8, "required": true, "is_literal": true},
                        {"name": "last4", "node": 10, "required": true}
                    ]
                },
                {
                    "kind": "record",
                    "name": "WalletPayment",
                    "fields": [
                        {"name": "kind", "node": 9, "required": true, "is_literal": true},
                        {"name": "provider", "node": 10, "required": true}
                    ]
                },
                {"kind": "map", "key": 10, "value": 10, "key_is_plain_str": true},
                {"kind": "literal", "values": [{"kind": "str", "value": "card"}]},
                {"kind": "literal", "values": [{"kind": "str", "value": "wallet"}]},
                {"kind": "str"}
            ]
        }"#;
        let plan = CompiledTypePlan::from_json(desc).expect("valid array plan");
        let mut raw = String::from("[");
        for i in 0..2_000 {
            if i > 0 {
                raw.push(',');
            }
            raw.push_str(&format!(
                r#"{{"order_id":{i},"price":"19.99","payment":{{"kind":"card","last4":"4242"}},"meta":{{"src":"web","tier":"plus"}}}}"#
            ));
        }
        raw.push(']');
        let bytes = raw.as_bytes();
        let before = held_bytes_of_this_thread();
        start_peak_of_this_thread();
        let ok = plan
            .check_bytes_packed(bytes, CheckMode::Stored, false)
            .expect("valid");
        let peak = peak_bytes_of_this_thread() - before;
        assert!(ok.hazards_buf.is_empty());
        assert!(
            peak <= 8 * 1024,
            "typed check of 2,000 nested orders peaked at {peak} bytes (bound 8 KiB)"
        );
    }

    #[test]
    fn decimal_node_has_one_rule_accepting_decimal_strings_and_integers_only() {
        let plan = CompiledTypePlan::from_json(r#"{"root":0,"nodes":[{"kind":"decimal"}]}"#)
            .expect("valid decimal plan");
        let ok_str = plan
            .check_bytes(br#""12.345""#, CheckMode::Stored)
            .expect("decimal string accepted");
        assert!(ok_str.hazards.is_empty());

        let ok_int = plan
            .check_bytes(b"42", CheckMode::Stored)
            .expect("small integer accepted as decimal");
        assert!(ok_int.hazards.is_empty());

        let ok_big = plan
            .check_bytes(b"9007199254740993", CheckMode::Stored)
            .expect("big integer accepted as decimal with BIG_INT hazard");
        assert_eq!(ok_big.hazards.len(), 1);
        assert_eq!(ok_big.hazards[0].kind, JsonParseHazardKind::BigInt);

        let err_float = plan
            .check_bytes(b"12.34", CheckMode::Stored)
            .expect_err("JSON float must be refused for decimal");
        assert_eq!(err_float.code, CheckFailureCode::WrongKind);
    }
}

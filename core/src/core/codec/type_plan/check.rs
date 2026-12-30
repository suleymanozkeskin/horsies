//! Single-pass streaming byte checker over `CompiledTypePlan`, built directly
//! on `core::codec::strict_read`'s single shared scanner and `KeyTracker`.
//!
//! Validates stored UTF-8 JSON bytes against a compiled plan with:
//! - Explicit heap stack (no recursion; depth 200 for `UserValue`, 300 for `Stored`).
//! - Zero intermediate `serde_json::Value` tree.
//! - Zero `HashSet<String>` per object and zero `String` per key/field on valid inputs.
//! - Exact first-fault-in-text-order strict JSON errors shared with `strict_read`.
//! - Exact `JSON.parse` hazard reporting (`BIG_INT`, `INDEX_KEY_ORDER`,
//!   `INTEGRAL_FLOAT`) with navigation paths and exact `[offset, len)` byte
//!   ranges so TypeScript can use native `JSON.parse` and patch ONLY affected
//!   nodes.

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime};

use super::{
    CompiledLiteralSet, CompiledNode, CompiledTypePlan, CompiledUnionMember, IntRange, NodeId,
    OpaqueIdKind, KIND_ARRAY, KIND_BOOL, KIND_FLOAT, KIND_INT, KIND_NULL, KIND_OBJECT, KIND_STR,
};
use crate::core::codec::strict_read::{
    check_json_bytes_with, is_ecmascript_array_index, JsonKind, KeySpan, KeyTracker, NumKind,
    ObjectKeyMark, StrictJsonError, StrictScanner, SyntaxReason, TextRule, MAX_JSON_DEPTH,
};
use crate::core::codec::user_value::{is_engine_key, MAX_VALUE_JSON_DEPTH};
use crate::core::id_texts::{
    ChangeTokenText, ChildProcessIncidentIdText, FeedPositionText, PageCursorText,
    QuarantineIdText, TaskRunIdText, WorkerIdText, WorkflowRunIdText,
};

/// JavaScript `Number.MAX_SAFE_INTEGER` (`2^53 - 1`).
const JS_MAX_SAFE_INT: i64 = 9_007_199_254_740_991;
const JS_MIN_SAFE_INT: i64 = -JS_MAX_SAFE_INT;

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
}

impl JsonParseHazardKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BigInt => "BIG_INT",
            Self::IndexKeyOrder => "INDEX_KEY_ORDER",
            Self::IntegralFloat => "INTEGRAL_FLOAT",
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
    /// would lose precision (`BIG_INT`), reorder keys (`INDEX_KEY_ORDER`), or
    /// collapse `1.0` to `1` (`INTEGRAL_FLOAT`).
    pub hazards: Vec<JsonParseHazard>,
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

/// Tracks ECMAScript `OwnPropertyKeys` ordering hazard for one JSON object (zero allocations).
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
        cur_key: KeySpan,
        order: IndexOrderTracker,
        need_comma: bool,
    },
    Record {
        node: NodeId,
        seen: SeenBits,
        entry_pos: usize,
        cur_field_idx: Option<usize>,
        order: IndexOrderTracker,
        need_comma: bool,
    },
    AnyArray {
        index: usize,
        need_comma: bool,
    },
    AnyObject {
        entry_pos: usize,
        key_mark: ObjectKeyMark,
        cur_key: KeySpan,
        order: IndexOrderTracker,
        need_comma: bool,
    },
}

impl CompiledTypePlan {
    /// Validate `stored` UTF-8 JSON bytes against this compiled type plan in a
    /// single streaming pass.
    pub fn check_bytes(&self, stored: &[u8], mode: CheckMode) -> Result<CheckOk, CheckFailure> {
        if stored.is_empty() {
            return Err(strict_error_to_check(&StrictJsonError::Empty));
        }
        if let Err(err) = std::str::from_utf8(stored) {
            return Err(strict_error_to_check(&StrictJsonError::NotUtf8 {
                offset: err.valid_up_to(),
            }));
        }
        // Root `EncodedValue`: any valid UTF-8 text is accepted without JSON parsing.
        if matches!(self.nodes[self.root], CompiledNode::EncodedValue) {
            return Ok(CheckOk::default());
        }

        let mut checker = ByteChecker {
            plan: self,
            mode,
            rule: mode.text_rule(),
            max_depth: mode.max_depth(),
            frames: Vec::new(),
            keys: KeyTracker::new(),
            scratch: Vec::new(),
            hazards: Vec::new(),
        };
        let mut scanner = StrictScanner::new(stored);
        let outcome = checker
            .check_root(&mut scanner, self.root)
            .and_then(|()| scanner.expect_eof().map_err(|e| strict_error_to_check(&e)));
        match outcome {
            Ok(()) => Ok(CheckOk {
                hazards: checker.hazards,
            }),
            Err(fail) => {
                // Guarantee strict JSON faults (in exact text order) always take
                // precedence over an earlier declared-type mismatch, matching
                // `from_json_bytes_with` and `decode_bytes`.
                if !fail.code.is_strict_json() {
                    if let Err(strict_err) = check_json_bytes_with(stored, mode.text_rule()) {
                        return Err(strict_error_to_check(&strict_err));
                    }
                }
                Err(fail)
            }
        }
    }
}

struct ByteChecker<'p> {
    plan: &'p CompiledTypePlan,
    mode: CheckMode,
    rule: TextRule,
    max_depth: usize,
    frames: Vec<CheckFrame>,
    keys: KeyTracker,
    scratch: Vec<u8>,
    hazards: Vec<JsonParseHazard>,
}

impl<'p> ByteChecker<'p> {
    #[cold]
    fn safe_path(&self) -> String {
        let mut segs = Vec::with_capacity(self.frames.len());
        for f in &self.frames {
            push_safe_seg(&mut segs, f, self.plan);
        }
        format_safe_path(&segs)
    }

    #[cold]
    fn hazard_path(&self, input: &[u8]) -> Vec<HazardPathSeg> {
        let mut path = Vec::with_capacity(self.frames.len());
        for f in &self.frames {
            match f {
                CheckFrame::Array { index, .. }
                | CheckFrame::Tuple { index, .. }
                | CheckFrame::AnyArray { index, .. } => path.push(HazardPathSeg::Index(*index)),
                CheckFrame::Map { cur_key, .. } | CheckFrame::AnyObject { cur_key, .. } => {
                    path.push(HazardPathSeg::Key(
                        self.keys.span_str(input, *cur_key).to_owned(),
                    ));
                }
                CheckFrame::Record {
                    node,
                    cur_field_idx,
                    ..
                } => {
                    if let (Some(idx), CompiledNode::Record(rec)) =
                        (*cur_field_idx, &self.plan.nodes[*node])
                    {
                        path.push(HazardPathSeg::Key(rec.fields[idx].name.clone()));
                    }
                }
            }
        }
        path
    }

    fn check_root(
        &mut self,
        scanner: &mut StrictScanner<'_>,
        root: NodeId,
    ) -> Result<(), CheckFailure> {
        let base_depth = self.frames.len();
        self.enter_node(scanner, root)?;
        while self.frames.len() > base_depth {
            self.step_top_frame(scanner)?;
        }
        Ok(())
    }

    #[inline]
    fn check_depth(&self) -> Result<(), CheckFailure> {
        if self.frames.len() >= self.max_depth {
            return Err(strict_error_to_check(&StrictJsonError::TooDeep {
                limit: self.max_depth,
            }));
        }
        Ok(())
    }

    fn enter_node(
        &mut self,
        scanner: &mut StrictScanner<'_>,
        node_id: NodeId,
    ) -> Result<(), CheckFailure> {
        if node_id == usize::MAX
            || matches!(
                self.plan.nodes[node_id],
                CompiledNode::Any | CompiledNode::EncodedValue | CompiledNode::OpaquePassthrough
            )
        {
            return self.enter_any(scanner);
        }
        let input = scanner.bytes();
        match &self.plan.nodes[node_id] {
            CompiledNode::None => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Null {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("null", found));
                }
                scanner.scan_null().map_err(|e| strict_error_to_check(&e))
            }
            CompiledNode::Never => Err(CheckFailure {
                code: CheckFailureCode::ValueRefused,
                path: self.safe_path(),
                reason: "cannot read a value into Never".to_owned(),
            }),
            CompiledNode::Bool => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Bool {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("bool", found));
                }
                let _ = scanner.scan_bool().map_err(|e| strict_error_to_check(&e))?;
                Ok(())
            }
            CompiledNode::Int { range } => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Number {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("int", found));
                }
                let num = scanner
                    .scan_number()
                    .map_err(|e| strict_error_to_check(&e))?;
                match num.kind {
                    NumKind::Float(_) => Err(self.wrong_kind("int", "float")),
                    NumKind::I64(v) => {
                        if *range == IntRange::SafeI53
                            && !(JS_MIN_SAFE_INT..=JS_MAX_SAFE_INT).contains(&v)
                        {
                            return Err(self.value_refused("integer outside safe 53-bit range"));
                        }
                        if !(JS_MIN_SAFE_INT..=JS_MAX_SAFE_INT).contains(&v) {
                            self.push_hazard(input, JsonParseHazardKind::BigInt, num.range);
                        }
                        Ok(())
                    }
                    NumKind::U64(_) | NumKind::BigInt(_) => match *range {
                        IntRange::Any => {
                            self.push_hazard(input, JsonParseHazardKind::BigInt, num.range);
                            Ok(())
                        }
                        IntRange::SafeI53 => {
                            Err(self.value_refused("integer outside safe 53-bit range"))
                        }
                        IntRange::I64 => {
                            Err(self.value_refused("integer outside signed 64-bit range"))
                        }
                    },
                }
            }
            CompiledNode::Float => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Number {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("float", found));
                }
                let num = scanner
                    .scan_number()
                    .map_err(|e| strict_error_to_check(&e))?;
                if let NumKind::BigInt(s) = num.kind {
                    let f = s.parse::<f64>().unwrap_or(f64::INFINITY);
                    if !f.is_finite() {
                        return Err(self.value_refused("an integer above the range of a float"));
                    }
                }
                Ok(())
            }
            CompiledNode::Str => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("str", found));
                }
                scanner.skip_string().map_err(|e| strict_error_to_check(&e))
            }
            CompiledNode::Bytes => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("base64 str for bytes", found));
                }
                let s = scanner
                    .scan_str(&mut self.scratch)
                    .map_err(|e| strict_error_to_check(&e))?;
                validate_base64_str(&s).map_err(|msg| self.value_refused(msg))
            }
            CompiledNode::Uuid => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("UUID str", found));
                }
                let s = scanner
                    .scan_str(&mut self.scratch)
                    .map_err(|e| strict_error_to_check(&e))?;
                if uuid::Uuid::try_parse(&s).is_ok() {
                    Ok(())
                } else {
                    Err(self.value_refused("invalid UUID"))
                }
            }
            CompiledNode::Datetime => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("ISO datetime str", found));
                }
                let s = scanner
                    .scan_str(&mut self.scratch)
                    .map_err(|e| strict_error_to_check(&e))?;
                validate_iso_datetime(&s).map_err(|msg| self.value_refused(msg))
            }
            CompiledNode::Date => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("ISO date str", found));
                }
                let s = scanner
                    .scan_str(&mut self.scratch)
                    .map_err(|e| strict_error_to_check(&e))?;
                if validate_iso_date(&s) {
                    Ok(())
                } else {
                    Err(self.value_refused("not an ISO date"))
                }
            }
            CompiledNode::Time => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("ISO time str", found));
                }
                let s = scanner
                    .scan_str(&mut self.scratch)
                    .map_err(|e| strict_error_to_check(&e))?;
                if validate_iso_time(&s) {
                    Ok(())
                } else {
                    Err(self.value_refused("not an ISO time"))
                }
            }
            CompiledNode::PlainDatetime => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("ISO plain datetime str", found));
                }
                let s = scanner
                    .scan_str(&mut self.scratch)
                    .map_err(|e| strict_error_to_check(&e))?;
                if validate_plain_datetime(&s) {
                    Ok(())
                } else {
                    Err(self.value_refused("not an ISO plain datetime"))
                }
            }
            CompiledNode::Duration => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Number {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("int microseconds for duration", found));
                }
                let num = scanner
                    .scan_number()
                    .map_err(|e| strict_error_to_check(&e))?;
                match num.kind {
                    NumKind::Float(_) => {
                        Err(self.wrong_kind("int microseconds for duration", "float"))
                    }
                    NumKind::I64(v) => {
                        if !(JS_MIN_SAFE_INT..=JS_MAX_SAFE_INT).contains(&v) {
                            self.push_hazard(input, JsonParseHazardKind::BigInt, num.range);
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
                            .scan_str(&mut self.scratch)
                            .map_err(|e| strict_error_to_check(&e))?;
                        if validate_decimal_str(&s) {
                            Ok(())
                        } else {
                            Err(self.value_refused("invalid Decimal"))
                        }
                    }
                    JsonKind::Number => {
                        let num = scanner
                            .scan_number()
                            .map_err(|e| strict_error_to_check(&e))?;
                        if num.kind.is_float() {
                            return Err(self.wrong_kind("Decimal str", "float"));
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
                        Err(self.wrong_kind("Decimal str", found))
                    }
                }
            }
            CompiledNode::OpaqueId(kind) => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(&format!("str for {}", kind.class_name()), found));
                }
                let s = scanner
                    .scan_str(&mut self.scratch)
                    .map_err(|e| strict_error_to_check(&e))?;
                if validate_opaque_id(*kind, &s) {
                    Ok(())
                } else {
                    Err(self
                        .value_refused(&format!("not the text form of a {}", kind.class_name())))
                }
            }
            CompiledNode::TaskRunRef => self.check_task_run_ref(scanner),
            CompiledNode::DurableRunRef => self.check_workflow_run_ref(scanner, true),
            CompiledNode::GraphRunRef => self.check_workflow_run_ref(scanner, false),
            CompiledNode::Literal { set, display } => {
                let matched = check_literal_set(
                    scanner,
                    &mut self.keys,
                    &mut self.scratch,
                    set,
                    false,
                    self.rule,
                    self.frames.len(),
                )?;
                if matched {
                    Ok(())
                } else {
                    Err(self.value_refused(&format!("value does not match {display}")))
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
                    return Err(self.value_refused(&format!("a {found} is no value of {name}")));
                }
                let matched = check_literal_set(
                    scanner,
                    &mut self.keys,
                    &mut self.scratch,
                    set,
                    *allow_int_for_float,
                    self.rule,
                    self.frames.len(),
                )?;
                if matched || *open_fallback {
                    Ok(())
                } else {
                    Err(self.value_refused(&format!("not a value of {name}")))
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
                    return Err(self.wrong_kind("list", found));
                }
                self.check_depth()?;
                scanner.set_pos(scanner.pos() + 1);
                self.frames.push(CheckFrame::Array {
                    item: *item,
                    index: 0,
                    need_comma: false,
                });
                Ok(())
            }
            CompiledNode::Tuple { .. } => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Array {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("list for tuple", found));
                }
                self.check_depth()?;
                scanner.set_pos(scanner.pos() + 1);
                self.frames.push(CheckFrame::Tuple {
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
                    return Err(self.wrong_kind("dict", found));
                }
                self.check_depth()?;
                let obj_start = scanner.pos();
                scanner.set_pos(obj_start + 1);
                let key_mark = self.keys.enter();
                self.frames.push(CheckFrame::Map {
                    key_node: *key,
                    val_node: *value,
                    key_is_plain_str: *key_is_plain_str,
                    entry_pos: 0,
                    key_mark,
                    cur_key: KeySpan::EMPTY,
                    order: IndexOrderTracker::new(obj_start),
                    need_comma: false,
                });
                Ok(())
            }
            CompiledNode::Record(rec) => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Object {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(&format!("object for {}", rec.name), found));
                }
                self.check_depth()?;
                let obj_start = scanner.pos();
                scanner.set_pos(obj_start + 1);
                self.frames.push(CheckFrame::Record {
                    node: node_id,
                    seen: SeenBits::new(rec.fields.len()),
                    entry_pos: 0,
                    cur_field_idx: None,
                    order: IndexOrderTracker::new(obj_start),
                    need_comma: false,
                });
                Ok(())
            }
            CompiledNode::RecordUnion {
                takes_none,
                members,
            } => {
                let kind = scanner.peek_kind().map_err(|e| strict_error_to_check(&e))?;
                if kind == JsonKind::Null && *takes_none {
                    return scanner.scan_null().map_err(|e| strict_error_to_check(&e));
                }
                if kind != JsonKind::Object {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("object for record union", found));
                }
                self.check_depth()?;
                let start = scanner.pos();
                let target_node = select_record_union_member(
                    scanner,
                    &mut self.keys,
                    &mut self.scratch,
                    members,
                    self.rule,
                    self.frames.len(),
                )?;
                scanner.set_pos(start);
                match target_node {
                    Some(member_node) => self.enter_node(scanner, member_node),
                    None => Err(CheckFailure {
                        code: CheckFailureCode::NoUnionBranch,
                        path: self.safe_path(),
                        reason: no_member_reason(members),
                    }),
                }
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
                    .skip_value(&mut self.keys, self.rule, self.frames.len())
                    .map_err(|e| strict_error_to_check(&e))?;
                let mut tried = Vec::new();
                for m in members {
                    let mut sub_scan = StrictScanner::from_pos(scanner.bytes(), start);
                    let mut sub = ByteChecker {
                        plan: self.plan,
                        mode: self.mode,
                        rule: self.rule,
                        max_depth: self.max_depth.saturating_sub(self.frames.len()),
                        frames: Vec::new(),
                        keys: KeyTracker::new(),
                        scratch: Vec::new(),
                        hazards: Vec::new(),
                    };
                    match sub.check_root(&mut sub_scan, m.node) {
                        Ok(()) => {
                            if !sub.hazards.is_empty() {
                                let prefix = self.hazard_path(input);
                                for mut h in sub.hazards {
                                    let mut full = prefix.clone();
                                    full.extend(h.path);
                                    h.path = full;
                                    self.hazards.push(h);
                                }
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
                })
            }
            CompiledNode::Completed { inner } => {
                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Object {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("graph outcome ok object", found));
                }
                self.check_depth()?;
                let start = scanner.pos();
                scanner.set_pos(start + 1);
                let mut kind_ok = false;
                let mut val_start: Option<usize> = None;
                let mut mark = self.keys.enter();
                let base_depth = self.frames.len() + 1;
                let outcome: Result<(), CheckFailure> = (|| {
                    if !scanner.consume_byte(b'}') {
                        loop {
                            scanner.skip_ws();
                            let kp = scanner.pos();
                            let span = scanner
                                .scan_key_span(&mut self.keys.arena)
                                .map_err(|e| strict_error_to_check(&e))?;
                            if self.mode == CheckMode::UserValue
                                && is_engine_key(self.keys.span_str(input, span))
                            {
                                return Err(strict_error_to_check(&StrictJsonError::EngineKey {
                                    offset: kp,
                                }));
                            }
                            if !self.keys.insert(&mut mark, input, span) {
                                return Err(strict_error_to_check(
                                    &StrictJsonError::DuplicateKey { offset: kp },
                                ));
                            }
                            if !scanner.consume_byte(b':') {
                                return Err(expected_byte_error(scanner));
                            }
                            let key_is_kind = self.keys.span_bytes(input, span) == b"kind";
                            let key_is_value = self.keys.span_bytes(input, span) == b"value";
                            if key_is_kind {
                                if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))?
                                    == JsonKind::String
                                {
                                    let s = scanner
                                        .scan_str(&mut self.scratch)
                                        .map_err(|e| strict_error_to_check(&e))?;
                                    kind_ok = s == "ok";
                                } else {
                                    let _ = scanner
                                        .skip_value(&mut self.keys, self.rule, base_depth)
                                        .map_err(|e| strict_error_to_check(&e))?;
                                }
                            } else if key_is_value {
                                scanner.skip_ws();
                                let vs = scanner.pos();
                                let _ = scanner
                                    .skip_value(&mut self.keys, self.rule, base_depth)
                                    .map_err(|e| strict_error_to_check(&e))?;
                                val_start = Some(vs);
                            } else {
                                let _ = scanner
                                    .skip_value(&mut self.keys, self.rule, base_depth)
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
                self.keys.exit(mark);
                outcome?;
                let Some(vs) = val_start else {
                    return Err(self.wrong_kind("graph outcome ok object", "dict"));
                };
                if !kind_ok {
                    return Err(self.wrong_kind("graph outcome ok object", "dict"));
                }
                let end = scanner.pos();
                let mut sub_scan = StrictScanner::from_pos(scanner.bytes(), vs);
                self.check_root(&mut sub_scan, *inner)?;
                scanner.set_pos(end);
                Ok(())
            }
            CompiledNode::Any | CompiledNode::EncodedValue | CompiledNode::OpaquePassthrough => {
                unreachable!("handled above")
            }
        }
    }

    fn enter_any(&mut self, scanner: &mut StrictScanner<'_>) -> Result<(), CheckFailure> {
        let input = scanner.bytes();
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
                        }
                    }
                    NumKind::U64(_) | NumKind::BigInt(_) => {
                        self.push_hazard(input, JsonParseHazardKind::BigInt, num.range);
                    }
                    NumKind::Float(f) => {
                        if f.fract() == 0.0 {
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
                self.frames.push(CheckFrame::AnyArray {
                    index: 0,
                    need_comma: false,
                });
                Ok(())
            }
            JsonKind::Object => {
                self.check_depth()?;
                let obj_start = scanner.pos();
                scanner.set_pos(obj_start + 1);
                let key_mark = self.keys.enter();
                self.frames.push(CheckFrame::AnyObject {
                    entry_pos: 0,
                    key_mark,
                    cur_key: KeySpan::EMPTY,
                    order: IndexOrderTracker::new(obj_start),
                    need_comma: false,
                });
                Ok(())
            }
        }
    }

    fn step_top_frame(&mut self, scanner: &mut StrictScanner<'_>) -> Result<(), CheckFailure> {
        let input = scanner.bytes();
        let Some(frame) = self.frames.last_mut() else {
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
                        let _ = self.frames.pop();
                        return Ok(());
                    }
                    return Err(expected_byte_error(scanner));
                }
                if scanner.consume_byte(b']') {
                    let _ = self.frames.pop();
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
                            let _ = self.frames.pop();
                            return Err(
                                self.value_refused(&format!("expected tuple of length {expected}"))
                            );
                        };
                        return self.enter_node(scanner, child);
                    }
                    if scanner.consume_byte(b']') {
                        let actual = *index + 1;
                        let _ = self.frames.pop();
                        if actual != expected {
                            return Err(self.value_refused(&format!(
                                "expected tuple of length {expected}, got {actual}"
                            )));
                        }
                        return Ok(());
                    }
                    return Err(expected_byte_error(scanner));
                }
                if scanner.consume_byte(b']') {
                    let _ = self.frames.pop();
                    if expected != 0 {
                        return Err(self.value_refused(&format!(
                            "expected tuple of length {expected}, got 0"
                        )));
                    }
                    return Ok(());
                }
                *need_comma = true;
                let Some(&child) = items.first() else {
                    let _ = self.frames.pop();
                    return Err(self.value_refused("expected tuple of length 0"));
                };
                self.enter_node(scanner, child)
            }
            CheckFrame::Map {
                key_node,
                val_node,
                key_is_plain_str,
                entry_pos,
                key_mark,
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
                            let _ = self.frames.pop();
                            self.keys.exit(mark);
                            if flagged {
                                self.push_hazard(
                                    input,
                                    JsonParseHazardKind::IndexKeyOrder,
                                    start..end,
                                );
                            }
                            return Ok(());
                        }
                        return Err(expected_byte_error(scanner));
                    }
                } else if scanner.consume_byte(b'}') {
                    let mark = *key_mark;
                    let _ = self.frames.pop();
                    self.keys.exit(mark);
                    return Ok(());
                } else {
                    *need_comma = true;
                }
                scanner.skip_ws();
                let key_pos = scanner.pos();
                let span = scanner
                    .scan_key_span(&mut self.keys.arena)
                    .map_err(|e| strict_error_to_check(&e))?;
                let key_str = self.keys.span_str(input, span);
                if self.mode == CheckMode::UserValue && is_engine_key(key_str) {
                    return Err(strict_error_to_check(&StrictJsonError::EngineKey {
                        offset: key_pos,
                    }));
                }
                order.observe_key(key_str);
                if !self.keys.insert(key_mark, input, span) {
                    return Err(strict_error_to_check(&StrictJsonError::DuplicateKey {
                        offset: key_pos,
                    }));
                }
                let pos_idx = *entry_pos;
                *entry_pos += 1;
                *cur_key = span;
                if !scanner.consume_byte(b':') {
                    return Err(expected_byte_error(scanner));
                }
                if !plain_str {
                    let key_owned = self.keys.span_str(input, span).to_owned();
                    let key_json = serde_json::to_string(&key_owned).unwrap_or_default();
                    let mut ks = StrictScanner::new(key_json.as_bytes());
                    let mut sub = ByteChecker {
                        plan: self.plan,
                        mode: self.mode,
                        rule: self.rule,
                        max_depth: self.max_depth,
                        frames: Vec::new(),
                        keys: KeyTracker::new(),
                        scratch: Vec::new(),
                        hazards: Vec::new(),
                    };
                    if let Err(mut fail) = sub.check_root(&mut ks, kn) {
                        let mut segs = Vec::new();
                        for f in &self.frames[..self.frames.len() - 1] {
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
            CheckFrame::AnyArray { index, need_comma } => {
                if *need_comma {
                    if scanner.consume_byte(b',') {
                        *index += 1;
                        return self.enter_any(scanner);
                    }
                    if scanner.consume_byte(b']') {
                        let _ = self.frames.pop();
                        return Ok(());
                    }
                    return Err(expected_byte_error(scanner));
                }
                if scanner.consume_byte(b']') {
                    let _ = self.frames.pop();
                    return Ok(());
                }
                *need_comma = true;
                self.enter_any(scanner)
            }
            CheckFrame::AnyObject {
                entry_pos,
                key_mark,
                cur_key,
                order,
                need_comma,
            } => {
                if *need_comma {
                    if !scanner.consume_byte(b',') {
                        if scanner.consume_byte(b'}') {
                            let flagged = order.flagged;
                            let start = order.obj_start;
                            let end = scanner.pos();
                            let mark = *key_mark;
                            let _ = self.frames.pop();
                            self.keys.exit(mark);
                            if flagged {
                                self.push_hazard(
                                    input,
                                    JsonParseHazardKind::IndexKeyOrder,
                                    start..end,
                                );
                            }
                            return Ok(());
                        }
                        return Err(expected_byte_error(scanner));
                    }
                } else if scanner.consume_byte(b'}') {
                    let mark = *key_mark;
                    let _ = self.frames.pop();
                    self.keys.exit(mark);
                    return Ok(());
                } else {
                    *need_comma = true;
                }
                scanner.skip_ws();
                let key_pos = scanner.pos();
                let span = scanner
                    .scan_key_span(&mut self.keys.arena)
                    .map_err(|e| strict_error_to_check(&e))?;
                let key_str = self.keys.span_str(input, span);
                if self.mode == CheckMode::UserValue && is_engine_key(key_str) {
                    return Err(strict_error_to_check(&StrictJsonError::EngineKey {
                        offset: key_pos,
                    }));
                }
                order.observe_key(key_str);
                if !self.keys.insert(key_mark, input, span) {
                    return Err(strict_error_to_check(&StrictJsonError::DuplicateKey {
                        offset: key_pos,
                    }));
                }
                *entry_pos += 1;
                *cur_key = span;
                if !scanner.consume_byte(b':') {
                    return Err(expected_byte_error(scanner));
                }
                self.enter_any(scanner)
            }
        }
    }

    fn step_record_frame(&mut self, scanner: &mut StrictScanner<'_>) -> Result<(), CheckFailure> {
        let input = scanner.bytes();
        let Some(CheckFrame::Record {
            node,
            need_comma,
            entry_pos,
            ..
        }) = self.frames.last_mut()
        else {
            unreachable!("expected Record frame");
        };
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
            if let Some(CheckFrame::Record { need_comma: nc, .. }) = self.frames.last_mut() {
                *nc = true;
            }
            false
        };

        if is_end {
            let Some(CheckFrame::Record {
                node, seen, order, ..
            }) = self.frames.pop()
            else {
                unreachable!("Record frame");
            };
            let CompiledNode::Record(rec) = &self.plan.nodes[node] else {
                unreachable!("Record node");
            };
            if !rec.allow_missing {
                for (i, f) in rec.fields.iter().enumerate() {
                    if f.required && !seen.is_set(i) {
                        return Err(CheckFailure {
                            code: CheckFailureCode::MemberMissing,
                            path: self.safe_path(),
                            reason: format!("{} missing required member '{}'", rec.name, f.name),
                        });
                    }
                }
            }
            if order.flagged {
                self.push_hazard(
                    input,
                    JsonParseHazardKind::IndexKeyOrder,
                    order.obj_start..scanner.pos(),
                );
            }
            return Ok(());
        }

        scanner.skip_ws();
        let key_pos = scanner.pos();
        let key_cow = scanner
            .scan_str(&mut self.scratch)
            .map_err(|e| strict_error_to_check(&e))?;
        if self.mode == CheckMode::UserValue && is_engine_key(&key_cow) {
            return Err(strict_error_to_check(&StrictJsonError::EngineKey {
                offset: key_pos,
            }));
        }

        let CompiledNode::Record(rec) = &self.plan.nodes[node_id] else {
            unreachable!("Record node");
        };
        let Some(fidx) = rec.lookup(&key_cow) else {
            let mut segs = Vec::new();
            for f in &self.frames[..self.frames.len() - 1] {
                push_safe_seg(&mut segs, f, self.plan);
            }
            segs.push(SafePathSeg::Entry(entry_pos));
            return Err(CheckFailure {
                code: CheckFailureCode::MemberNotInType,
                path: format_safe_path(&segs),
                reason: "the member is not named by its type, so it would be dropped".to_owned(),
            });
        };

        let fnode = rec.fields[fidx].node;
        if let Some(CheckFrame::Record {
            seen,
            entry_pos: ep,
            cur_field_idx,
            order,
            ..
        }) = self.frames.last_mut()
        {
            if seen.is_set(fidx) {
                return Err(strict_error_to_check(&StrictJsonError::DuplicateKey {
                    offset: key_pos,
                }));
            }
            seen.set(fidx);
            *ep += 1;
            *cur_field_idx = Some(fidx);
            order.observe_key(&key_cow);
        }
        if !scanner.consume_byte(b':') {
            return Err(expected_byte_error(scanner));
        }
        self.enter_node(scanner, fnode)
    }

    fn check_task_run_ref(&mut self, scanner: &mut StrictScanner<'_>) -> Result<(), CheckFailure> {
        let input = scanner.bytes();
        if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? != JsonKind::Object {
            let found = peek_found_name(scanner)?;
            return Err(self.wrong_kind("object for TaskRunRef", found));
        }
        self.check_depth()?;
        scanner.set_pos(scanner.pos() + 1);
        let mut seen_id = false;
        let mut seen_name = false;
        let mut mark = self.keys.enter();
        let base_depth = self.frames.len() + 1;
        let outcome: Result<(), CheckFailure> = (|| {
            if !scanner.consume_byte(b'}') {
                loop {
                    scanner.skip_ws();
                    let kp = scanner.pos();
                    let span = scanner
                        .scan_key_span(&mut self.keys.arena)
                        .map_err(|e| strict_error_to_check(&e))?;
                    if self.mode == CheckMode::UserValue
                        && is_engine_key(self.keys.span_str(input, span))
                    {
                        return Err(strict_error_to_check(&StrictJsonError::EngineKey {
                            offset: kp,
                        }));
                    }
                    if !self.keys.insert(&mut mark, input, span) {
                        return Err(strict_error_to_check(&StrictJsonError::DuplicateKey {
                            offset: kp,
                        }));
                    }
                    if !scanner.consume_byte(b':') {
                        return Err(expected_byte_error(scanner));
                    }
                    match self.keys.span_bytes(input, span) {
                        b"id" => {
                            seen_id = true;
                            if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))?
                                != JsonKind::String
                            {
                                let found = peek_found_name(scanner)?;
                                return Err(self.wrong_kind("str for TaskRunId", found));
                            }
                            let s = scanner
                                .scan_str(&mut self.scratch)
                                .map_err(|e| strict_error_to_check(&e))?;
                            if TaskRunIdText::parse(&s).is_err() {
                                return Err(self.value_refused("not the text form of a TaskRunId"));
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
                                    return Err(self.wrong_kind("str or None", found));
                                }
                            }
                        }
                        _ => {
                            let _ = scanner
                                .skip_value(&mut self.keys, self.rule, base_depth)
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
        self.keys.exit(mark);
        outcome?;
        if !seen_id {
            return Err(CheckFailure {
                code: CheckFailureCode::MemberMissing,
                path: self.safe_path(),
                reason: "TaskRunRef missing required member 'id'".to_owned(),
            });
        }
        if !seen_name {
            return Err(CheckFailure {
                code: CheckFailureCode::MemberMissing,
                path: self.safe_path(),
                reason: "TaskRunRef missing required member 'task_name'".to_owned(),
            });
        }
        Ok(())
    }

    fn check_workflow_run_ref(
        &mut self,
        scanner: &mut StrictScanner<'_>,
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
            return Err(self.wrong_kind(&format!("object for {cls}"), found));
        }
        self.check_depth()?;
        scanner.set_pos(scanner.pos() + 1);
        let (mut seen_id, mut seen_form, mut seen_name, mut seen_ver) =
            (false, false, false, false);
        let mut mark = self.keys.enter();
        let base_depth = self.frames.len() + 1;
        let outcome: Result<(), CheckFailure> = (|| {
            if !scanner.consume_byte(b'}') {
                loop {
                    scanner.skip_ws();
                    let kp = scanner.pos();
                    let span = scanner
                        .scan_key_span(&mut self.keys.arena)
                        .map_err(|e| strict_error_to_check(&e))?;
                    if self.mode == CheckMode::UserValue
                        && is_engine_key(self.keys.span_str(input, span))
                    {
                        return Err(strict_error_to_check(&StrictJsonError::EngineKey {
                            offset: kp,
                        }));
                    }
                    if !self.keys.insert(&mut mark, input, span) {
                        return Err(strict_error_to_check(&StrictJsonError::DuplicateKey {
                            offset: kp,
                        }));
                    }
                    if !scanner.consume_byte(b':') {
                        return Err(expected_byte_error(scanner));
                    }
                    match self.keys.span_bytes(input, span) {
                        b"id" => {
                            seen_id = true;
                            if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))?
                                != JsonKind::String
                            {
                                let found = peek_found_name(scanner)?;
                                return Err(self.wrong_kind("str for WorkflowRunId", found));
                            }
                            let s = scanner
                                .scan_str(&mut self.scratch)
                                .map_err(|e| strict_error_to_check(&e))?;
                            if WorkflowRunIdText::parse(&s).is_err() {
                                return Err(
                                    self.value_refused("not the text form of a WorkflowRunId")
                                );
                            }
                        }
                        b"form" => {
                            seen_form = true;
                            if scanner.peek_kind().map_err(|e| strict_error_to_check(&e))?
                                != JsonKind::String
                            {
                                let found = peek_found_name(scanner)?;
                                return Err(self.wrong_kind("str", found));
                            }
                            let s = scanner
                                .scan_str(&mut self.scratch)
                                .map_err(|e| strict_error_to_check(&e))?;
                            if s != expected_form {
                                return Err(self.value_refused(&format!(
                                    "a {cls} needs form {expected_form:?}, got another form"
                                )));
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
                                    return Err(self.wrong_kind("str or None", found));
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
                                        return Err(self.wrong_kind("int or None", "float"));
                                    }
                                }
                                JsonKind::Bool
                                | JsonKind::String
                                | JsonKind::Array
                                | JsonKind::Object => {
                                    let found = peek_found_name(scanner)?;
                                    return Err(self.wrong_kind("int or None", found));
                                }
                            }
                        }
                        _ => {
                            let _ = scanner
                                .skip_value(&mut self.keys, self.rule, base_depth)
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
        self.keys.exit(mark);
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
                });
            }
        }
        Ok(())
    }

    #[cold]
    fn push_hazard(
        &mut self,
        input: &[u8],
        kind: JsonParseHazardKind,
        range: std::ops::Range<usize>,
    ) {
        self.hazards.push(JsonParseHazard {
            kind,
            path: self.hazard_path(input),
            offset: range.start,
            len: range.end - range.start,
        });
    }

    #[cold]
    fn wrong_kind(&self, expected: &str, found: &str) -> CheckFailure {
        CheckFailure {
            code: CheckFailureCode::WrongKind,
            path: self.safe_path(),
            reason: format!("expected {expected}, got {found}"),
        }
    }

    #[cold]
    fn value_refused(&self, reason: &str) -> CheckFailure {
        CheckFailure {
            code: CheckFailureCode::ValueRefused,
            path: self.safe_path(),
            reason: reason.to_owned(),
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
fn strict_error_to_check(err: &StrictJsonError) -> CheckFailure {
    let code = match err {
        StrictJsonError::Empty | StrictJsonError::Syntax { .. } => CheckFailureCode::BytesNotJson,
        StrictJsonError::NotUtf8 { .. } => CheckFailureCode::NotUtf8,
        StrictJsonError::NonStandardConstant { .. } => CheckFailureCode::NonStandardConstant,
        StrictJsonError::IntegerTooLong { .. } => CheckFailureCode::IntegerTooLong,
        StrictJsonError::NonFiniteFloat { .. } => CheckFailureCode::NonFiniteFloat,
        StrictJsonError::LoneSurrogate { .. } => CheckFailureCode::LoneSurrogate,
        StrictJsonError::TooDeep { .. } => CheckFailureCode::TooDeep,
        StrictJsonError::EngineKey { .. } => CheckFailureCode::EngineKey,
        StrictJsonError::DuplicateKey { .. } => CheckFailureCode::DuplicateKey,
    };
    CheckFailure {
        code,
        path: String::new(),
        reason: err.to_string(),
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

/// Select the matching member of a `record_union` by scanning top-level keys
/// and literal field values in one pass against `members`'s `known`, `required`,
/// and `literals` marks (matching `RECORD_UNION_MEMBERS_OVERLAP`) with zero
/// per-key `String` allocations.
fn select_record_union_member(
    scanner: &mut StrictScanner<'_>,
    key_tracker: &mut KeyTracker,
    scratch: &mut Vec<u8>,
    members: &[CompiledUnionMember],
    rule: TextRule,
    base_depth: usize,
) -> Result<Option<NodeId>, CheckFailure> {
    let input = scanner.bytes();
    scanner.set_pos(scanner.pos() + 1); // skip '{'
    let mut mark = key_tracker.enter();
    let mut scanned: Vec<(KeySpan, std::ops::Range<usize>)> = Vec::new();
    let probe_depth = base_depth + 1;

    let scan_res: Result<(), CheckFailure> = (|| {
        if !scanner.consume_byte(b'}') {
            loop {
                scanner.skip_ws();
                let kp = scanner.pos();
                let span = scanner
                    .scan_key_span(&mut key_tracker.arena)
                    .map_err(|e| strict_error_to_check(&e))?;
                if rule == TextRule::UserValue && is_engine_key(key_tracker.span_str(input, span)) {
                    return Err(strict_error_to_check(&StrictJsonError::EngineKey {
                        offset: kp,
                    }));
                }
                if !key_tracker.insert(&mut mark, input, span) {
                    return Err(strict_error_to_check(&StrictJsonError::DuplicateKey {
                        offset: kp,
                    }));
                }
                if !scanner.consume_byte(b':') {
                    return Err(expected_byte_error(scanner));
                }
                let vr = scanner
                    .skip_value(key_tracker, rule, probe_depth)
                    .map_err(|e| strict_error_to_check(&e))?;
                scanned.push((span, vr));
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

    let mut chosen = None;
    if scan_res.is_ok() {
        for m in members {
            if !scanned
                .iter()
                .all(|(sp, _)| m.known.contains(key_tracker.span_str(input, *sp)))
            {
                continue;
            }
            if !m.required.iter().all(|req| {
                scanned
                    .iter()
                    .any(|(sp, _)| key_tracker.span_str(input, *sp) == req.as_str())
            }) {
                continue;
            }
            let mut literals_ok = true;
            for (lname, lset) in &m.literals {
                if let Some((_, vr)) = scanned
                    .iter()
                    .find(|(sp, _)| key_tracker.span_str(input, *sp) == lname.as_str())
                {
                    let mut ls = StrictScanner::new(&input[vr.clone()]);
                    let ok = check_literal_set(
                        &mut ls,
                        key_tracker,
                        scratch,
                        lset,
                        false,
                        rule,
                        probe_depth,
                    )?;
                    if !ok {
                        literals_ok = false;
                        break;
                    }
                }
            }
            if literals_ok {
                chosen = Some(m.node);
                break;
            }
        }
    }

    key_tracker.exit(mark);
    scan_res?;
    Ok(chosen)
}

fn check_literal_set(
    scanner: &mut StrictScanner<'_>,
    key_tracker: &mut KeyTracker,
    scratch: &mut Vec<u8>,
    set: &CompiledLiteralSet,
    allow_int_for_float: bool,
    rule: TextRule,
    base_depth: usize,
) -> Result<bool, CheckFailure> {
    match scanner.peek_kind().map_err(|e| strict_error_to_check(&e))? {
        JsonKind::Null => {
            scanner.scan_null().map_err(|e| strict_error_to_check(&e))?;
            Ok(set.has_null)
        }
        JsonKind::Bool => {
            let b = scanner.scan_bool().map_err(|e| strict_error_to_check(&e))?;
            Ok(if b { set.has_true } else { set.has_false })
        }
        JsonKind::String => {
            let s = scanner
                .scan_str(scratch)
                .map_err(|e| strict_error_to_check(&e))?;
            Ok(set.strs.contains(s.as_ref()))
        }
        JsonKind::Number => {
            let num = scanner
                .scan_number()
                .map_err(|e| strict_error_to_check(&e))?;
            match num.kind {
                NumKind::Float(f) => Ok(set.floats.contains(&f)),
                NumKind::I64(v) => {
                    if set.ints.contains(num.lexeme) {
                        return Ok(true);
                    }
                    if allow_int_for_float {
                        let fv = v as f64;
                        return Ok(set.floats.contains(&fv));
                    }
                    Ok(false)
                }
                NumKind::U64(_) | NumKind::BigInt(_) => Ok(set.ints.contains(num.lexeme)),
            }
        }
        JsonKind::Array | JsonKind::Object => {
            let range = scanner
                .skip_value(key_tracker, rule, base_depth)
                .map_err(|e| strict_error_to_check(&e))?;
            let raw = std::str::from_utf8(&scanner.bytes()[range]).unwrap_or("");
            Ok(set.json_canonicals.contains(raw))
        }
    }
}

// --- Shared scalar format validators (zero allocations) ---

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

fn validate_iso_datetime(text: &str) -> Result<(), &'static str> {
    if let Ok(dt) = DateTime::<FixedOffset>::parse_from_rfc3339(text) {
        let year = chrono::Datelike::year(&dt);
        if (1..=9999).contains(&year) {
            return Ok(());
        }
    }
    if text.len() >= 19 && text.as_bytes()[10] == b' ' {
        let mut buf = text.as_bytes().to_vec();
        buf[10] = b'T';
        if let Ok(s) = std::str::from_utf8(&buf) {
            if DateTime::<FixedOffset>::parse_from_rfc3339(s).is_ok() {
                return Ok(());
            }
        }
    }
    if NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f").is_ok()
        || NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S%.f").is_ok()
    {
        return Err("datetime must be timezone-aware");
    }
    Err("not an ISO datetime")
}

fn validate_iso_date(text: &str) -> bool {
    if text.len() == 10 {
        return NaiveDate::parse_from_str(text, "%Y-%m-%d").is_ok();
    }
    if text.len() == 8 {
        return NaiveDate::parse_from_str(text, "%Y%m%d").is_ok();
    }
    false
}

fn validate_iso_time(text: &str) -> bool {
    NaiveTime::parse_from_str(text, "%H:%M:%S%.f").is_ok()
        || NaiveTime::parse_from_str(text, "%H:%M:%S").is_ok()
        || NaiveTime::parse_from_str(text, "%H:%M").is_ok()
}

fn validate_plain_datetime(text: &str) -> bool {
    NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f").is_ok()
        || NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S").is_ok()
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
    fn strict_json_fault_after_type_mismatch_reports_first_strict_fault() {
        let plan = sample_order_plan();
        // `order_id` has wrong type (`str`), and later `meta` contains `NaN`.
        // Strict JSON refusal always wins over a declared-type mismatch.
        let raw = br#"{"order_id":"bad","price":"1","payment":{"kind":"card","last4":"1234"},"meta":{"k":NaN}}"#;
        let err = plan.check_bytes(raw, CheckMode::Stored).expect_err("NaN");
        assert_eq!(err.code, CheckFailureCode::NonStandardConstant);
        assert_eq!(err.reason, "Non-standard JSON constant is not allowed: NaN");

        // Two strict JSON faults: first in text order wins.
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
        let ok = plan.check_bytes(bytes, CheckMode::Stored).expect("valid");
        let peak = peak_bytes_of_this_thread() - before;
        assert!(ok.hazards.is_empty());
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

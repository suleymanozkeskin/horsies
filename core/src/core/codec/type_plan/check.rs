//! Single-pass streaming byte checker over `CompiledTypePlan`.
//!
//! Validates stored UTF-8 JSON bytes against a compiled plan with:
//! - Explicit heap stack (no recursion; depth 200 for `UserValue`, 300 for `Stored`).
//! - Zero intermediate `serde_json::Value` tree.
//! - Duplicate object key rejection (unescaped key equality).
//! - Exact `JSON.parse` hazard reporting (`BIG_INT`, `INDEX_KEY_ORDER`,
//!   `INTEGRAL_FLOAT`) with navigation paths and exact `[offset, len)` byte
//!   ranges so TypeScript can use native `JSON.parse` and patch ONLY affected
//!   nodes.

use std::collections::HashSet;

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime};

use super::scanner::{is_ecmascript_array_index, ByteScanner, JsonKind, NumKind, ScanFailure};
use super::{
    CompiledLiteralSet, CompiledNode, CompiledRecord, CompiledTypePlan, CompiledUnionMember,
    IntRange, NodeId, OpaqueIdKind, KIND_ARRAY, KIND_BOOL, KIND_FLOAT, KIND_INT, KIND_NULL,
    KIND_OBJECT, KIND_STR,
};
use crate::core::codec::strict_read::MAX_JSON_DEPTH;
use crate::core::codec::user_value::{is_engine_key, MAX_VALUE_JSON_DEPTH};
use crate::text_forms::{
    ChangeTokenText, FeedPositionText, PageCursorText, QuarantineIdText, TaskRunIdText,
    WorkerIdText, WorkflowRunIdText,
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

/// Tracks ECMAScript `OwnPropertyKeys` ordering hazard for one JSON object (zero allocations!).
#[derive(Debug, Clone, Copy, Default)]
struct IndexOrderTracker {
    obj_start: usize,
    seen_non_index: bool,
    last_index: Option<u32>,
    flagged: bool,
}

impl IndexOrderTracker {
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

/// Active container frame on the explicit checker stack.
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
        seen_keys: HashSet<String>,
        order: IndexOrderTracker,
        cur_raw_key: String,
        need_comma: bool,
    },
    Record {
        node: NodeId,
        seen: Vec<bool>,
        entry_pos: usize,
        cur_field: String,
        order: IndexOrderTracker,
        need_comma: bool,
    },
    AnyArray {
        index: usize,
        need_comma: bool,
    },
    AnyObject {
        entry_pos: usize,
        seen_keys: HashSet<String>,
        order: IndexOrderTracker,
        cur_raw_key: String,
        need_comma: bool,
    },
}

impl CompiledTypePlan {
    /// Validate `stored` UTF-8 JSON bytes against this compiled type plan in a
    /// single streaming pass.
    pub fn check_bytes(&self, stored: &[u8], mode: CheckMode) -> Result<CheckOk, CheckFailure> {
        if stored.is_empty() {
            return Err(CheckFailure {
                code: CheckFailureCode::BytesNotJson,
                path: String::new(),
                reason: "JSON text is empty".to_owned(),
            });
        }
        if let Err(err) = std::str::from_utf8(stored) {
            return Err(CheckFailure {
                code: CheckFailureCode::NotUtf8,
                path: String::new(),
                reason: format!(
                    "JSON payload is not UTF-8 at byte {}",
                    err.valid_up_to()
                ),
            });
        }
        // Root `EncodedValue`: any valid UTF-8 text is accepted without JSON parsing.
        if matches!(self.nodes[self.root], CompiledNode::EncodedValue) {
            return Ok(CheckOk::default());
        }
        // Refuse UTF-8 BOM (strict_read rule).
        if stored.starts_with(&[0xEF, 0xBB, 0xBF]) {
            return Err(CheckFailure {
                code: CheckFailureCode::BytesNotJson,
                path: String::new(),
                reason: "JSON parse failed at byte 0: unexpected UTF-8 BOM".to_owned(),
            });
        }

        let mut checker = ByteChecker {
            plan: self,
            mode,
            max_depth: mode.max_depth(),
            frames: Vec::new(),
            scratch: Vec::new(),
            hazards: Vec::new(),
        };
        let mut scanner = ByteScanner::new(stored);
        checker.check_root(&mut scanner, self.root)?;
        scanner.expect_eof().map_err(scan_failure_to_check)?;
        Ok(CheckOk {
            hazards: checker.hazards,
        })
    }
}

struct ByteChecker<'p> {
    plan: &'p CompiledTypePlan,
    mode: CheckMode,
    max_depth: usize,
    frames: Vec<CheckFrame>,
    scratch: Vec<u8>,
    hazards: Vec<JsonParseHazard>,
}

impl<'p> ByteChecker<'p> {
    #[cold]
    fn safe_path(&self) -> String {
        let mut segs = Vec::with_capacity(self.frames.len());
        for f in &self.frames {
            match f {
                CheckFrame::Array { index, .. }
                | CheckFrame::Tuple { index, .. }
                | CheckFrame::AnyArray { index, .. } => segs.push(SafePathSeg::Index(*index)),
                CheckFrame::Map { entry_pos, .. } | CheckFrame::AnyObject { entry_pos, .. } => {
                    segs.push(SafePathSeg::Entry(entry_pos.saturating_sub(1)));
                }
                CheckFrame::Record { cur_field, .. } => {
                    if !cur_field.is_empty() {
                        segs.push(SafePathSeg::Field(cur_field.clone()));
                    }
                }
            }
        }
        format_safe_path(&segs)
    }

    #[cold]
    fn hazard_path(&self) -> Vec<HazardPathSeg> {
        let mut path = Vec::with_capacity(self.frames.len());
        for f in &self.frames {
            match f {
                CheckFrame::Array { index, .. }
                | CheckFrame::Tuple { index, .. }
                | CheckFrame::AnyArray { index, .. } => path.push(HazardPathSeg::Index(*index)),
                CheckFrame::Map { cur_raw_key, .. }
                | CheckFrame::AnyObject { cur_raw_key, .. } => {
                    path.push(HazardPathSeg::Key(cur_raw_key.clone()));
                }
                CheckFrame::Record { cur_field, .. } => {
                    if !cur_field.is_empty() {
                        path.push(HazardPathSeg::Key(cur_field.clone()));
                    }
                }
            }
        }
        path
    }

    fn check_root(
        &mut self,
        scanner: &mut ByteScanner<'_>,
        root: NodeId,
    ) -> Result<(), CheckFailure> {
        let base_depth = self.frames.len();
        self.enter_node(scanner, root)?;

        while self.frames.len() > base_depth {
            self.step_top_frame(scanner)?;
        }
        Ok(())
    }

    fn check_depth(&self) -> Result<(), CheckFailure> {
        if self.frames.len() >= self.max_depth {
            return Err(CheckFailure {
                code: CheckFailureCode::TooDeep,
                path: String::new(),
                reason: format!("JSON text is nested deeper than {} levels", self.max_depth),
            });
        }
        Ok(())
    }

    fn enter_node(
        &mut self,
        scanner: &mut ByteScanner<'_>,
        node_id: NodeId,
    ) -> Result<(), CheckFailure> {
        if node_id == usize::MAX || matches!(self.plan.nodes[node_id], CompiledNode::Any | CompiledNode::EncodedValue | CompiledNode::OpaquePassthrough) {
            return self.enter_any(scanner);
        }
        match &self.plan.nodes[node_id] {
            CompiledNode::None => {
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::Null {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("null", found));
                }
                scanner.scan_null().map_err(scan_failure_to_check)
            }
            CompiledNode::Never => Err(CheckFailure {
                code: CheckFailureCode::ValueRefused,
                path: self.safe_path(),
                reason: "cannot read a value into Never".to_owned(),
            }),
            CompiledNode::Bool => {
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::Bool {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("bool", found));
                }
                let _ = scanner.scan_bool().map_err(scan_failure_to_check)?;
                Ok(())
            }
            CompiledNode::Int { range } => {
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::Number {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("int", found));
                }
                let num = scanner.scan_number().map_err(scan_failure_to_check)?;
                match num.kind {
                    NumKind::Float(_) => Err(self.wrong_kind("int", "float")),
                    NumKind::I64(v) => {
                        if *range == IntRange::SafeI53 && !(JS_MIN_SAFE_INT..=JS_MAX_SAFE_INT).contains(&v) {
                            return Err(self.value_refused("integer outside safe 53-bit range"));
                        }
                        if !(JS_MIN_SAFE_INT..=JS_MAX_SAFE_INT).contains(&v) {
                            self.push_hazard(JsonParseHazardKind::BigInt, num.range);
                        }
                        Ok(())
                    }
                    NumKind::U64(_) | NumKind::BigInt(_) => {
                        match *range {
                            IntRange::Any => {
                                self.push_hazard(JsonParseHazardKind::BigInt, num.range);
                                Ok(())
                            }
                            IntRange::SafeI53 => {
                                Err(self.value_refused("integer outside safe 53-bit range"))
                            }
                            IntRange::I64 => {
                                Err(self.value_refused("integer outside signed 64-bit range"))
                            }
                        }
                    }
                }
            }
            CompiledNode::Float => {
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::Number {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("float", found));
                }
                let num = scanner.scan_number().map_err(scan_failure_to_check)?;
                if let NumKind::BigInt(s) = num.kind {
                    let f = s.parse::<f64>().unwrap_or(f64::INFINITY);
                    if !f.is_finite() {
                        return Err(self.value_refused("an integer above the range of a float"));
                    }
                }
                Ok(())
            }
            CompiledNode::Str => {
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("str", found));
                }
                let _ = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?;
                Ok(())
            }
            CompiledNode::Bytes => {
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("base64 str for bytes", found));
                }
                let s = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?;
                validate_base64_str(&s).map_err(|msg| self.value_refused(msg))
            }
            CompiledNode::Uuid => {
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("UUID str", found));
                }
                let s = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?;
                if uuid::Uuid::try_parse(&s).is_ok() {
                    Ok(())
                } else {
                    Err(self.value_refused("invalid UUID"))
                }
            }
            CompiledNode::Datetime => {
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("ISO datetime str", found));
                }
                let s = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?;
                validate_iso_datetime(&s).map_err(|msg| self.value_refused(msg))
            }
            CompiledNode::Date => {
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("ISO date str", found));
                }
                let s = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?;
                if validate_iso_date(&s) {
                    Ok(())
                } else {
                    Err(self.value_refused("not an ISO date"))
                }
            }
            CompiledNode::Time => {
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("ISO time str", found));
                }
                let s = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?;
                if validate_iso_time(&s) {
                    Ok(())
                } else {
                    Err(self.value_refused("not an ISO time"))
                }
            }
            CompiledNode::PlainDatetime => {
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("ISO plain datetime str", found));
                }
                let s = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?;
                if validate_plain_datetime(&s) {
                    Ok(())
                } else {
                    Err(self.value_refused("not an ISO plain datetime"))
                }
            }
            CompiledNode::Duration => {
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::Number {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("int microseconds for duration", found));
                }
                let num = scanner.scan_number().map_err(scan_failure_to_check)?;
                match num.kind {
                    NumKind::Float(_) => Err(self.wrong_kind("int microseconds for duration", "float")),
                    NumKind::I64(v) => {
                        if !(JS_MIN_SAFE_INT..=JS_MAX_SAFE_INT).contains(&v) {
                            self.push_hazard(JsonParseHazardKind::BigInt, num.range);
                        }
                        Ok(())
                    }
                    NumKind::U64(_) | NumKind::BigInt(_) => {
                        self.push_hazard(JsonParseHazardKind::BigInt, num.range);
                        Ok(())
                    }
                }
            }
            CompiledNode::Decimal { accept_int } => {
                let kind = scanner.peek_kind().map_err(scan_failure_to_check)?;
                match kind {
                    JsonKind::String => {
                        let s = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?;
                        if validate_decimal_str(&s) {
                            Ok(())
                        } else {
                            Err(self.value_refused("invalid Decimal"))
                        }
                    }
                    JsonKind::Number if *accept_int => {
                        let num = scanner.scan_number().map_err(scan_failure_to_check)?;
                        if num.kind.is_float() {
                            return Err(self.wrong_kind("Decimal str", "float"));
                        }
                        if matches!(num.kind, NumKind::U64(_) | NumKind::BigInt(_))
                            || matches!(num.kind, NumKind::I64(v) if !(JS_MIN_SAFE_INT..=JS_MAX_SAFE_INT).contains(&v))
                        {
                            self.push_hazard(JsonParseHazardKind::BigInt, num.range);
                        }
                        Ok(())
                    }
                    _ => {
                        let found = peek_found_name(scanner)?;
                        Err(self.wrong_kind("Decimal str", found))
                    }
                }
            }
            CompiledNode::OpaqueId(kind) => {
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::String {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(&format!("str for {}", kind.class_name()), found));
                }
                let s = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?;
                if validate_opaque_id(*kind, &s) {
                    Ok(())
                } else {
                    Err(self.value_refused(&format!("not the text form of a {}", kind.class_name())))
                }
            }
            CompiledNode::TaskRunRef => self.check_task_run_ref(scanner),
            CompiledNode::DurableRunRef => self.check_workflow_run_ref(scanner, true),
            CompiledNode::GraphRunRef => self.check_workflow_run_ref(scanner, false),
            CompiledNode::Literal { set, display } => {
                let matched = check_literal_set(scanner, &mut self.scratch, set, false, self.max_depth)?;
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
                let kind = scanner.peek_kind().map_err(scan_failure_to_check)?;
                let kind_bit = peek_kind_bit(scanner, kind)?;
                if (set.allowed_kinds & kind_bit) == 0 {
                    let found = peek_found_name(scanner)?;
                    return Err(self.value_refused(&format!("a {found} is no value of {name}")));
                }
                let matched = check_literal_set(
                    scanner,
                    &mut self.scratch,
                    set,
                    *allow_int_for_float,
                    self.max_depth,
                )?;
                if matched || *open_fallback {
                    Ok(())
                } else {
                    Err(self.value_refused(&format!("not a value of {name}")))
                }
            }
            CompiledNode::Optional { inner } => {
                if scanner.peek_byte() == Some(b'n') {
                    return scanner.scan_null().map_err(scan_failure_to_check);
                }
                self.enter_node(scanner, *inner)
            }
            CompiledNode::Array { item } => {
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::Array {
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
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::Array {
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
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::Object {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("dict", found));
                }
                self.check_depth()?;
                let obj_start = scanner.pos();
                scanner.set_pos(obj_start + 1);
                self.frames.push(CheckFrame::Map {
                    key_node: *key,
                    val_node: *value,
                    key_is_plain_str: *key_is_plain_str,
                    entry_pos: 0,
                    seen_keys: HashSet::new(),
                    order: IndexOrderTracker::new(obj_start),
                    cur_raw_key: String::new(),
                    need_comma: false,
                });
                Ok(())
            }
            CompiledNode::Record(rec) => {
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::Object {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind(&format!("object for {}", rec.name), found));
                }
                self.check_depth()?;
                let obj_start = scanner.pos();
                scanner.set_pos(obj_start + 1);
                self.frames.push(CheckFrame::Record {
                    node: node_id,
                    seen: vec![false; rec.fields.len()],
                    entry_pos: 0,
                    cur_field: String::new(),
                    order: IndexOrderTracker::new(obj_start),
                    need_comma: false,
                });
                Ok(())
            }
            CompiledNode::RecordUnion {
                takes_none,
                members,
            } => {
                let kind = scanner.peek_kind().map_err(scan_failure_to_check)?;
                if kind == JsonKind::Null && *takes_none {
                    return scanner.scan_null().map_err(scan_failure_to_check);
                }
                if kind != JsonKind::Object {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("object for record union", found));
                }
                let start = scanner.pos();
                let target_node = select_record_union_member(scanner, members, self.max_depth)?;
                scanner.set_pos(start);
                match target_node {
                    Some(member_node) => self.enter_node(scanner, member_node),
                    None => Err(CheckFailure {
                        code: CheckFailureCode::NoUnionBranch,
                        path: self.safe_path(),
                        reason: "no record union member matched object".to_owned(),
                    }),
                }
            }
            CompiledNode::Union {
                takes_none,
                members,
            } => {
                let kind = scanner.peek_kind().map_err(scan_failure_to_check)?;
                if kind == JsonKind::Null && *takes_none {
                    return scanner.scan_null().map_err(scan_failure_to_check);
                }
                let start = scanner.pos();
                let range = scanner.skip_value(self.max_depth).map_err(scan_failure_to_check)?;
                let mut tried = Vec::new();
                for m in members {
                    let mut sub_scan = ByteScanner::from_pos(scanner.bytes(), start);
                    let mut sub = ByteChecker {
                        plan: self.plan,
                        mode: self.mode,
                        max_depth: self.max_depth.saturating_sub(self.frames.len()),
                        frames: Vec::new(),
                        scratch: Vec::new(),
                        hazards: Vec::new(),
                    };
                    match sub.check_root(&mut sub_scan, m.node) {
                        Ok(()) => {
                            if !sub.hazards.is_empty() {
                                let prefix = self.hazard_path();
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
                    let mut peek = ByteScanner::from_pos(scanner.bytes(), start);
                    peek_found_name(&mut peek)?
                };
                Err(CheckFailure {
                    code: CheckFailureCode::NoUnionBranch,
                    path: self.safe_path(),
                    reason: format!("no union branch matched {found}: {}", tried.join("; ")),
                })
            }
            CompiledNode::Completed { inner } => {
                if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::Object {
                    let found = peek_found_name(scanner)?;
                    return Err(self.wrong_kind("graph outcome ok object", found));
                }
                self.check_depth()?;
                let start = scanner.pos();
                scanner.set_pos(start + 1);
                let mut kind_ok = false;
                let mut val_start: Option<usize> = None;
                let mut seen_keys = HashSet::new();
                if !scanner.consume_byte(b'}') {
                    loop {
                        let k = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?.into_owned();
                        if !seen_keys.insert(k.clone()) {
                            return Err(self.duplicate_key(scanner.pos()));
                        }
                        if !scanner.consume_byte(b':') {
                            return Err(scan_failure_to_check(ScanFailure::Syntax("expected ':'".to_owned())));
                        }
                        if k == "kind" {
                            if scanner.peek_kind().map_err(scan_failure_to_check)? == JsonKind::String {
                                let s = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?;
                                kind_ok = s == "ok";
                            } else {
                                let _ = scanner.skip_value(self.max_depth).map_err(scan_failure_to_check)?;
                            }
                        } else if k == "value" {
                            scanner.skip_ws();
                            let vs = scanner.pos();
                            let _ = scanner.skip_value(self.max_depth).map_err(scan_failure_to_check)?;
                            val_start = Some(vs);
                        } else {
                            let _ = scanner.skip_value(self.max_depth).map_err(scan_failure_to_check)?;
                        }
                        if scanner.consume_byte(b',') {
                            continue;
                        }
                        if scanner.consume_byte(b'}') {
                            break;
                        }
                        return Err(scan_failure_to_check(ScanFailure::Syntax(
                            "expected ',' or '}'".to_owned(),
                        )));
                    }
                }
                let Some(vs) = val_start else {
                    return Err(self.wrong_kind("graph outcome ok object", "dict"));
                };
                if !kind_ok {
                    return Err(self.wrong_kind("graph outcome ok object", "dict"));
                }
                let end = scanner.pos();
                let mut sub_scan = ByteScanner::from_pos(scanner.bytes(), vs);
                self.check_root(&mut sub_scan, *inner)?;
                scanner.set_pos(end);
                Ok(())
            }
            CompiledNode::Any | CompiledNode::EncodedValue | CompiledNode::OpaquePassthrough => {
                unreachable!("handled above")
            }
        }
    }

    fn enter_any(&mut self, scanner: &mut ByteScanner<'_>) -> Result<(), CheckFailure> {
        match scanner.peek_kind().map_err(scan_failure_to_check)? {
            JsonKind::Null => scanner.scan_null().map_err(scan_failure_to_check),
            JsonKind::Bool => {
                let _ = scanner.scan_bool().map_err(scan_failure_to_check)?;
                Ok(())
            }
            JsonKind::Number => {
                let num = scanner.scan_number().map_err(scan_failure_to_check)?;
                match num.kind {
                    NumKind::I64(v) => {
                        if !(JS_MIN_SAFE_INT..=JS_MAX_SAFE_INT).contains(&v) {
                            self.push_hazard(JsonParseHazardKind::BigInt, num.range);
                        }
                    }
                    NumKind::U64(_) | NumKind::BigInt(_) => {
                        self.push_hazard(JsonParseHazardKind::BigInt, num.range);
                    }
                    NumKind::Float(f) => {
                        if f.fract() == 0.0 {
                            self.push_hazard(JsonParseHazardKind::IntegralFloat, num.range);
                        }
                    }
                }
                Ok(())
            }
            JsonKind::String => {
                let _ = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?;
                Ok(())
            }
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
                self.frames.push(CheckFrame::AnyObject {
                    entry_pos: 0,
                    seen_keys: HashSet::new(),
                    order: IndexOrderTracker::new(obj_start),
                    cur_raw_key: String::new(),
                    need_comma: false,
                });
                Ok(())
            }
        }
    }

    fn step_top_frame(&mut self, scanner: &mut ByteScanner<'_>) -> Result<(), CheckFailure> {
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
                    return Err(scan_failure_to_check(ScanFailure::Syntax(format!(
                        "JSON parse failed at byte {}: expected ',' or ']'",
                        scanner.pos()
                    ))));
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
                            return Err(self.value_refused(&format!(
                                "expected tuple of length {expected}"
                            )));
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
                    return Err(scan_failure_to_check(ScanFailure::Syntax(format!(
                        "JSON parse failed at byte {}: expected ',' or ']'",
                        scanner.pos()
                    ))));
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
                seen_keys,
                order,
                cur_raw_key,
                need_comma,
            } => {
                let (kn, vn, plain_str) = (*key_node, *val_node, *key_is_plain_str);
                if *need_comma {
                    if !scanner.consume_byte(b',') {
                        if scanner.consume_byte(b'}') {
                            let flagged = order.flagged;
                            let start = order.obj_start;
                            let end = scanner.pos();
                            let _ = self.frames.pop();
                            if flagged {
                                self.push_hazard(JsonParseHazardKind::IndexKeyOrder, start..end);
                            }
                            return Ok(());
                        }
                        return Err(scan_failure_to_check(ScanFailure::Syntax(format!(
                            "JSON parse failed at byte {}: expected ',' or '}}'",
                            scanner.pos()
                        ))));
                    }
                } else if scanner.consume_byte(b'}') {
                    let _ = self.frames.pop();
                    return Ok(());
                } else {
                    *need_comma = true;
                }
                let key_pos = scanner.pos();
                let key = scanner
                    .scan_str(&mut self.scratch)
                    .map_err(scan_failure_to_check)?
                    .into_owned();
                if self.mode == CheckMode::UserValue && is_engine_key(&key) {
                    return Err(CheckFailure {
                        code: CheckFailureCode::EngineKey,
                        path: String::new(),
                        reason: format!("JSON object holds a reserved engine key at byte {key_pos}"),
                    });
                }
                if !seen_keys.insert(key.clone()) {
                    return Err(self.duplicate_key(key_pos));
                }
                order.observe_key(&key);
                let pos_idx = *entry_pos;
                *entry_pos += 1;
                *cur_raw_key = key.clone();
                if !scanner.consume_byte(b':') {
                    return Err(scan_failure_to_check(ScanFailure::Syntax(format!(
                        "JSON parse failed at byte {}: expected ':'",
                        scanner.pos()
                    ))));
                }
                if !plain_str {
                    // Validate key string against key node.
                    let key_json = serde_json::to_string(&key).unwrap_or_default();
                    let mut ks = ByteScanner::new(key_json.as_bytes());
                    let mut sub = ByteChecker {
                        plan: self.plan,
                        mode: self.mode,
                        max_depth: self.max_depth,
                        frames: Vec::new(),
                        scratch: Vec::new(),
                        hazards: Vec::new(),
                    };
                    if let Err(mut fail) = sub.check_root(&mut ks, kn) {
                        let mut segs = Vec::new();
                        for f in &self.frames[..self.frames.len() - 1] {
                            push_safe_seg(&mut segs, f);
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
                    return Err(scan_failure_to_check(ScanFailure::Syntax(format!(
                        "JSON parse failed at byte {}: expected ',' or ']'",
                        scanner.pos()
                    ))));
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
                seen_keys,
                order,
                cur_raw_key,
                need_comma,
            } => {
                if *need_comma {
                    if !scanner.consume_byte(b',') {
                        if scanner.consume_byte(b'}') {
                            let flagged = order.flagged;
                            let start = order.obj_start;
                            let end = scanner.pos();
                            let _ = self.frames.pop();
                            if flagged {
                                self.push_hazard(JsonParseHazardKind::IndexKeyOrder, start..end);
                            }
                            return Ok(());
                        }
                        return Err(scan_failure_to_check(ScanFailure::Syntax(format!(
                            "JSON parse failed at byte {}: expected ',' or '}}'",
                            scanner.pos()
                        ))));
                    }
                } else if scanner.consume_byte(b'}') {
                    let _ = self.frames.pop();
                    return Ok(());
                } else {
                    *need_comma = true;
                }
                let key_pos = scanner.pos();
                let key = scanner
                    .scan_str(&mut self.scratch)
                    .map_err(scan_failure_to_check)?
                    .into_owned();
                if self.mode == CheckMode::UserValue && is_engine_key(&key) {
                    return Err(CheckFailure {
                        code: CheckFailureCode::EngineKey,
                        path: String::new(),
                        reason: format!("JSON object holds a reserved engine key at byte {key_pos}"),
                    });
                }
                if !seen_keys.insert(key.clone()) {
                    return Err(self.duplicate_key(key_pos));
                }
                order.observe_key(&key);
                *entry_pos += 1;
                *cur_raw_key = key;
                if !scanner.consume_byte(b':') {
                    return Err(scan_failure_to_check(ScanFailure::Syntax(format!(
                        "JSON parse failed at byte {}: expected ':'",
                        scanner.pos()
                    ))));
                }
                self.enter_any(scanner)
            }
        }
    }

    fn step_record_frame(&mut self, scanner: &mut ByteScanner<'_>) -> Result<(), CheckFailure> {
        let (node_id, need_comma, entry_pos) = match self.frames.last_mut() {
            Some(CheckFrame::Record {
                node,
                need_comma,
                entry_pos,
                ..
            }) => (*node, *need_comma, *entry_pos),
            _ => unreachable!("expected Record frame"),
        };

        let is_end = if need_comma {
            if scanner.consume_byte(b',') {
                false
            } else if scanner.consume_byte(b'}') {
                true
            } else {
                return Err(scan_failure_to_check(ScanFailure::Syntax(format!(
                    "JSON parse failed at byte {}: expected ',' or '}}'",
                    scanner.pos()
                ))));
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
                    if f.required && !seen[i] {
                        return Err(CheckFailure {
                            code: CheckFailureCode::MemberMissing,
                            path: self.safe_path(),
                            reason: format!("{} missing required member '{}'", rec.name, f.name),
                        });
                    }
                }
            }
            if order.flagged {
                self.push_hazard(JsonParseHazardKind::IndexKeyOrder, order.obj_start..scanner.pos());
            }
            return Ok(());
        }

        let key_pos = scanner.pos();
        let key_cow = scanner
            .scan_str(&mut self.scratch)
            .map_err(scan_failure_to_check)?;
        if self.mode == CheckMode::UserValue && is_engine_key(&key_cow) {
            return Err(CheckFailure {
                code: CheckFailureCode::EngineKey,
                path: String::new(),
                reason: format!("JSON object holds a reserved engine key at byte {key_pos}"),
            });
        }
        if !scanner.consume_byte(b':') {
            return Err(scan_failure_to_check(ScanFailure::Syntax(format!(
                "JSON parse failed at byte {}: expected ':'",
                scanner.pos()
            ))));
        }

        let CompiledNode::Record(rec) = &self.plan.nodes[node_id] else {
            unreachable!("Record node");
        };
        let Some(fidx) = rec.lookup(&key_cow) else {
            let mut segs = Vec::new();
            for f in &self.frames[..self.frames.len() - 1] {
                push_safe_seg(&mut segs, f);
            }
            segs.push(SafePathSeg::Entry(entry_pos));
            return Err(CheckFailure {
                code: CheckFailureCode::MemberNotInType,
                path: format_safe_path(&segs),
                reason: "the member is not named by its type, so it would be dropped".to_owned(),
            });
        };

        let fnode = rec.fields[fidx].node;
        let fname = rec.fields[fidx].name.clone();
        if let Some(CheckFrame::Record {
            seen,
            entry_pos: ep,
            cur_field,
            order,
            ..
        }) = self.frames.last_mut()
        {
            if seen[fidx] {
                return Err(self.duplicate_key(key_pos));
            }
            seen[fidx] = true;
            *ep += 1;
            *cur_field = fname;
            order.observe_key(&key_cow);
        }
        self.enter_node(scanner, fnode)
    }

    fn check_task_run_ref(&mut self, scanner: &mut ByteScanner<'_>) -> Result<(), CheckFailure> {
        if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::Object {
            let found = peek_found_name(scanner)?;
            return Err(self.wrong_kind("object for TaskRunRef", found));
        }
        self.check_depth()?;
        scanner.set_pos(scanner.pos() + 1);
        let mut seen_id = false;
        let mut seen_name = false;
        let mut seen_keys = HashSet::new();
        if !scanner.consume_byte(b'}') {
            loop {
                let kp = scanner.pos();
                let k = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?.into_owned();
                if !seen_keys.insert(k.clone()) {
                    return Err(self.duplicate_key(kp));
                }
                if !scanner.consume_byte(b':') {
                    return Err(scan_failure_to_check(ScanFailure::Syntax("expected ':'".to_owned())));
                }
                match k.as_str() {
                    "id" => {
                        seen_id = true;
                        if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::String {
                            let found = peek_found_name(scanner)?;
                            return Err(self.wrong_kind("str for TaskRunId", found));
                        }
                        let s = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?;
                        if TaskRunIdText::parse(&s).is_err() {
                            return Err(self.value_refused("not the text form of a TaskRunId"));
                        }
                    }
                    "task_name" => {
                        seen_name = true;
                        match scanner.peek_kind().map_err(scan_failure_to_check)? {
                            JsonKind::Null => scanner.scan_null().map_err(scan_failure_to_check)?,
                            JsonKind::String => {
                                let _ = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?;
                            }
                            _ => {
                                let found = peek_found_name(scanner)?;
                                return Err(self.wrong_kind("str or None", found));
                            }
                        }
                    }
                    _ => {
                        let _ = scanner.skip_value(self.max_depth).map_err(scan_failure_to_check)?;
                    }
                }
                if scanner.consume_byte(b',') {
                    continue;
                }
                if scanner.consume_byte(b'}') {
                    break;
                }
                return Err(scan_failure_to_check(ScanFailure::Syntax(
                    "expected ',' or '}'".to_owned(),
                )));
            }
        }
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
        scanner: &mut ByteScanner<'_>,
        is_durable: bool,
    ) -> Result<(), CheckFailure> {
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
        if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::Object {
            let found = peek_found_name(scanner)?;
            return Err(self.wrong_kind(&format!("object for {cls}"), found));
        }
        self.check_depth()?;
        scanner.set_pos(scanner.pos() + 1);
        let (mut seen_id, mut seen_form, mut seen_name, mut seen_ver) = (false, false, false, false);
        let mut seen_keys = HashSet::new();
        if !scanner.consume_byte(b'}') {
            loop {
                let kp = scanner.pos();
                let k = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?.into_owned();
                if !seen_keys.insert(k.clone()) {
                    return Err(self.duplicate_key(kp));
                }
                if !scanner.consume_byte(b':') {
                    return Err(scan_failure_to_check(ScanFailure::Syntax("expected ':'".to_owned())));
                }
                match k.as_str() {
                    "id" => {
                        seen_id = true;
                        if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::String {
                            let found = peek_found_name(scanner)?;
                            return Err(self.wrong_kind("str for WorkflowRunId", found));
                        }
                        let s = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?;
                        if WorkflowRunIdText::parse(&s).is_err() {
                            return Err(self.value_refused("not the text form of a WorkflowRunId"));
                        }
                    }
                    "form" => {
                        seen_form = true;
                        if scanner.peek_kind().map_err(scan_failure_to_check)? != JsonKind::String {
                            let found = peek_found_name(scanner)?;
                            return Err(self.wrong_kind("str", found));
                        }
                        let s = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?;
                        if s != expected_form {
                            return Err(self.value_refused(&format!(
                                "a {cls} needs form {expected_form:?}, got another form"
                            )));
                        }
                    }
                    "workflow_name" => {
                        seen_name = true;
                        match scanner.peek_kind().map_err(scan_failure_to_check)? {
                            JsonKind::Null => scanner.scan_null().map_err(scan_failure_to_check)?,
                            JsonKind::String => {
                                let _ = scanner.scan_str(&mut self.scratch).map_err(scan_failure_to_check)?;
                            }
                            _ => {
                                let found = peek_found_name(scanner)?;
                                return Err(self.wrong_kind("str or None", found));
                            }
                        }
                    }
                    "workflow_version" => {
                        seen_ver = true;
                        match scanner.peek_kind().map_err(scan_failure_to_check)? {
                            JsonKind::Null => scanner.scan_null().map_err(scan_failure_to_check)?,
                            JsonKind::Number => {
                                let n = scanner.scan_number().map_err(scan_failure_to_check)?;
                                if n.kind.is_float() {
                                    return Err(self.wrong_kind("int or None", "float"));
                                }
                            }
                            _ => {
                                let found = peek_found_name(scanner)?;
                                return Err(self.wrong_kind("int or None", found));
                            }
                        }
                    }
                    _ => {
                        let _ = scanner.skip_value(self.max_depth).map_err(scan_failure_to_check)?;
                    }
                }
                if scanner.consume_byte(b',') {
                    continue;
                }
                if scanner.consume_byte(b'}') {
                    break;
                }
                return Err(scan_failure_to_check(ScanFailure::Syntax(
                    "expected ',' or '}'".to_owned(),
                )));
            }
        }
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

    fn push_hazard(&mut self, kind: JsonParseHazardKind, range: std::ops::Range<usize>) {
        self.hazards.push(JsonParseHazard {
            kind,
            path: self.hazard_path(),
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

    #[cold]
    fn duplicate_key(&self, offset: usize) -> CheckFailure {
        CheckFailure {
            code: CheckFailureCode::DuplicateKey,
            path: self.safe_path(),
            reason: format!("JSON object repeats the key at byte {offset}"),
        }
    }
}

fn push_safe_seg(segs: &mut Vec<SafePathSeg>, f: &CheckFrame) {
    match f {
        CheckFrame::Array { index, .. }
        | CheckFrame::Tuple { index, .. }
        | CheckFrame::AnyArray { index, .. } => segs.push(SafePathSeg::Index(*index)),
        CheckFrame::Map { entry_pos, .. } | CheckFrame::AnyObject { entry_pos, .. } => {
            segs.push(SafePathSeg::Entry(entry_pos.saturating_sub(1)));
        }
        CheckFrame::Record { cur_field, .. } => {
            if !cur_field.is_empty() {
                segs.push(SafePathSeg::Field(cur_field.clone()));
            }
        }
    }
}

fn scan_failure_to_check(err: ScanFailure) -> CheckFailure {
    match err {
        ScanFailure::Syntax(reason) => CheckFailure {
            code: CheckFailureCode::BytesNotJson,
            path: String::new(),
            reason,
        },
        ScanFailure::NonStandardConstant(c) => CheckFailure {
            code: CheckFailureCode::NonStandardConstant,
            path: String::new(),
            reason: format!("Non-standard JSON constant is not allowed: {c}"),
        },
        ScanFailure::IntegerTooLong { offset } => CheckFailure {
            code: CheckFailureCode::IntegerTooLong,
            path: String::new(),
            reason: format!("JSON integer at byte {offset} has more than 4300 digits"),
        },
        ScanFailure::NonFiniteFloat { .. } => CheckFailure {
            code: CheckFailureCode::NonFiniteFloat,
            path: String::new(),
            reason: "JSON number is outside the finite binary64 range".to_owned(),
        },
        ScanFailure::LoneSurrogate { .. } => CheckFailure {
            code: CheckFailureCode::LoneSurrogate,
            path: String::new(),
            reason: "JSON string holds a lone surrogate".to_owned(),
        },
        ScanFailure::TooDeep { limit } => CheckFailure {
            code: CheckFailureCode::TooDeep,
            path: String::new(),
            reason: format!("JSON text is nested deeper than {limit} levels"),
        },
    }
}

fn peek_found_name(scanner: &mut ByteScanner<'_>) -> Result<&'static str, CheckFailure> {
    let saved = scanner.pos();
    let kind = scanner.peek_kind().map_err(scan_failure_to_check)?;
    if kind != JsonKind::Number {
        return Ok(kind.found_name(false));
    }
    let num = scanner.scan_number().map_err(scan_failure_to_check)?;
    scanner.set_pos(saved);
    Ok(num.kind.found_name())
}

fn peek_kind_bit(scanner: &mut ByteScanner<'_>, kind: JsonKind) -> Result<u8, CheckFailure> {
    match kind {
        JsonKind::Null => Ok(KIND_NULL),
        JsonKind::Bool => Ok(KIND_BOOL),
        JsonKind::String => Ok(KIND_STR),
        JsonKind::Array => Ok(KIND_ARRAY),
        JsonKind::Object => Ok(KIND_OBJECT),
        JsonKind::Number => {
            let saved = scanner.pos();
            let num = scanner.scan_number().map_err(scan_failure_to_check)?;
            scanner.set_pos(saved);
            Ok(if num.kind.is_float() {
                KIND_FLOAT
            } else {
                KIND_INT
            })
        }
    }
}

/// Select the matching member of a `record_union` by scanning top-level keys
/// and literal field values in one pass against `members`'s `known`, `required`,
/// and `literals` marks (matching `RECORD_UNION_MEMBERS_OVERLAP`).
fn select_record_union_member(
    scanner: &mut ByteScanner<'_>,
    members: &[CompiledUnionMember],
    max_depth: usize,
) -> Result<Option<NodeId>, CheckFailure> {
    scanner.set_pos(scanner.pos() + 1); // skip '{'
    let mut scratch = Vec::new();
    let mut keys: Vec<(String, std::ops::Range<usize>)> = Vec::new();
    if !scanner.consume_byte(b'}') {
        loop {
            let k = scanner
                .scan_str(&mut scratch)
                .map_err(scan_failure_to_check)?
                .into_owned();
            if !scanner.consume_byte(b':') {
                return Err(scan_failure_to_check(ScanFailure::Syntax(
                    "expected ':'".to_owned(),
                )));
            }
            let vr = scanner.skip_value(max_depth).map_err(scan_failure_to_check)?;
            keys.push((k, vr));
            if scanner.consume_byte(b',') {
                continue;
            }
            if scanner.consume_byte(b'}') {
                break;
            }
            return Err(scan_failure_to_check(ScanFailure::Syntax(
                "expected ',' or '}'".to_owned(),
            )));
        }
    }

    for m in members {
        if !keys.iter().all(|(k, _)| m.known.contains(k)) {
            continue;
        }
        if !m
            .required
            .iter()
            .all(|req| keys.iter().any(|(k, _)| k == req))
        {
            continue;
        }
        let mut literals_ok = true;
        for (lname, lset) in &m.literals {
            if let Some((_, vr)) = keys.iter().find(|(k, _)| k == lname) {
                let mut ls = ByteScanner::new(&scanner.bytes()[vr.clone()]);
                if !check_literal_set(&mut ls, &mut scratch, lset, false, max_depth)? {
                    literals_ok = false;
                    break;
                }
            }
        }
        if literals_ok {
            return Ok(Some(m.node));
        }
    }
    Ok(None)
}

fn check_literal_set(
    scanner: &mut ByteScanner<'_>,
    scratch: &mut Vec<u8>,
    set: &CompiledLiteralSet,
    allow_int_for_float: bool,
    max_depth: usize,
) -> Result<bool, CheckFailure> {
    match scanner.peek_kind().map_err(scan_failure_to_check)? {
        JsonKind::Null => {
            scanner.scan_null().map_err(scan_failure_to_check)?;
            Ok(set.has_null)
        }
        JsonKind::Bool => {
            let b = scanner.scan_bool().map_err(scan_failure_to_check)?;
            Ok(if b { set.has_true } else { set.has_false })
        }
        JsonKind::String => {
            let s = scanner.scan_str(scratch).map_err(scan_failure_to_check)?;
            Ok(set.strs.contains(s.as_ref()))
        }
        JsonKind::Number => {
            let num = scanner.scan_number().map_err(scan_failure_to_check)?;
            match num.kind {
                NumKind::Float(f) => Ok(set.floats.iter().any(|&v| v == f)),
                NumKind::I64(v) => {
                    if set.ints.contains(num.lexeme) {
                        return Ok(true);
                    }
                    if allow_int_for_float {
                        let fv = v as f64;
                        return Ok(set.floats.iter().any(|&f| f == fv));
                    }
                    Ok(false)
                }
                NumKind::U64(_) | NumKind::BigInt(_) => Ok(set.ints.contains(num.lexeme)),
            }
        }
        JsonKind::Array | JsonKind::Object => {
            let range = scanner.skip_value(max_depth).map_err(scan_failure_to_check)?;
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
    if len % 4 != 0 {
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
    // Check space separator (`YYYY-MM-DD HH:MM:SS+00:00`) or naive rejection.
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

/// Validate a finite decimal string (`[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?`).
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
        assert_eq!(ok.hazards[0].path, vec![HazardPathSeg::Key("order_id".to_owned())]);
        assert_eq!(
            &raw[ok.hazards[0].offset..ok.hazards[0].offset + ok.hazards[0].len],
            b"9007199254740993"
        );
        assert_eq!(ok.hazards[1].kind, JsonParseHazardKind::IndexKeyOrder);
        assert_eq!(ok.hazards[1].path, vec![HazardPathSeg::Key("meta".to_owned())]);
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

        let surr = br#"{"order_id":1,"price":"1","payment":{"kind":"card","last4":"\uD800"},"meta":{}}"#;
        let err = plan.check_bytes(surr, CheckMode::Stored).expect_err("surrogate");
        assert_eq!(err.code, CheckFailureCode::LoneSurrogate);

        let extra = br#"{"order_id":1,"secretKey":99,"price":"1","payment":{"kind":"card","last4":"1234"},"meta":{}}"#;
        let err = plan.check_bytes(extra, CheckMode::Stored).expect_err("extra");
        assert_eq!(err.code, CheckFailureCode::MemberNotInType);
        assert_eq!(err.path, "[entry 1]");
        assert!(!err.reason.contains("secretKey") && !err.path.contains("secretKey"));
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
}

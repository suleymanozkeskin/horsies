//! The facts that only the host can read and that the static rules of the core
//! need: the kind of each retry code of a task, what the body of a durable
//! function calls, and the wake-up time limit of the config.
//!
//! Each client reads these facts from its own definitions and bodies. The core
//! never reads host code to find them.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::time::Duration;

use crate::catalog::BuiltInCode;
use crate::check_words::declared::DeclaredNumber;
use crate::check_words::problem::DefinitionSite;
use crate::core::declarations::WaitTarget;

/// The most retry codes that one task names, and the most calls of one kind
/// that one durable body makes. It is the bound of the lists of a workflow
/// version (`WORKFLOW_DEFINITION_LIST_MAXIMUM`), from which the calls of a
/// body are derived.
pub const CHECK_INPUT_LIST_MAXIMUM: usize = 1_000;

/// The most check inputs of one graph version. The check runs the builder of
/// the graph one time for each, so the bound limits the time of one check.
/// Declared bound of the API model (`check_inputs`, 1 to 100).
pub const GRAPH_CHECK_INPUT_MAXIMUM: usize = 100;

/// The most entries of each list of `Definitions`: its tasks, its workflow
/// versions and its schedules. Declared bound of the API model (0 to 10,000).
pub const DEFINITION_LIST_MAXIMUM: usize = 10_000;

/// The deepest nesting that a client follows when it walks the builders of
/// graphs that start child graphs (`CHILD_NESTING_CANNOT_END`). It equals the
/// nesting depth that a run can reach (`CHILD_DEPTH_LIMIT_REACHED`).
pub const CHILD_NESTING_WALK_DEPTH_MAXIMUM: u32 = 32;

/// The most bytes of source that the scan of one body reads. A client that
/// finds a longer source reports `BODY_SCAN_BOUND_REACHED` and does not scan
/// it. The bound limits the memory and the time of one scan.
pub const BODY_SCAN_SOURCE_MAXIMUM_BYTES: usize = 1_048_576;

/// The deepest nesting that the scan of one body follows. A client that
/// finds a deeper body reports `BODY_SCAN_BOUND_REACHED`. The bound limits
/// the depth of the walk over the syntax tree of the body.
pub const BODY_SCAN_DEPTH_MAXIMUM: u32 = 256;

/// One code that the retry policy of a task names. The client knows which of
/// the two it is, so the core does not guess it from the text.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RetryCodeDeclaration {
    /// A built-in code.
    BuiltIn(BuiltInCode),
    /// An error code that the task declares.
    Declared(String),
}

/// The form of the body of a durable function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BodyKind {
    Async,
    Blocking,
}

/// One call that the scan of a durable body found, with the site of the call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScannedCall {
    pub target: WaitTarget,
    pub site: DefinitionSite,
}

impl ScannedCall {
    /// The call of `target` at `site`. Pure.
    pub fn new(target: WaitTarget, site: DefinitionSite) -> Self {
        Self { target, site }
    }
}

/// What the scan of the body of one durable function version found. Each list
/// holds each target once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurableBodyScan {
    pub workflow_name: String,
    pub version: DeclaredNumber,
    pub body_kind: BodyKind,
    /// The tasks and workflows that the body runs or starts as steps.
    pub step_calls: Vec<ScannedCall>,
    /// The runs that the body only observes.
    pub observed_calls: Vec<ScannedCall>,
    /// The runs that the body sends or starts without waiting.
    pub sent_calls: Vec<ScannedCall>,
    /// The tasks that the body runs as inline steps.
    pub inline_step_tasks: Vec<ScannedCall>,
}

/// One union of records in a declared type, as the client that reads the type sends it to the core check.
/// The core rule `RECORD_UNION_MEMBERS_OVERLAP` reads the member shapes; a client that cannot inspect its
/// declared types (Rust serde types) sends an empty list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordUnionDeclaration {
    /// The subject text of a problem of this union: `task <name>` or `workflow <name> version <n>`.
    pub subject: String,
    /// Where the union stands in the declared type, for example `input` or `output.items[]`.
    pub location: String,
    /// The members of the union that are records (object schemas), in declaration order.
    pub members: Vec<RecordMemberShape>,
    /// The site of the definition that holds the union.
    pub site: DefinitionSite,
}

/// The shape of one record member of a union: the object keys it accepts, the keys it requires, and the literal
/// constraints of its fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordMemberShape {
    /// The client's name of the record (a Python class name, or `object` where the schema has no name).
    pub name: String,
    /// Every JSON object key that the member accepts.
    pub fields: Vec<String>,
    /// The JSON object keys that the member requires.
    pub required: Vec<String>,
    /// The fields whose declared type is a finite set of literal values.
    pub literals: Vec<RecordLiteralField>,
}

/// One field of a record member whose declared type is a literal: a finite set of accepted value tokens. A token
/// carries its value kind, so the tokens `i:1` and `s:1` differ.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordLiteralField {
    pub name: String,
    pub values: Vec<String>,
}

/// The wake-up time limit that rules compare with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeUpTimeLimit {
    /// The config has a worker, with this wake-up time limit.
    OfWorker(Duration),
    /// The config has no worker: no time limit to compare with.
    NoWorker,
}

//! The macros of horsies API v10, Rust.
//!
//! - `#[derive(HorsiesError)]` declares the closed error enum of a task or a durable function. It writes
//!   `impl horsies::HorsiesError` (the code of a value, and the list of codes) and one associated constant per variant,
//!   named by its code and typed `horsies::ErrorCode<Self>` (`ChargeError::GATEWAY_TIMEOUT`), so a retry policy names
//!   only codes of the task's own error type. A missing code, a repeated code or a code outside the grammar is a
//!   compile error.
//! - `#[horsies::task]` is required on `impl Task` and `impl BlockingTask`. It writes the hidden trait item
//!   `TASK_ATTRIBUTE`, so an impl without the attribute does not compile. In the client the attribute also puts
//!   `#[deny(unused_must_use)]` on the body function `run`, so a task body that drops an outcome does not compile.
//! - `#[horsies::workflow]` is required on `impl DurableFunction`, `impl BlockingDurableFunction` and `impl Graph`. It
//!   writes the hidden trait item `BODY_FACTS`, so an impl without the attribute does not compile. In the client the
//!   attribute also scans the `run` or `build` body at compile time (the floor lists of the body scan: clock,
//!   randomness, network, database, environment, files, concurrency, unordered iteration, swallowed suspend, record
//!   calls) and gives one `compile_error!` per finding at the span of the call. This design crate writes the item and
//!   does not scan.
//!
//! Written with no `syn` or `quote` (no crates.io on this machine).

use proc_macro::{Delimiter, Group, TokenStream, TokenTree};

/// The most bytes of an error code.
const CODE_BYTES_MAXIMUM: usize = 64;

/// The outcome kinds and the reason names and codes of the model. A declared error code equal to one of them is
/// refused at its definition, so a code never reads as an outcome or a reason.
// The list comes from the model (outcomes.toml, reasons.toml, the ReasonCode
// catalog); `horsies check` refuses the built-in code names (`ERROR_CODE_RESERVED`).
const RESERVED_CODES: &[&str] = &[
    "ALREADY_FIRED",
    "ALREADY_IN_TARGET_STATE",
    "APPLIED",
    "APPLY_REFUSED",
    "BATCH_ITEM_KEY_CONFLICT",
    "BATCH_ITEM_REFUSED",
    "BATCH_ITEM_RUN_LIMIT_FULL",
    "BATCH_SENT",
    "BATCH_SENT_ON_COMMIT",
    "BATCH_STARTED",
    "CALLER_TRANSACTION_FAILED",
    "CALL_NOT_COMMITTED",
    "CALL_NOT_COMMITTED_YET",
    "CALL_NOT_YET_APPLIED",
    "CANCELLED",
    "CANCEL_REFUSED_TASK_RUNNING",
    "CHILD_STEP_RELEASED",
    "COMMAND_NOT_ALLOWED_IN_STATE",
    "COMMAND_ON_OWN_RUN",
    "COMMITTED",
    "COMPLETED",
    "CREATED",
    "DEADLINE_PASSED",
    "DEPLOY_ERROR",
    "EARLIER_END_REQUEST_KEPT",
    "EIGHTH",
    "END_JOIN_NOT_MET",
    "END_REQUESTED",
    "END_REQUEST_RECORDED",
    "ERR",
    "FEED_EMPTY",
    "FEED_GAP",
    "FEED_POSITION_AHEAD_OF_READER",
    "FEED_READER_NOT_REGISTERED",
    "FEED_WINDOW",
    "FIFTH",
    "FIRED",
    "FIRE_TIME_TAKEN_BY_ANOTHER_RUN",
    "FIRST",
    "FOUND",
    "FOURTH",
    "GRAPH_NOT_BUILT_YET",
    "ID_RANGE_CLOSED",
    "INVALID_CALL",
    "INVALID_CONFIG",
    "KEY_CONFLICT",
    "KEY_RUN_ENDED_INSIDE_WINDOW",
    "KEY_RUN_ENDED_KEY_KEPT_FOREVER",
    "KEY_RUN_ENDING",
    "LIVE_CHECK_FOUND_PROBLEMS",
    "LIVE_CHECK_PASSED",
    "LOST_REPLY",
    "MAX_OPEN_CHANGED",
    "MAYBE_APPLIED",
    "MAYBE_BATCH_SENT",
    "MAYBE_BATCH_STARTED",
    "MAYBE_COMMITTED",
    "MAYBE_CREATED",
    "MAYBE_FIRED",
    "MAYBE_READ",
    "MAYBE_REGISTERED",
    "MAYBE_REMOVED",
    "MAYBE_RERUN",
    "MAYBE_SENT",
    "MAYBE_SIGNALED",
    "MAYBE_SIGNALED_OR_STARTED",
    "MAYBE_STARTED",
    "NEW_SEGMENT_WITH_OPEN_STEPS",
    "NODE_SKIPPED",
    "NOT_APPLIED",
    "NOT_CHECKED",
    "NOT_COMMITTED",
    "NOT_COMPLETED",
    "NOT_CREATED",
    "NOT_FIRED",
    "NOT_PUBLISHED_YET",
    "NOT_QUARANTINED",
    "NOT_READ",
    "NOT_REGISTERED",
    "NOT_REMOVED",
    "NOT_RERUN",
    "NOT_SENT",
    "NOT_SIGNALED",
    "NOT_SIGNALED_OR_STARTED",
    "NOT_STARTED",
    "NOT_TESTED",
    "NO_CHANGE_YET",
    "NO_NEW_VALUE_YET",
    "NO_OUTPUT_YET",
    "NO_RUN_FOR_KEY",
    "NO_STOP_REQUEST",
    "OK",
    "OUTCOME_UNKNOWABLE",
    "OUTPUT_DONE",
    "OUTPUT_READ",
    "PUBLISHED",
    "QUARANTINE_NOT_CURRENT",
    "READER_ALREADY_ABSENT",
    "READER_ALREADY_REGISTERED",
    "READER_REGISTERED",
    "READER_REMOVED",
    "REPEAT_REFUSED_FIRST_CALL_NOT_COMMITTED",
    "REPLAY_CLEAN",
    "REPLAY_FOUND_PROBLEMS",
    "REPLAY_INCOMPLETE",
    "REPLIED",
    "REPLY_NOT_COMING",
    "RERUN",
    "RERUN_HELD",
    "RERUN_ON_COMMIT",
    "RERUN_REFUSED_SOURCE_COMPLETED",
    "RERUN_REFUSED_SOURCE_NOT_ENDED",
    "RERUN_SOURCE_IS_CHILD",
    "ROLLED_BACK",
    "RUN_ALREADY_ENDED",
    "RUN_DROPPED_BY_RETENTION",
    "RUN_ENDED_VALUE_TOO_LARGE",
    "RUN_LIMIT_FULL",
    "RUN_NOT_FOUND",
    "RUN_NOT_FOUND_MAY_STILL_COMMIT",
    "RUN_OF_ANOTHER_DEFINITION",
    "SCHEDULE_NAME_TAKEN",
    "SCHEDULE_OWNED_BY_CODE",
    "SCHEDULE_WAS_REMOVED",
    "SECOND",
    "SEEN",
    "SEND_BATCH_HELD",
    "SEND_HELD",
    "SENT",
    "SENT_ON_COMMIT",
    "SEVENTH",
    "SIGNALED",
    "SIGNALED_OPEN_RUN",
    "SIGNAL_BUFFER_FULL",
    "SIGNAL_DEDUP_KEY_CONFLICT",
    "SIGNAL_HELD",
    "SIGNAL_OR_START_HELD",
    "SIGNAL_RECEIVED",
    "SIGNAL_REFUSED_WORKFLOW_RUN_ENDING",
    "SIXTH",
    "STARTED",
    "STARTED_WITH_SIGNAL",
    "START_BATCH_HELD",
    "START_HELD",
    "STEP_LIMIT_REACHED",
    "STEP_NOT_IN_GRAPH",
    "STEP_NOT_RECORDED_YET",
    "STILL_OPEN",
    "STOP_REQUESTED",
    "SUBJECT_NOT_ENDED",
    "SYSTEM_FAILURE",
    "TASK_RUN_IS_STEP_OF_WORKFLOW_RUN",
    "THIRD",
    "TIME_REACHED",
    "TOKEN_OF_ANOTHER_RUN",
    "TRANSIENT_ERROR",
    "VALUE_ERASED",
    "VERSION_MOVE_CHANGES_RUN_LIMIT",
    "VERSION_MOVE_DROPS_BUFFERED_SIGNAL",
    "VERSION_MOVE_RECORDED",
    "WAIT_TARGET_RUNS_INSIDE_WAKE_UP",
    "WORKER_ALREADY_DECLARED_DEAD",
    "WORKER_NOT_FOUND",
];

#[proc_macro_derive(HorsiesError, attributes(horsies))]
pub fn derive_horsies_error(input: TokenStream) -> TokenStream {
    match parse_enum(input) {
        Ok(parsed) => render(&parsed),
        Err(message) => format!("::core::compile_error!({message:?});")
            .parse()
            .expect("a compile_error! call parses"),
    }
}

/// The form of a variant, for its match pattern.
enum VariantForm {
    Named,
    Tuple,
    Unit,
}

struct CodedVariant {
    name: String,
    form: VariantForm,
    code: String,
}

struct ParsedEnum {
    name: String,
    variants: Vec<CodedVariant>,
}

fn is_attribute_start(tokens: &[TokenTree], index: usize) -> bool {
    matches!(
        (tokens.get(index), tokens.get(index + 1)),
        (Some(TokenTree::Punct(punct)), Some(TokenTree::Group(group)))
            if punct.as_char() == '#' && group.delimiter() == Delimiter::Bracket
    )
}

fn parse_enum(input: TokenStream) -> Result<ParsedEnum, String> {
    let tokens: Vec<TokenTree> = input.into_iter().collect();
    let mut index = 0;
    while is_attribute_start(&tokens, index) {
        index += 2;
    }
    if matches!(tokens.get(index), Some(TokenTree::Ident(ident)) if ident.to_string() == "pub") {
        index += 1;
        if matches!(tokens.get(index), Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Parenthesis)
        {
            index += 1;
        }
    }
    if !matches!(tokens.get(index), Some(TokenTree::Ident(ident)) if ident.to_string() == "enum") {
        return Err("HorsiesError is derived only for an enum".to_string());
    }
    let name = match tokens.get(index + 1) {
        Some(TokenTree::Ident(ident)) => ident.to_string(),
        _ => return Err("HorsiesError: expected the enum name".to_string()),
    };
    let body = match tokens.get(index + 2) {
        Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Brace => group.stream(),
        _ => return Err("HorsiesError stub: generic enums are not handled".to_string()),
    };
    let variants = parse_variants(body)?;
    Ok(ParsedEnum { name, variants })
}

fn parse_variants(body: TokenStream) -> Result<Vec<CodedVariant>, String> {
    let mut variants: Vec<CodedVariant> = Vec::new();
    let mut segment: Vec<TokenTree> = Vec::new();
    let mut segments: Vec<Vec<TokenTree>> = Vec::new();
    for token in body {
        match &token {
            TokenTree::Punct(punct) if punct.as_char() == ',' => {
                segments.push(std::mem::take(&mut segment))
            }
            _ => segment.push(token),
        }
    }
    if !segment.is_empty() {
        segments.push(segment);
    }
    for tokens in segments {
        let mut index = 0;
        let mut code: Option<String> = None;
        while is_attribute_start(&tokens, index) {
            if let Some(TokenTree::Group(group)) = tokens.get(index + 1) {
                if let Some(found) = code_of_attribute(group.stream())? {
                    code = Some(found);
                }
            }
            index += 2;
        }
        let name = match tokens.get(index) {
            Some(TokenTree::Ident(ident)) => ident.to_string(),
            _ => return Err("HorsiesError: expected a variant name".to_string()),
        };
        let form = match tokens.get(index + 1) {
            Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Brace => {
                VariantForm::Named
            }
            Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Parenthesis => {
                VariantForm::Tuple
            }
            _ => VariantForm::Unit,
        };
        let Some(code) = code else {
            return Err(format!(
                "HorsiesError: missing #[horsies(code = \"CODE\")] on {name}"
            ));
        };
        if !is_valid_code(&code) {
            return Err(format!(
                "HorsiesError: {code:?}: an error code is A-Z first, then A-Z, 0-9 or _, 1 to 64 bytes"
            ));
        }
        if RESERVED_CODES.contains(&code.as_str()) {
            return Err(format!(
                "HorsiesError: {code} is the name of an outcome or a reason of horsies; choose another code"
            ));
        }
        if variants.iter().any(|seen| seen.code == code) {
            return Err(format!(
                "HorsiesError: the error code {code} is named twice"
            ));
        }
        variants.push(CodedVariant { name, form, code });
    }
    Ok(variants)
}

/// The code that `horsies(code = "CODE")` names, or `None` for another attribute.
fn code_of_attribute(attribute: TokenStream) -> Result<Option<String>, String> {
    let tokens: Vec<TokenTree> = attribute.into_iter().collect();
    match (tokens.first(), tokens.get(1)) {
        (Some(TokenTree::Ident(path)), Some(TokenTree::Group(arguments)))
            if path.to_string() == "horsies" && arguments.delimiter() == Delimiter::Parenthesis =>
        {
            let inner: Vec<TokenTree> = arguments.stream().into_iter().collect();
            match (inner.first(), inner.get(1), inner.get(2), inner.len()) {
                (
                    Some(TokenTree::Ident(key)),
                    Some(TokenTree::Punct(equals)),
                    Some(TokenTree::Literal(value)),
                    3,
                ) if key.to_string() == "code" && equals.as_char() == '=' => {
                    let text = value.to_string();
                    match text
                        .strip_prefix('"')
                        .and_then(|rest| rest.strip_suffix('"'))
                    {
                        Some(code) => Ok(Some(code.to_string())),
                        None => Err("HorsiesError: the code is a string literal".to_string()),
                    }
                }
                _ => Err("HorsiesError: expected `code = \"CODE\"`".to_string()),
            }
        }
        _ => Ok(None),
    }
}

/// Error code grammar: one of A-Z, then A-Z, 0-9 or _, at most 64 bytes.
fn is_valid_code(text: &str) -> bool {
    let mut bytes = text.bytes();
    let first_is_letter = matches!(bytes.next(), Some(b'A'..=b'Z'));
    first_is_letter
        && text.len() <= CODE_BYTES_MAXIMUM
        && bytes.all(|b| matches!(b, b'A'..=b'Z' | b'0'..=b'9' | b'_'))
}

fn render(parsed: &ParsedEnum) -> TokenStream {
    let name = &parsed.name;
    let codes: Vec<String> = parsed
        .variants
        .iter()
        .map(|v| format!("{:?}", v.code))
        .collect();
    let arms: Vec<String> = parsed
        .variants
        .iter()
        .map(|v| {
            let pattern = match v.form {
                VariantForm::Named => format!("Self::{} {{ .. }}", v.name),
                VariantForm::Tuple => format!("Self::{}(..)", v.name),
                VariantForm::Unit => format!("Self::{}", v.name),
            };
            format!("{pattern} => {:?},", v.code)
        })
        .collect();
    let match_body = if parsed.variants.is_empty() {
        "match *self {}".to_string()
    } else {
        format!("match self {{ {} }}", arms.join(" "))
    };
    let constants: Vec<String> = parsed
        .variants
        .iter()
        .map(|v| {
            format!(
                "pub const {}: ::horsies::ErrorCode<Self> = ::horsies::ErrorCode::declared({:?});",
                v.code, v.code
            )
        })
        .collect();
    format!(
        "impl ::horsies::HorsiesError for {name} {{ \
            const CODES: &'static [&'static str] = &[{codes}]; \
            fn code(&self) -> &'static str {{ {match_body} }} \
         }} \
         #[allow(dead_code)] impl {name} {{ {constants} }}",
        codes = codes.join(", "),
        constants = constants.join(" "),
    )
    .parse()
    .expect("generated code parses")
}

/// `#[horsies::task]`: required on `impl Task` and `impl BlockingTask`. It writes `TASK_ATTRIBUTE`.
#[proc_macro_attribute]
pub fn task(arguments: TokenStream, item: TokenStream) -> TokenStream {
    if !arguments.is_empty() {
        return compile_error("#[horsies::task] takes no arguments");
    }
    let tokens: Vec<TokenTree> = item.into_iter().collect();
    let Some((TokenTree::Group(body), head)) = tokens.split_last() else {
        return compile_error("#[horsies::task] goes on an impl block");
    };
    if body.delimiter() != Delimiter::Brace {
        return compile_error("#[horsies::task] goes on an impl block");
    }
    if !names_task_trait(head) {
        return compile_error("#[horsies::task] goes on `impl Task` or `impl BlockingTask`");
    }
    let mut inner = body.stream();
    inner.extend(
        "#[doc(hidden)] const TASK_ATTRIBUTE: () = ();"
            .parse::<TokenStream>()
            .expect("the task attribute item parses"),
    );
    let mut output: TokenStream = head.iter().cloned().collect();
    output.extend([TokenTree::Group(Group::new(Delimiter::Brace, inner))]);
    output
}

/// True when the impl head (`impl .. Trait for Type`) names `Task` or `BlockingTask` before `for`.
fn names_task_trait(head: &[TokenTree]) -> bool {
    let mut seen_impl = false;
    let mut trait_name: Option<String> = None;
    for token in head {
        match token {
            TokenTree::Ident(ident) if ident.to_string() == "impl" => seen_impl = true,
            TokenTree::Ident(ident) if ident.to_string() == "for" => {
                return matches!(trait_name.as_deref(), Some("Task") | Some("BlockingTask"));
            }
            TokenTree::Ident(ident) if seen_impl => trait_name = Some(ident.to_string()),
            _ => {}
        }
    }
    false
}

/// The traits whose impl takes `#[horsies::workflow]`.
const WORKFLOW_TRAITS: [&str; 3] = ["DurableFunction", "BlockingDurableFunction", "Graph"];

/// `#[horsies::workflow]`: required on `impl DurableFunction`, `impl BlockingDurableFunction` and `impl Graph`.
#[proc_macro_attribute]
pub fn workflow(arguments: TokenStream, item: TokenStream) -> TokenStream {
    if !arguments.is_empty() {
        return compile_error("#[horsies::workflow] takes no arguments");
    }
    let tokens: Vec<TokenTree> = item.into_iter().collect();
    let Some((TokenTree::Group(body), head)) = tokens.split_last() else {
        return compile_error("#[horsies::workflow] goes on an impl block");
    };
    if body.delimiter() != Delimiter::Brace {
        return compile_error("#[horsies::workflow] goes on an impl block");
    }
    if !names_workflow_trait(head) {
        return compile_error(
            "#[horsies::workflow] goes on `impl DurableFunction`, `impl BlockingDurableFunction` or `impl Graph`",
        );
    }
    let mut inner = body.stream();
    inner.extend(
        "#[doc(hidden)] const BODY_FACTS: ::horsies::BodyFacts = ::horsies::BodyFacts::written_by_workflow_attribute();"
            .parse::<TokenStream>()
            .expect("the body facts item parses"),
    );
    let mut output: TokenStream = head.iter().cloned().collect();
    output.extend([TokenTree::Group(Group::new(Delimiter::Brace, inner))]);
    output
}

/// True when the impl head (`impl .. Trait for Type`) names one of [`WORKFLOW_TRAITS`] before `for`.
fn names_workflow_trait(head: &[TokenTree]) -> bool {
    let mut seen_impl = false;
    for token in head {
        match token {
            TokenTree::Ident(ident) if ident.to_string() == "impl" => seen_impl = true,
            TokenTree::Ident(ident) if ident.to_string() == "for" => return false,
            TokenTree::Ident(ident)
                if seen_impl && WORKFLOW_TRAITS.contains(&ident.to_string().as_str()) =>
            {
                return true;
            }
            _ => {}
        }
    }
    false
}

fn compile_error(message: &str) -> TokenStream {
    format!("::core::compile_error!({message:?});")
        .parse()
        .expect("a compile_error! call parses")
}

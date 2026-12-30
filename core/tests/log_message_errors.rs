//! Each `tracing` event of the core that carries an `error` field writes that
//! error in its message. The log bridge makes the message the text of the
//! Python `LogRecord` and each other field an attribute of it, so a handler
//! that writes `getMessage()` shows the cause only when the message holds it.
//!
//! The scan lexes each file under `src/` into token trees (`proc-macro2`) and
//! walks every tree, the bodies of other macros included. An event is a call
//! `tracing::<name>!(...)` or `<name>!(...)` with the name `trace`, `debug`,
//! `info`, `warn`, `error` or `event`; every level is checked. The arguments
//! of a call split at their top-level commas into directives (`target:`,
//! `parent:`, `name:`), the level of `event!`, the fields, the message literal
//! and the format arguments. An `error` field passes when a placeholder of
//! the message renders the expression of the field: an implicit capture
//! (`{error}`), a named argument (`{cause}` with `cause = error`) or a
//! positional argument (`{}` or `{0}` with `error`). Expressions compare as
//! token text.
//!
//! A second rule holds for each event with a `task_run_id` field
//! ([`ATTEMPT_FIELDS`]): it also has the field `attempt`, and the fields
//! `workflow_run_id` and `step_seq`, which are empty for a task run that is no
//! step. So each log record of an attempt names the attempt and its step. The
//! few events of a process that has neither the claim row nor the run frame of
//! the task run are listed ([`NAMES_ITS_TASK_RUN_ALONE`]).
//!
//! A third rule holds for each other event with a `workflow_run_id` field: it
//! also has the field `wake_up_generation`, so each log record of a wake-up
//! names its turn. The events about a run or a step as a whole are listed
//! ([`NAMES_NO_WAKE_UP`]).
//!
//! A fourth rule holds for the code outside the tests: a `target:` directive
//! names a logger that the clients know ([`logger_name`]). The log bridges
//! and the core's own line writer drop a record of any other target, so no
//! user reads it.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use perennial_core::telemetry::logs::logger_name;
use proc_macro2::{Delimiter, LexError, Spacing, TokenStream, TokenTree};

use crate::core_crates::{core_crates, place_in_the_core};

/// The deepest directory level under `src/` that the file walk enters.
const MAX_DIRECTORY_DEPTH: usize = 16;
/// The deepest nesting of token trees that the walk enters.
const MAX_TREE_DEPTH: usize = 256;

/// A macro name that starts an event.
#[derive(Debug, Clone, Copy)]
enum EventMacro {
    /// `trace!`, `debug!`, `info!`, `warn!`, `error!`: the name is the level.
    Level,
    /// `event!`: the level is the first argument after the directives.
    Event,
}

/// One field of an event: its name and the token text of its value.
#[derive(Debug)]
struct Field {
    name: String,
    value: String,
}

/// The message of an event.
#[derive(Debug)]
enum Message {
    /// The call has no message literal.
    Absent,
    /// The decoded literal, and the token text of each expression that its
    /// placeholders render.
    Literal { text: String, rendered: Vec<String> },
}

/// The target of an event.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Target {
    /// The call has no `target:` directive: the target is its module path.
    ModulePath,
    /// The decoded string literal of the directive.
    Literal(String),
    /// The name of the constant that the directive gives, without its path.
    Constant(String),
    /// The token text of a directive in any other form.
    Expression(String),
}

/// One event call site.
#[derive(Debug)]
struct Event {
    /// The line of the macro name.
    line: usize,
    target: Target,
    fields: Vec<Field>,
    message: Message,
}

/// An `error` field whose expression no placeholder of the message renders.
#[derive(Debug, PartialEq, Eq)]
struct Finding {
    line: usize,
    value: String,
}

/// What a placeholder takes its value from.
enum Argument {
    /// `{}`: the next positional argument.
    Next,
    /// `{0}`: the positional argument at the index.
    Index(usize),
    /// `{name}`: the named argument, or the variable it captures.
    Name(String),
}

/// One placeholder of a format string.
struct Placeholder {
    argument: Argument,
    /// The spec has the precision `.*`, which takes the next positional
    /// argument before the value.
    precision_from_next: bool,
}

/// Every `.rs` file under `directory`, which is `depth` levels below `src/`.
fn rust_files(directory: &Path, depth: usize, files: &mut Vec<PathBuf>) {
    assert!(
        depth <= MAX_DIRECTORY_DEPTH,
        "{} is more than {MAX_DIRECTORY_DEPTH} levels below src/",
        directory.display()
    );
    let entries = fs::read_dir(directory)
        .unwrap_or_else(|error| panic!("read the directory {}: {error}", directory.display()));
    for entry in entries {
        let path = entry
            .unwrap_or_else(|error| panic!("read an entry of {}: {error}", directory.display()))
            .path();
        let is_rust = path.extension().is_some_and(|extension| extension == "rs");
        match (path.is_dir(), is_rust) {
            (true, _) => rust_files(&path, depth + 1, files),
            (false, true) => files.push(path),
            (false, false) => {}
        }
    }
}

/// The event call sites of `source`, in source order. Fails when `source`
/// is not a stream of Rust tokens.
fn events_of(source: &str) -> Result<Vec<Event>, LexError> {
    let tokens: Vec<TokenTree> = TokenStream::from_str(source)?.into_iter().collect();
    let mut events = Vec::new();
    walk(&tokens, 0, &mut events);
    Ok(events)
}

/// The events of `tokens` and of every group in them.
fn walk(tokens: &[TokenTree], depth: usize, events: &mut Vec<Event>) {
    assert!(
        depth <= MAX_TREE_DEPTH,
        "token trees nest deeper than {MAX_TREE_DEPTH} levels"
    );
    for (index, token) in tokens.iter().enumerate() {
        if let Some(event) = event_at(tokens, index) {
            events.push(event);
        }
        if let TokenTree::Group(group) = token {
            let inner: Vec<TokenTree> = group.stream().into_iter().collect();
            walk(&inner, depth + 1, events);
        }
    }
}

/// The event whose macro name is `tokens[index]`, when it starts one.
fn event_at(tokens: &[TokenTree], index: usize) -> Option<Event> {
    let TokenTree::Ident(name) = &tokens[index] else {
        return None;
    };
    let kind = event_macro(&name.to_string())?;
    let (Some(TokenTree::Punct(bang)), Some(TokenTree::Group(arguments))) =
        (tokens.get(index + 1), tokens.get(index + 2))
    else {
        return None;
    };
    match bang.as_char() == '!' && names_tracing(tokens, index) {
        true => Some(event_of(name.span().start().line, kind, arguments.stream())),
        false => None,
    }
}

/// The kind of event that the macro `name` starts, if any.
fn event_macro(name: &str) -> Option<EventMacro> {
    match name {
        "trace" | "debug" | "info" | "warn" | "error" => Some(EventMacro::Level),
        "event" => Some(EventMacro::Event),
        _ => None,
    }
}

/// Whether the path of the macro named at `index` is `tracing::<name>`
/// (with or without a leading `::`) or the bare name.
fn names_tracing(tokens: &[TokenTree], index: usize) -> bool {
    let after_path = index
        .checked_sub(1)
        .and_then(|before| tokens.get(before))
        .is_some_and(|token| matches!(token, TokenTree::Punct(colon) if colon.as_char() == ':'));
    match after_path {
        false => true,
        true => matches!(
            index.checked_sub(3).and_then(|at| tokens.get(at)),
            Some(TokenTree::Ident(crate_name)) if *crate_name == "tracing"
        ),
    }
}

/// The fields and the message of the call whose arguments are `arguments`.
fn event_of(line: usize, kind: EventMacro, arguments: TokenStream) -> Event {
    let segments = comma_segments(arguments);
    let after_directives = segments
        .iter()
        .position(|segment| !is_directive(segment))
        .unwrap_or(segments.len());
    let first_field = match kind {
        EventMacro::Level => after_directives,
        EventMacro::Event => (after_directives + 1).min(segments.len()),
    };
    let target = target_of(&segments[..after_directives]);
    let mut fields = Vec::new();
    for (offset, segment) in segments[first_field..].iter().enumerate() {
        if let Some(text) = message_literal(segment) {
            let rendered = rendered_expressions(&text, &segments[first_field + offset + 1..]);
            return Event {
                line,
                target,
                fields,
                message: Message::Literal { text, rendered },
            };
        }
        match segment.as_slice() {
            [TokenTree::Group(set)] if set.delimiter() == Delimiter::Brace => fields.extend(
                comma_segments(set.stream())
                    .iter()
                    .map(Vec::as_slice)
                    .map(field_of),
            ),
            _ => fields.push(field_of(segment)),
        }
    }
    Event {
        line,
        target,
        fields,
        message: Message::Absent,
    }
}

/// The target that the directives `directives` of a call give.
fn target_of(directives: &[Vec<TokenTree>]) -> Target {
    let given = directives
        .iter()
        .find_map(|directive| match directive.as_slice() {
            [TokenTree::Ident(name), TokenTree::Punct(_), value @ ..] if *name == "target" => {
                Some(value)
            }
            _ => None,
        });
    let Some(value) = given else {
        return Target::ModulePath;
    };
    if let Some(text) = message_literal(value) {
        return Target::Literal(text);
    }
    match value.last() {
        Some(TokenTree::Ident(constant)) => Target::Constant(constant.to_string()),
        _ => Target::Expression(token_text(value)),
    }
}

/// The parts of `stream` between its top-level commas, without empty parts.
fn comma_segments(stream: TokenStream) -> Vec<Vec<TokenTree>> {
    let mut segments = vec![Vec::new()];
    for token in stream {
        let is_comma = matches!(&token, TokenTree::Punct(punct) if punct.as_char() == ',');
        match is_comma {
            true => segments.push(Vec::new()),
            false => segments
                .last_mut()
                .expect("the first segment is there")
                .push(token),
        }
    }
    segments.retain(|segment| !segment.is_empty());
    segments
}

/// Whether `segment` is a directive: `target:`, `parent:` or `name:`.
fn is_directive(segment: &[TokenTree]) -> bool {
    matches!(
        segment,
        [TokenTree::Ident(name), TokenTree::Punct(colon), ..]
            if colon.as_char() == ':'
                && colon.spacing() == Spacing::Alone
                && ["target", "parent", "name"]
                    .iter()
                    .any(|directive| *name == *directive)
    )
}

/// The decoded text of `segment` when it is one string literal: the message.
fn message_literal(segment: &[TokenTree]) -> Option<String> {
    match segment {
        [TokenTree::Literal(literal)] => match syn::Lit::new(literal.clone()) {
            syn::Lit::Str(text) => Some(text.value()),
            _ => None,
        },
        _ => None,
    }
}

/// The field of `segment`: `name = value`, `name = %value`, `name = ?value`,
/// `%name`, `?name` or `name`. A shorthand field's value is its name.
fn field_of(segment: &[TokenTree]) -> Field {
    let body = without_sigil(segment);
    let equals = body
        .iter()
        .position(|token| matches!(token, TokenTree::Punct(punct) if punct.as_char() == '='));
    match equals {
        Some(at) => Field {
            name: token_text(&body[..at]),
            value: token_text(without_sigil(&body[at + 1..])),
        },
        None => Field {
            name: token_text(body),
            value: token_text(body),
        },
    }
}

/// `tokens` without a leading `%` or `?`.
fn without_sigil(tokens: &[TokenTree]) -> &[TokenTree] {
    match tokens {
        [TokenTree::Punct(sigil), rest @ ..] if matches!(sigil.as_char(), '%' | '?') => rest,
        _ => tokens,
    }
}

/// The text of `tokens` as one token stream writes it.
fn token_text(tokens: &[TokenTree]) -> String {
    tokens.iter().cloned().collect::<TokenStream>().to_string()
}

/// The token text of each expression that a placeholder of `text` renders,
/// with the format arguments `arguments`.
fn rendered_expressions(text: &str, arguments: &[Vec<TokenTree>]) -> Vec<String> {
    let mut named: Vec<(String, String)> = Vec::new();
    let mut positional: Vec<String> = Vec::new();
    for argument in arguments {
        match argument.as_slice() {
            [TokenTree::Ident(name), TokenTree::Punct(equals), value @ ..]
                if equals.as_char() == '='
                    && equals.spacing() == Spacing::Alone
                    && !value.is_empty() =>
            {
                named.push((name.to_string(), token_text(value)));
            }
            _ => positional.push(token_text(argument)),
        }
    }
    let mut next = 0;
    let mut rendered = Vec::new();
    for placeholder in placeholders(text) {
        if placeholder.precision_from_next {
            next += 1;
        }
        let expression = match placeholder.argument {
            Argument::Next => {
                next += 1;
                positional.get(next - 1).cloned()
            }
            Argument::Index(index) => positional.get(index).cloned(),
            Argument::Name(name) => Some(
                named
                    .iter()
                    .find(|(named_as, _)| *named_as == name)
                    .map_or(name.clone(), |(_, value)| value.clone()),
            ),
        };
        rendered.extend(expression);
    }
    rendered
}

/// The placeholders of the format string `text`, in order. `{{` and `}}`
/// are text.
fn placeholders(text: &str) -> Vec<Placeholder> {
    let characters: Vec<char> = text.chars().collect();
    let mut found = Vec::new();
    let mut at = 0;
    while at < characters.len() {
        match (characters[at], characters.get(at + 1)) {
            ('{', Some('{')) | ('}', Some('}')) => at += 2,
            ('{', _) => {
                let Some(length) = characters[at..]
                    .iter()
                    .position(|character| *character == '}')
                else {
                    // An open brace with no close does not compile.
                    break;
                };
                let inner: String = characters[at + 1..at + length].iter().collect();
                found.push(placeholder_of(&inner));
                at += length + 1;
            }
            _ => at += 1,
        }
    }
    found
}

/// The placeholder whose text between the braces is `inner`.
fn placeholder_of(inner: &str) -> Placeholder {
    let (argument, spec) = inner.split_once(':').unwrap_or((inner, ""));
    let argument = match argument.trim() {
        "" => Argument::Next,
        index if index.chars().all(|character| character.is_ascii_digit()) => {
            Argument::Index(index.parse().expect("an index of digits parses"))
        }
        name => Argument::Name(name.to_owned()),
    };
    Placeholder {
        argument,
        precision_from_next: spec.contains(".*"),
    }
}

/// Whether `event` has a field named `error`.
fn has_error_field(event: &Event) -> bool {
    event.fields.iter().any(|field| field.name == "error")
}

/// The `error` fields of `events` that no placeholder of their message
/// renders.
fn findings(events: &[Event]) -> Vec<Finding> {
    let mut found = Vec::new();
    for event in events {
        let rendered: &[String] = match &event.message {
            Message::Absent => &[],
            Message::Literal { rendered, .. } => rendered,
        };
        found.extend(
            event
                .fields
                .iter()
                .filter(|field| field.name == "error" && !rendered.contains(&field.value))
                .map(|field| Finding {
                    line: event.line,
                    value: field.value.clone(),
                }),
        );
    }
    found
}

#[test]
fn every_error_field_of_an_event_of_the_core_is_written_in_its_message() {
    let known_site = place_in_the_core("worker/finalize_batch.rs");
    let files = files_of_the_core();
    let mut error_events = 0;
    let mut known_site_found = false;
    let mut report = Vec::new();
    for CoreFile { path, relative } in &files {
        let source = fs::read_to_string(path)
            .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
        let events =
            events_of(&source).unwrap_or_else(|error| panic!("lex {}: {error}", path.display()));
        error_events += events.iter().filter(|event| has_error_field(event)).count();
        known_site_found |= *path == known_site
            && events.iter().any(|event| {
                has_error_field(event)
                    && matches!(
                        &event.message,
                        Message::Literal { text, .. }
                            if text.starts_with("the finalize batch write failed")
                    )
            });
        report.extend(findings(&events).into_iter().map(|finding| {
            format!(
                "{}:{}: error = {}",
                relative.display(),
                finding.line,
                finding.value
            )
        }));
    }
    // A known positive: the scan reaches the event of the finalize batch
    // whose error field the message renders.
    assert!(
        known_site_found,
        "the scan of {} files found no `error` event of the finalize batch write in {}",
        files.len(),
        known_site.display()
    );
    assert!(
        report.is_empty(),
        "{} of {error_events} events with an `error` field leave the error out of their \
         message; write it there (for example `\"...: {{error}}\"`), keeping the field:\n{}",
        report.len(),
        report.join("\n")
    );
}

/// The event of `worker/finalize_batch.rs` before #1676: its message leaves
/// the error out.
const UNFIXED_EVENT: &str = r#"
fn write_and_answer(rows: &[u8], error: &str) {
    tracing::error!(
        rows = rows.len(),
        %error,
        "the finalize batch write failed; every row of it gets the error",
    );
}
"#;

#[test]
fn an_event_whose_message_leaves_its_error_out_is_found() {
    let events = events_of(UNFIXED_EVENT).expect("the fixture lexes");

    assert_eq!(events.len(), 1, "{events:?}");
    assert_eq!(
        findings(&events),
        [Finding {
            line: 3,
            value: "error".to_owned(),
        }]
    );
}

/// One event per line, each with a message that renders its error.
const RENDERED_FORMS: &str = r#"
fn forms(error: &str, e: &str, other: &str, failure: Failure, wait: Wait) {
    tracing::warn!(%error, "a write failed: {error}");
    tracing::warn!(error = %e, "a write failed: {e}");
    tracing::warn!(error = ?e, "a write failed: {e:?}");
    tracing::warn!(error = %failure.detail(), "a write failed: {}", failure.detail());
    tracing::warn!(error = %e, "a write failed: {cause}", cause = e);
    tracing::warn!(error = %e, "{} failed: {0}, {1}", e, other);
    tracing::warn!(target: "core", error = %e, "a write failed: {e}");
    tracing::event!(tracing::Level::WARN, error = %e, "a write failed: {e}");
    tracing::warn!(error = %e, "{{e}} is text; {e} is a placeholder");
    tracing::warn!(error = %e, "{:.*} then {}", 2, 1.5, e);
    tracing::warn!(error = %e, "a write failed: \
                                {e}");
    tokio::select! { _ = wait => { tracing::error!(error = %e, "a write failed: {e}"); } }
}
"#;

#[test]
fn each_placeholder_form_that_renders_the_error_passes() {
    let events = events_of(RENDERED_FORMS).expect("the fixture lexes");

    assert_eq!(events.len(), 12, "{events:?}");
    assert!(events.iter().all(has_error_field), "{events:?}");
    assert!(findings(&events).is_empty(), "{events:?}");
}

/// One event per line, from line 3 to line 12, each with a message that
/// leaves its error out.
const LEFT_OUT_FORMS: &str = r#"
fn forms(error: &str, e: &str, other: &str, wait: Wait) {
    tracing::warn!(error = %e, "a write failed");
    tracing::warn!(error = %e, "a write failed: {{e}}");
    tracing::warn!(error = %e, "a write failed: {}", other);
    tracing::warn!(error = %e, "a write failed: {error}");
    tracing::warn!(error = %e);
    tracing::event!(tracing::Level::ERROR, error = %e, "a write failed");
    warn!(error = %e, "a write failed");
    tracing::warn!({ error = %e }, "a write failed");
    tokio::select! { _ = wait => { tracing::error!(error = %e, "a write failed"); } }
    tracing::debug!(error = %e, "a write failed");
}
"#;

#[test]
fn each_form_that_leaves_the_error_out_is_found() {
    let events = events_of(LEFT_OUT_FORMS).expect("the fixture lexes");

    let expected: Vec<Finding> = (3..=12)
        .map(|line| Finding {
            line,
            value: "e".to_owned(),
        })
        .collect();
    assert_eq!(findings(&events), expected, "{events:?}");
}

/// Calls of other macros, an attribute and a string: none is an event.
const OTHER_MACROS: &str = r##"
#[derive(thiserror::Error)]
enum Failure {
    #[error("a write failed")]
    Write,
}
fn calls(e: &str) {
    log::error!("a write failed: {}", e);
    other::warn!(error = %e, "a write failed");
    let text = "tracing::warn!(error = %e, \"a write failed\")";
}
"##;

#[test]
fn calls_of_other_macros_are_not_events() {
    let events = events_of(OTHER_MACROS).expect("the fixture lexes");

    assert!(events.is_empty(), "{events:?}");
}

/// The fields that an event with a `task_run_id` field also has.
const ATTEMPT_FIELDS: [&str; 3] = ["attempt", "workflow_run_id", "step_seq"];

/// The events that name a task run and not its attempt or not its step: the
/// process has no claim row and no run frame of it. Each entry is a file
/// under `src/` and the start of the message.
const NAMES_ITS_TASK_RUN_ALONE: [(&str, &str); 6] = [
    // The read of the task run is not done: its attempt and its step are not known.
    (
        "broker/history_reads.rs",
        "the parts of a task run do not fit",
    ),
    // The send wrote the task run in this call: no attempt of it began, and the item of
    // a send names no step.
    (
        "broker/send_in_one_statement/one_item.rs",
        "the statement that rings the doorbell of a send failed",
    ),
    // The claim row holds the attempt and no step position.
    (
        "broker/claims/take.rs",
        "a claimed attempt that a refused claim pass read",
    ),
    // The frame of a stop names the task run alone, and the run ended first.
    (
        "worker/executor/child_host/seats.rs",
        "a cancel_run came with no run in flight",
    ),
    (
        "worker/executor/child_host/seats.rs",
        "a cancel_run names a task that this child does not run",
    ),
    (
        "worker/executor/child_host/seats.rs",
        "a cancel_run names a run that this child does not run",
    ),
];

/// The events that name a workflow run and are about no wake-up of it: a wait
/// of a client, a background pass over runs, a caller command, a start, a replay test, and the
/// spans of a run and of a step.
const NAMES_NO_WAKE_UP: [(&str, &str); 9] = [
    (
        "workflow_engine/start_statement/one_statement.rs",
        "the statement that rings the doorbell of a start failed",
    ),
    (
        "operations/ops/replay_test.rs",
        "the replay test changed nothing and found: the run",
    ),
    (
        "operations/ops/replay_test.rs",
        "the replay test could not read the run",
    ),
    (
        "broker/failed_rows.rs",
        "the {pass} could not settle workflow run",
    ),
    (
        "worker/relay/app_databases.rs",
        "the signal of caller command {command_id}",
    ),
    (
        "telemetry/hierarchy/commit.rs",
        "the run has more signal events than",
    ),
    (
        "telemetry/hierarchy/commit.rs",
        "the wait step has more signal events than",
    ),
    (
        "telemetry/hierarchy/commit.rs",
        "a run span could not be built",
    ),
    (
        "telemetry/hierarchy/commit.rs",
        "a step span could not be built",
    ),
];

/// The events of one file under `src/`.
struct FileEvents {
    /// The path below `src/`, with `/` between its parts.
    relative: String,
    events: Vec<Event>,
}

/// Whether the file at `relative` (under `src/`) is code of a test.
fn is_test_file(relative: &Path) -> bool {
    let name = relative
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    name == "tests.rs"
        || name.ends_with("_tests.rs")
        || relative.components().any(|component| {
            ["tests", "test_support"]
                .iter()
                .any(|directory| component.as_os_str() == *directory)
        })
}

/// A Rust file below the source folder of a crate of the core.
struct CoreFile {
    path: PathBuf,
    /// The path from the source folder.
    relative: PathBuf,
}

/// Every Rust file of the core, by crate and path.
fn files_of_the_core() -> Vec<CoreFile> {
    let mut found = Vec::new();
    for one in core_crates() {
        let source = one.source();
        let mut paths = Vec::new();
        rust_files(&source, 0, &mut paths);
        paths.sort();
        found.extend(paths.into_iter().map(|path| {
            CoreFile {
                relative: path
                    .strip_prefix(&source)
                    .expect("a file under src/")
                    .to_path_buf(),
                path,
            }
        }));
    }
    found
}

/// The events of each file of the core that is no code of a test, by path.
fn events_of_the_core() -> Vec<FileEvents> {
    files_of_the_core()
        .iter()
        .filter_map(|CoreFile { path, relative }| {
            if is_test_file(relative) {
                return None;
            }
            let source = fs::read_to_string(path)
                .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
            let events = events_of(&source)
                .unwrap_or_else(|error| panic!("lex {}: {error}", path.display()));
            let parts: Vec<_> = relative
                .components()
                .map(|component| component.as_os_str().to_string_lossy().into_owned())
                .collect();
            Some(FileEvents {
                relative: parts.join("/"),
                events,
            })
        })
        .collect()
}

fn has_field(event: &Event, name: &str) -> bool {
    event.fields.iter().any(|field| field.name == name)
}

/// The fields of `wanted` that `event` does not have.
fn fields_left_out<'a>(event: &Event, wanted: &[&'a str]) -> Vec<&'a str> {
    wanted
        .iter()
        .copied()
        .filter(|name| !has_field(event, name))
        .collect()
}

/// Whether `event` of the file `relative` is an entry of `listed`.
fn is_listed(event: &Event, relative: &str, listed: &[(&str, &str)]) -> bool {
    let Message::Literal { text, .. } = &event.message else {
        return false;
    };
    listed
        .iter()
        .any(|(file, start)| *file == relative && text.starts_with(start))
}

/// The entries of `listed` that no event of `files` is: an entry of an event
/// that is gone hides nothing, and it leaves the list.
fn entries_without_an_event(files: &[FileEvents], listed: &[(&str, &str)]) -> Vec<String> {
    listed
        .iter()
        .filter(|entry| {
            !files.iter().any(|file| {
                file.events
                    .iter()
                    .any(|event| is_listed(event, &file.relative, &[**entry]))
            })
        })
        .map(|(file, start)| format!("{file}: {start}"))
        .collect()
}

/// Each event of `events` with a `task_run_id` field that leaves a field of
/// [`ATTEMPT_FIELDS`] out: its line and the fields.
fn attempt_fields_left_out(events: &[&Event]) -> Vec<(usize, Vec<&'static str>)> {
    events
        .iter()
        .filter(|event| has_field(event, "task_run_id"))
        .map(|event| (event.line, fields_left_out(event, &ATTEMPT_FIELDS)))
        .filter(|(_line, left_out)| !left_out.is_empty())
        .collect()
}

/// The lines of the events of `events` that name a workflow run, no task run
/// and no wake-up.
fn wake_ups_left_out(events: &[&Event]) -> Vec<usize> {
    events
        .iter()
        .filter(|event| has_field(event, "workflow_run_id") && !has_field(event, "task_run_id"))
        .filter(|event| !has_field(event, "wake_up_generation"))
        .map(|event| event.line)
        .collect()
}

/// The events of `file` that are no entry of `listed`.
fn unlisted<'a>(file: &'a FileEvents, listed: &[(&str, &str)]) -> Vec<&'a Event> {
    file.events
        .iter()
        .filter(|event| !is_listed(event, &file.relative, listed))
        .collect()
}

/// Whether an event of `relative` whose message starts with `start` has each
/// field of `fields`: a known positive of a scan.
fn scan_reaches(files: &[FileEvents], relative: &str, start: &str, fields: &[&str]) -> bool {
    files
        .iter()
        .filter(|file| file.relative == relative)
        .flat_map(|file| &file.events)
        .any(|event| {
            is_listed(event, relative, &[(relative, start)])
                && fields_left_out(event, fields).is_empty()
        })
}

#[test]
fn every_event_of_an_attempt_names_its_attempt_and_its_step() {
    let files = events_of_the_core();
    // Known positives: the scan reaches the outcome writer and the reaper.
    for (relative, start) in [
        (
            "worker/executor/slots/outcome.rs",
            "the end write of task run",
        ),
        ("worker/recovery.rs", "stale RUNNING task marked FAILED"),
    ] {
        assert!(
            scan_reaches(&files, relative, start, &ATTEMPT_FIELDS),
            "the scan of {} files found no event {start:?} with {ATTEMPT_FIELDS:?} in {relative}",
            files.len()
        );
    }

    let report: Vec<String> = files
        .iter()
        .flat_map(|file| {
            attempt_fields_left_out(&unlisted(file, &NAMES_ITS_TASK_RUN_ALONE))
                .into_iter()
                .map(move |(line, left_out)| {
                    format!("{}:{line}: no {}", file.relative, left_out.join(", "))
                })
        })
        .collect();
    assert!(
        report.is_empty(),
        "{} events with a task_run_id field leave a field of the attempt out; take them from the \
         attempt log of the claim or of the run frame (`attempt = log.attempt.get()`, \
         `workflow_run_id = log.step.run_field()`, `step_seq = log.step.seq_field()`):\n{}",
        report.len(),
        report.join("\n")
    );
    let gone = entries_without_an_event(&files, &NAMES_ITS_TASK_RUN_ALONE);
    assert!(gone.is_empty(), "these entries have no event: {gone:?}");
}

#[test]
fn every_event_of_a_wake_up_names_its_generation() {
    let files = events_of_the_core();
    // Known positives: a seat of a child, and the settlement in the worker.
    for (relative, start) in [
        (
            "worker/executor/child_host/wake_up_seat.rs",
            "the end of the wake-up was not committed",
        ),
        (
            "worker/from_manifest/wake_ups.rs",
            "the end of the wake-up of workflow run",
        ),
    ] {
        assert!(
            scan_reaches(
                &files,
                relative,
                start,
                &["workflow_run_id", "wake_up_generation"]
            ),
            "the scan of {} files found no event {start:?} with its wake-up in {relative}",
            files.len()
        );
    }

    let report: Vec<String> = files
        .iter()
        .flat_map(|file| {
            wake_ups_left_out(&unlisted(file, &NAMES_NO_WAKE_UP))
                .into_iter()
                .map(move |line| format!("{}:{line}", file.relative))
        })
        .collect();
    assert!(
        report.is_empty(),
        "{} events with a workflow_run_id field have no wake_up_generation field; add the claim \
         generation of the wake-up, or list an event that is about no wake-up:\n{}",
        report.len(),
        report.join("\n")
    );
    let gone = entries_without_an_event(&files, &NAMES_NO_WAKE_UP);
    assert!(gone.is_empty(), "these entries have no event: {gone:?}");
}

/// The generation of a wake-up has one field name in the log records.
#[test]
fn no_event_names_a_generation_by_another_field() {
    let report: Vec<String> = events_of_the_core()
        .iter()
        .flat_map(|file| {
            file.events
                .iter()
                .filter(|event| has_field(event, "claim_generation"))
                .map(move |event| format!("{}:{}", file.relative, event.line))
        })
        .collect();
    assert!(
        report.is_empty(),
        "these events have a claim_generation field; name it wake_up_generation:\n{}",
        report.join("\n")
    );
}

/// One event per line from line 3 to line 7: the first names its task alone,
/// the second leaves its step out, the third its attempt and its step.
const EVENTS_OF_AN_ATTEMPT: &str = r#"
fn sites(task: &Task, task_run_id: Uuid, log: AttemptLog) {
    tracing::warn!(task_run_id = %task.task_id, "a write failed");
    tracing::warn!(%task_run_id, attempt = task.attempt, "a write failed");
    tracing::debug!(task_run_id, "a run ended");
    tracing::warn!(task_run_id = %task_run_id, attempt = 2, workflow_run_id = log.step.run_field(), step_seq = log.step.seq_field(), "a write failed");
    tracing::info!(attempt = 2, "no task is named");
}
"#;

#[test]
fn an_event_that_names_its_task_and_not_its_attempt_or_its_step_is_found() {
    let events = events_of(EVENTS_OF_AN_ATTEMPT).expect("the fixture lexes");

    assert_eq!(events.len(), 5, "{events:?}");
    assert_eq!(
        attempt_fields_left_out(&events.iter().collect::<Vec<_>>()),
        vec![
            (3, vec!["attempt", "workflow_run_id", "step_seq"]),
            (4, vec!["workflow_run_id", "step_seq"]),
            (5, vec!["attempt", "workflow_run_id", "step_seq"]),
        ]
    );
}

/// One event per line from line 3 to line 6: the first and the second name a
/// wake-up and not its generation.
const EVENTS_OF_A_WAKE_UP: &str = r#"
fn sites(key: WakeUpFenceKey, task_run_id: Uuid) {
    tracing::warn!(workflow_run_id = %key.workflow_run_id, "a write failed");
    tracing::warn!(workflow_run_id = %key.workflow_run_id, claim_generation = 4, "a write failed");
    tracing::warn!(workflow_run_id = %key.workflow_run_id, wake_up_generation = 4, "a write failed");
    tracing::warn!(%task_run_id, workflow_run_id = %key.workflow_run_id, step_seq = 2, "a write failed");
}
"#;

#[test]
fn an_event_that_names_its_run_and_not_its_wake_up_is_found() {
    let events = events_of(EVENTS_OF_A_WAKE_UP).expect("the fixture lexes");

    assert_eq!(events.len(), 4, "{events:?}");
    assert_eq!(
        wake_ups_left_out(&events.iter().collect::<Vec<_>>()),
        vec![3, 4]
    );
}

/// An entry of a list covers the events of its file whose message starts with
/// its text, and an entry with no event is found.
#[test]
fn an_entry_of_a_list_covers_its_own_event_alone() {
    let file = |relative: &str| FileEvents {
        relative: relative.to_owned(),
        events: events_of(EVENTS_OF_AN_ATTEMPT).expect("the fixture lexes"),
    };
    let listed = [("worker/worker.rs", "a run ended")];

    assert_eq!(unlisted(&file("worker/worker.rs"), &listed).len(), 4);
    assert_eq!(unlisted(&file("worker/children.rs"), &listed).len(), 5);
    assert_eq!(
        entries_without_an_event(&[file("worker/children.rs")], &listed),
        vec!["worker/worker.rs: a run ended"]
    );
}

/// The texts of the string constants of some sources, by the name of the
/// constant. Two files may give one name different texts.
type StringConstants = BTreeMap<String, Vec<String>>;

/// Adds each `const NAME: &str = "text";` of `source` to `constants`. Fails
/// when `source` is not a stream of Rust tokens.
fn add_string_constants(source: &str, constants: &mut StringConstants) -> Result<(), LexError> {
    let tokens: Vec<TokenTree> = TokenStream::from_str(source)?.into_iter().collect();
    walk_string_constants(&tokens, 0, constants);
    Ok(())
}

/// The string constants of `tokens` and of every group in them.
fn walk_string_constants(tokens: &[TokenTree], depth: usize, constants: &mut StringConstants) {
    assert!(
        depth <= MAX_TREE_DEPTH,
        "token trees nest deeper than {MAX_TREE_DEPTH} levels"
    );
    for (index, token) in tokens.iter().enumerate() {
        if let Some((name, text)) = string_constant_at(&tokens[index..]) {
            constants.entry(name).or_default().push(text);
        }
        if let TokenTree::Group(group) = token {
            let inner: Vec<TokenTree> = group.stream().into_iter().collect();
            walk_string_constants(&inner, depth + 1, constants);
        }
    }
}

/// The name and the text of the string constant that `tokens` starts with,
/// if any.
fn string_constant_at(tokens: &[TokenTree]) -> Option<(String, String)> {
    let [TokenTree::Ident(keyword), TokenTree::Ident(name), ..] = tokens else {
        return None;
    };
    if *keyword != "const" {
        return None;
    }
    let position_of = |character: char| {
        tokens.iter().position(
            |token| matches!(token, TokenTree::Punct(punct) if punct.as_char() == character),
        )
    };
    let (equals, end) = (position_of('=')?, position_of(';')?);
    let text = message_literal(tokens.get(equals + 1..end)?)?;
    Some((name.to_string(), text))
}

/// Whether a record of `target` reaches a logger of the clients. The core
/// routes every module path of its own. A constant passes when `constants`
/// has a text of its name and each such text is a logger.
fn reaches_a_logger(target: &Target, constants: &StringConstants) -> bool {
    match target {
        Target::ModulePath => true,
        Target::Literal(text) => logger_name(text).is_some(),
        Target::Constant(name) => constants
            .get(name)
            .is_some_and(|texts| texts.iter().all(|text| logger_name(text).is_some())),
        Target::Expression(_) => false,
    }
}

/// The lines and the targets of the events of `events` that reach no logger
/// of the clients.
fn dropped_events(events: &[Event], constants: &StringConstants) -> Vec<(usize, Target)> {
    events
        .iter()
        .filter(|event| !reaches_a_logger(&event.target, constants))
        .map(|event| (event.line, event.target.clone()))
        .collect()
}

#[test]
fn every_named_target_of_an_event_of_the_core_is_a_logger_of_the_clients() {
    let boot_step_site = place_in_the_core("worker/from_manifest.rs");
    let mut files = files_of_the_core();
    files.retain(|file| !is_test_file(&file.relative));
    let mut constants = StringConstants::new();
    let mut events_of_files = Vec::new();
    for file in &files {
        let path = &file.path;
        let source = fs::read_to_string(path)
            .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
        add_string_constants(&source, &mut constants)
            .unwrap_or_else(|error| panic!("lex {}: {error}", path.display()));
        let events =
            events_of(&source).unwrap_or_else(|error| panic!("lex {}: {error}", path.display()));
        events_of_files.push((file, events));
    }
    let report: Vec<String> = events_of_files
        .iter()
        .flat_map(|(file, events)| {
            let relative = &file.relative;
            dropped_events(events, &constants)
                .into_iter()
                .map(move |(line, target)| format!("{}:{line}: {target:?}", relative.display()))
        })
        .collect();
    // A known positive: the scan reads the target of the boot step records.
    let boot_steps_read = events_of_files.iter().any(|(file, events)| {
        file.path == boot_step_site
            && events
                .iter()
                .any(|event| event.target == Target::Constant("WORKER_BOOT".to_owned()))
    });
    assert!(
        boot_steps_read,
        "the scan of {} files found no event of the target WORKER_BOOT in {}",
        files.len(),
        boot_step_site.display()
    );
    assert!(
        report.is_empty(),
        "no client writes a record of these targets; name a logger of `telemetry::logs`, or \
         leave the target out:\n{}",
        report.join("\n")
    );
}

/// One event per line from line 5 to line 12: the first three reach a logger.
const TARGET_FORMS: &str = r#"
const KNOWN: &str = "perennial.worker";
const UNKNOWN: &str = "perennial::worker::boot";
fn forms() {
    tracing::info!("the target is the module path");
    tracing::info!(target: "perennial.sql", "a logger");
    tracing::info!(target: crate::KNOWN, "a constant of a logger");
    tracing::info!(target: "perennial.progress", "no logger has this name");
    tracing::info!(target: UNKNOWN, "a constant of another text");
    tracing::info!(target: names::ABSENT, "a constant with no text here");
    tracing::info!(target: concat!("perennial", ".sql"), "a form the scan does not read");
    tracing::event!(target: "other", tracing::Level::WARN, "no logger has this name");
}
"#;

#[test]
fn an_event_whose_target_is_no_logger_is_found() {
    let events = events_of(TARGET_FORMS).expect("the fixture lexes");
    let mut constants = StringConstants::new();
    add_string_constants(TARGET_FORMS, &mut constants).expect("the fixture lexes");

    assert_eq!(events.len(), 8, "{events:?}");
    let lines: Vec<usize> = dropped_events(&events, &constants)
        .into_iter()
        .map(|(line, _)| line)
        .collect();
    assert_eq!(lines, vec![8, 9, 10, 11, 12], "{events:?}");
}

#[test]
fn the_files_of_the_tests_are_not_scanned() {
    for scanned in [
        "worker/worker.rs",
        "worker/scheduler/service.rs",
        "worker/executor/child_host/run.rs",
        "worker/recovery/owner_gone.rs",
        "broker/claims/take.rs",
    ] {
        assert!(!is_test_file(Path::new(scanned)), "{scanned}");
    }
    for test in [
        "worker/execution/finalize_spec_tests.rs",
        "worker/executor/slots/tests.rs",
        "worker/executor/slots/tests/settle_tests.rs",
        "test_support/log_capture.rs",
    ] {
        assert!(is_test_file(Path::new(test)), "{test}");
    }
}

//! The scan of `#[perennial::workflow]`: the body facts and the findings of one durable body or graph builder.
//!
//! The scan reads the tokens of the `run` or `build` body. It never resolves a name, so a finding is a call written
//! as a path that ends in an entry of the floor lists. It has no type
//! probe: the unordered iteration finding covers the written forms (`HashSet::from(..)`, `.collect::<HashSet<_>>()`).
//! Not covered, by design of the floor: a call through an alias or a helper function outside the body.

use std::collections::{HashMap, HashSet};

use proc_macro2::{Delimiter, Span, TokenStream, TokenTree};

use crate::wait_first::{TimeoutBinding, UnfinishedOption, WaitFirstCall};

/// The deepest group nesting that the scan walks. The scan stops at the first group above it and says so
/// (`ScanEnd::NestingBoundReached`): `perennial check` lists `BODY_SCAN_BOUND_REACHED` for the body. The scan does not
/// stop silently, and the build does not fail.
pub(crate) const NESTING_BOUND: usize = 128;

/// The trait of the impl that takes the attribute.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ImplKind {
    DurableFunction,
    BlockingDurableFunction,
    Graph,
}

impl ImplKind {
    pub(crate) fn from_trait_name(name: &str) -> Option<ImplKind> {
        match name {
            "DurableFunction" => Some(ImplKind::DurableFunction),
            "BlockingDurableFunction" => Some(ImplKind::BlockingDurableFunction),
            "Graph" => Some(ImplKind::Graph),
            _ => None,
        }
    }

    pub(crate) fn trait_name(self) -> &'static str {
        match self {
            ImplKind::DurableFunction => "DurableFunction",
            ImplKind::BlockingDurableFunction => "BlockingDurableFunction",
            ImplKind::Graph => "Graph",
        }
    }

    /// The name of the function that the scan reads.
    pub(crate) fn body_function(self) -> &'static str {
        match self {
            ImplKind::DurableFunction | ImplKind::BlockingDurableFunction => "run",
            ImplKind::Graph => "build",
        }
    }
}

/// The lists of the floor, by the check code that a match gives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FloorList {
    Clock,
    Randomness,
    Network,
    Database,
    Environment,
    File,
    Concurrency,
}

impl FloorList {
    /// The code of a match in the body of a durable function; a graph builder is scanned for the clock only.
    fn code(self, kind: ImplKind) -> &'static str {
        match (self, kind) {
            (FloorList::Clock, ImplKind::Graph) => "GRAPH_BUILDER_READS_CLOCK",
            (FloorList::Clock, _) => "DURABLE_BODY_READS_CLOCK",
            (FloorList::Randomness, _) => "DURABLE_BODY_READS_RANDOMNESS",
            (FloorList::Network, _) => "DURABLE_BODY_CALLS_NETWORK",
            (FloorList::Database, _) => "DURABLE_BODY_CALLS_DATABASE",
            (FloorList::File, _) => "DURABLE_BODY_READS_FILE",
            (FloorList::Environment, _) => "DURABLE_BODY_READS_ENVIRONMENT",
            (FloorList::Concurrency, _) => "DURABLE_BODY_CONCURRENCY_PRIMITIVE",
        }
    }

    /// The code of a match in the compute of `record`, or `None` when a compute may do it. The compute runs one time
    /// and the run keeps its value, so it may give another value in each run; it does no I/O.
    fn code_in_record_compute(self) -> Option<&'static str> {
        match self {
            FloorList::Network | FloorList::Database | FloorList::File => {
                Some("RECORD_FUNCTION_DOES_IO")
            }
            FloorList::Clock
            | FloorList::Randomness
            | FloorList::Environment
            | FloorList::Concurrency => None,
        }
    }

    fn hint(self) -> &'static str {
        match self {
            FloorList::Clock => "use `ctx.now()`",
            FloorList::Randomness => "use `ctx.new_id()` or `ctx.record`",
            FloorList::Network | FloorList::Database | FloorList::File => "do it in a step",
            FloorList::Environment => "pass it in a step input",
            FloorList::Concurrency => "use `wait_all` or steps",
        }
    }
}

/// How an entry of the floor must be written to match.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Written {
    /// The path is the callee of a call.
    Call,
    /// The path is the name of a macro call.
    Macro,
    /// The path is used in any way.
    Any,
}

/// An entry of the floor: the path segments, whether the last segment is a wildcard, and how it is written.
struct FloorEntry {
    list: FloorList,
    path: &'static [&'static str],
    wildcard: bool,
    written: Written,
}

const fn call(list: FloorList, path: &'static [&'static str]) -> FloorEntry {
    FloorEntry {
        list,
        path,
        wildcard: false,
        written: Written::Call,
    }
}

const fn any_under(list: FloorList, path: &'static [&'static str]) -> FloorEntry {
    FloorEntry {
        list,
        path,
        wildcard: true,
        written: Written::Call,
    }
}

const fn macro_call(list: FloorList, path: &'static [&'static str]) -> FloorEntry {
    FloorEntry {
        list,
        path,
        wildcard: false,
        written: Written::Macro,
    }
}

const fn used(list: FloorList, path: &'static [&'static str]) -> FloorEntry {
    FloorEntry {
        list,
        path,
        wildcard: false,
        written: Written::Any,
    }
}

/// The Rust column of the floor lists. A `Type::f` entry matches any path that ends with these two segments; a
/// wildcard entry matches a path that starts with its segments, followed by one more segment.
const FLOOR: &[FloorEntry] = &[
    call(FloorList::Clock, &["SystemTime", "now"]),
    call(FloorList::Clock, &["Instant", "now"]),
    call(FloorList::Clock, &["Utc", "now"]),
    call(FloorList::Clock, &["Local", "now"]),
    call(FloorList::Clock, &["OffsetDateTime", "now_utc"]),
    call(FloorList::Clock, &["OffsetDateTime", "now_local"]),
    call(FloorList::Clock, &["Timestamp", "now"]),
    call(FloorList::Clock, &["Zoned", "now"]),
    call(FloorList::Randomness, &["rand", "random"]),
    call(FloorList::Randomness, &["rand", "thread_rng"]),
    call(FloorList::Randomness, &["rand", "rng"]),
    call(FloorList::Randomness, &["Uuid", "new_v4"]),
    call(FloorList::Randomness, &["Uuid", "now_v7"]),
    used(FloorList::Randomness, &["OsRng"]),
    any_under(FloorList::Randomness, &["getrandom"]),
    call(FloorList::Randomness, &["RandomState", "new"]),
    any_under(FloorList::Network, &["reqwest"]),
    call(FloorList::Network, &["TcpStream", "connect"]),
    call(FloorList::Network, &["TcpListener", "bind"]),
    call(FloorList::Network, &["UdpSocket", "bind"]),
    any_under(FloorList::Network, &["hyper"]),
    any_under(FloorList::Network, &["ureq"]),
    any_under(FloorList::Network, &["tokio", "net"]),
    any_under(FloorList::Database, &["sqlx"]),
    any_under(FloorList::Database, &["tokio_postgres"]),
    any_under(FloorList::Database, &["postgres"]),
    any_under(FloorList::Database, &["diesel"]),
    any_under(FloorList::Database, &["rusqlite"]),
    call(FloorList::Environment, &["env", "var"]),
    call(FloorList::Environment, &["env", "var_os"]),
    call(FloorList::Environment, &["env", "vars"]),
    call(FloorList::Environment, &["env", "vars_os"]),
    any_under(FloorList::File, &["std", "fs"]),
    any_under(FloorList::File, &["tokio", "fs"]),
    call(FloorList::File, &["File", "open"]),
    call(FloorList::File, &["File", "create"]),
    call(FloorList::File, &["OpenOptions", "new"]),
    call(FloorList::Concurrency, &["tokio", "spawn"]),
    call(FloorList::Concurrency, &["task", "spawn"]),
    call(FloorList::Concurrency, &["spawn_local"]),
    call(FloorList::Concurrency, &["spawn_blocking"]),
    call(FloorList::Concurrency, &["thread", "spawn"]),
    call(FloorList::Concurrency, &["thread", "scope"]),
    macro_call(FloorList::Concurrency, &["join"]),
    macro_call(FloorList::Concurrency, &["try_join"]),
    macro_call(FloorList::Concurrency, &["select"]),
    call(FloorList::Concurrency, &["join_all"]),
    call(FloorList::Concurrency, &["tokio", "time", "sleep"]),
    any_under(FloorList::Concurrency, &["rayon"]),
];

/// What the first argument of a step method names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StepTarget {
    /// A queued task or a database step.
    Task,
    /// A task that runs in the seat of the wake-up.
    InlineTask,
    /// A child workflow.
    Child,
}

/// The methods of the context that take the call of a step or a child as their first argument, each with what that
/// argument names.
const STEP_METHODS: &[(&str, StepTarget)] = &[
    ("run_step", StepTarget::Task),
    ("start_step", StepTarget::Task),
    ("run_inline_step", StepTarget::InlineTask),
    ("run_database_step", StepTarget::Task),
    ("run_child", StepTarget::Child),
    ("start_child", StepTarget::Child),
    ("run_step_with_end_hooks", StepTarget::Task),
    ("start_step_with_end_hooks", StepTarget::Task),
    ("run_inline_step_with_end_hooks", StepTarget::InlineTask),
    ("run_database_step_with_end_hooks", StepTarget::Task),
    ("run_child_with_end_hooks", StepTarget::Child),
    ("start_child_with_end_hooks", StepTarget::Child),
];

/// The methods of the graph builder that make a node with a target. The second argument is the call of the target: the
/// first is the node id. Their names are common words, so only a call on the builder counts.
const NODE_METHODS: &[(&str, StepTarget)] = &[
    ("task", StepTarget::Task),
    ("task_with_end_hooks", StepTarget::Task),
    ("task_after", StepTarget::Task),
    ("task_after_with_end_hooks", StepTarget::Task),
    ("child", StepTarget::Child),
    ("child_with_end_hooks", StepTarget::Child),
    ("child_after", StepTarget::Child),
    ("child_after_with_end_hooks", StepTarget::Child),
];

/// The index of the first token of the second argument, or the length of `arguments` when there is none.
fn second_argument_start(arguments: &[TokenTree]) -> usize {
    arguments
        .iter()
        .position(|token| is_punct(Some(token), ','))
        .map_or(arguments.len(), |comma| comma + 1)
}

/// What the first argument of a send method names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SentTarget {
    /// A task run that the body sends.
    Task,
    /// A workflow run that the body starts and does not wait for as a child.
    Workflow,
}

/// The context methods that read another run.
const OBSERVING_METHODS: [&str; 2] = ["state", "published"];

/// The methods of the context that take the call of a task or a workflow as their first argument and start a run that
/// is no step and no child. Their names are common words, so only a call on the context counts.
const SEND_METHODS: &[(&str, SentTarget)] = &[
    ("send", SentTarget::Task),
    ("send_keyed", SentTarget::Task),
    ("start", SentTarget::Workflow),
    ("start_keyed", SentTarget::Workflow),
    ("signal_or_start", SentTarget::Workflow),
];

/// The methods of the context that take a list of calls of one task as their first argument.
const STEP_LIST_METHODS: [&str; 2] = ["start_steps", "start_steps_with_end_hooks"];

/// The methods that add calls to a list.
const LIST_ADD_METHODS: [&str; 3] = ["push", "extend", "insert"];

/// The tasks of the calls that a list holds, as far as the text of the body names them.
#[derive(Clone)]
enum ListTasks {
    /// The type path of each named task, once. A new list (`Vec::new()`) has none yet.
    Named(Vec<TokenStream>),
    /// The body adds a call that names no task.
    Unknown,
}

/// Adds `type_path` to `paths`, if it does not stand there.
fn add_path(paths: &mut Vec<TokenStream>, type_path: TokenStream) {
    let text = type_path.to_string();
    if paths.iter().all(|known| known.to_string() != text) {
        paths.push(type_path);
    }
}

/// Whether a value is a new list with no call: `Vec::new()`, `Vec::with_capacity(..)` or `vec![]`.
fn is_new_list(value: &[TokenTree]) -> bool {
    if let [name, bang, TokenTree::Group(items)] = value {
        return ident_text(Some(name)).is_some_and(|word| word == "vec")
            && is_punct(Some(bang), '!')
            && items.stream().is_empty();
    }
    read_path(value, 0).is_some_and(|(segments, end)| {
        end + 1 == value.len()
            && matches!(segments.as_slice(), [.., list, make] if list == "Vec" && (make == "new" || make == "with_capacity"))
    })
}

/// The index of the `=` of `let name = ..` or `let name: Type = ..`; `after_name` stands behind the name.
fn let_value_at(tokens: &[TokenTree], after_name: usize) -> Option<usize> {
    if is_assignment(tokens, after_name) {
        return Some(after_name);
    }
    if !is_punct(tokens.get(after_name), ':') {
        return None;
    }
    let mut at = after_name + 1;
    while at < tokens.len() && !is_punct(tokens.get(at), ';') {
        if is_punct(tokens.get(at), '<') {
            at = skip_angle_arguments(tokens, at);
        } else if is_assignment(tokens, at) {
            return Some(at);
        } else {
            at += 1;
        }
    }
    None
}

/// The type path `X` of a call of `X` at the start of `tokens`: `X::call(..)`, `X::step_call(..)`, `X::inline_call(..)`,
/// `X::node_call(..)` or `X::child_call(..)`. Options of the call can follow (`X::step_call(..).start_by(..)`): the call keeps its definition.
fn call_type_path(tokens: &[TokenTree]) -> Option<TokenStream> {
    type_path_of(tokens, &CALL_FUNCTIONS)
}

/// The functions of a definition that make a call of it.
const CALL_FUNCTIONS: [&str; 5] = [
    "call",
    "step_call",
    "inline_call",
    "node_call",
    "child_call",
];

/// What a call writes as `among`, the definitions that it can start.
enum Among {
    NotWritten,
    /// The type path `X` of each `X::definition()` of the written list.
    Listed(Vec<TokenStream>),
    /// A value that is no written list of `X::definition()`.
    NotReadable,
}

impl Among {
    /// The `.among(..)` of the tokens of a call. Pure.
    fn of(tokens: &[TokenTree]) -> Among {
        let written = tokens.windows(3).find_map(|window| match window {
            [dot, name, TokenTree::Group(arguments)]
                if is_punct(Some(dot), '.')
                    && ident_text(Some(name)).is_some_and(|name| name == "among") =>
            {
                Some(arguments.stream().into_iter().collect::<Vec<TokenTree>>())
            }
            _ => None,
        });
        match written.as_deref() {
            None => Among::NotWritten,
            Some([TokenTree::Group(list)]) if list.delimiter() == Delimiter::Bracket => {
                let elements: Vec<TokenTree> = list.stream().into_iter().collect();
                let paths: Option<Vec<TokenStream>> = elements
                    .split(|token| is_punct(Some(token), ','))
                    .filter(|element| !element.is_empty())
                    .map(|element| type_path_of(element, &["definition"]))
                    .collect();
                match paths {
                    Some(paths) if !paths.is_empty() => Among::Listed(paths),
                    Some(_) | None => Among::NotReadable,
                }
            }
            Some(_) => Among::NotReadable,
        }
    }

    /// The `.among(..)` calls in `tokens`, at any depth: a list of calls writes them in its elements. Pure.
    fn all_in(tokens: &[TokenTree]) -> Vec<Among> {
        let mut found = Vec::new();
        let mut pending = vec![tokens.to_vec()];
        while let Some(level) = pending.pop() {
            match Among::of(&level) {
                Among::NotWritten => {}
                written @ (Among::Listed(_) | Among::NotReadable) => found.push(written),
            }
            pending.extend(level.into_iter().filter_map(|token| match token {
                TokenTree::Group(group) => Some(group.stream().into_iter().collect()),
                TokenTree::Ident(_) | TokenTree::Punct(_) | TokenTree::Literal(_) => None,
            }));
        }
        found
    }
}

/// The type path `X` of the run `X::ref_of(..)` or `&X::ref_of(..)` at the start of `tokens`.
fn run_type_path(tokens: &[TokenTree]) -> Option<TokenStream> {
    let borrowed = usize::from(is_punct(tokens.first(), '&'));
    type_path_of(&tokens[borrowed..], &["ref_of"])
}

/// The type path `X` of `X::f(..)` at the start of `tokens`, for a function `f` of `functions`.
fn type_path_of(tokens: &[TokenTree], functions: &[&str]) -> Option<TokenStream> {
    let read = read_path_parts(tokens, 0)?;
    let is_call = matches!(tokens.get(read.end), Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Parenthesis);
    let [.., owner, function] = read.segments.as_slice() else {
        return None;
    };
    let sep = read.last_sep?;
    if !is_call || !functions.contains(&function.as_str()) || !starts_uppercase(owner) {
        return None;
    }
    Some(tokens[..sep].iter().cloned().collect())
}

/// The name at the start of a value that is this name or an option of the call that it holds: `name`, `name, ..`,
/// `name;` or `name.deadline(..)`.
fn name_of_value(value: &[TokenTree]) -> Option<String> {
    match value {
        [name] => ident_text(Some(name)),
        [name, TokenTree::Punct(after), ..] if matches!(after.as_char(), ',' | ';' | '.') => {
            ident_text(Some(name))
        }
        _ => None,
    }
}

/// The names that the body assigns (`name = ..`) anywhere: a loop can read such a name before its assignment, so the
/// scan does not follow what the name holds. `name = name.deadline(..)` keeps the definition of the call.
fn assigned_names(body: &TokenStream) -> HashSet<String> {
    let mut names = HashSet::new();
    let mut pending = vec![body.clone()];
    while let Some(stream) = pending.pop() {
        let tokens: Vec<TokenTree> = stream.into_iter().collect();
        let mut next = 0;
        while let Some(token) = tokens.get(next) {
            // `name = member` in a `wait_first!` is the name of a member and no assignment.
            if let Some((call, after)) = wait_first_call_at(&tokens, next) {
                pending.extend(call.author_code());
                next = after;
                continue;
            }
            let at = next;
            next += 1;
            if let TokenTree::Group(group) = token {
                pending.push(group.stream());
            }
            let Some(name) = ident_text(Some(token)) else {
                continue;
            };
            let before = at.checked_sub(1).and_then(|index| tokens.get(index));
            let is_new_or_member = is_punct(before, '.')
                || ident_text(before).is_some_and(|word| word == "let" || word == "mut");
            let keeps_its_call = is_punct(tokens.get(at + 3), '.')
                && ident_text(tokens.get(at + 2)).as_ref() == Some(&name);
            if is_assignment(&tokens, at + 1) && !is_new_or_member && !keeps_its_call {
                names.insert(name);
            }
        }
    }
    names
}

/// The call `wait_first!(..)` whose path starts at `at` (`wait_first`, `blocking::wait_first`, ..), and the index after
/// it. `None` for other code, and for a call that does not read: the macro itself refuses that one.
fn wait_first_call_at(tokens: &[TokenTree], at: usize) -> Option<(WaitFirstCall, usize)> {
    let (segments, end) = read_path(tokens, at)?;
    if segments.last()? != "wait_first" || !is_punct(tokens.get(end), '!') {
        return None;
    }
    let Some(TokenTree::Group(arguments)) = tokens.get(end + 1) else {
        return None;
    };
    let call = crate::wait_first::read_call(arguments.stream()).ok()?;
    Some((call, end + 2))
}

/// The expression with no leading `&` or `&mut`: `&ctx` in a `wait_first!` is the context itself.
fn without_borrow(expression: &[TokenTree]) -> &[TokenTree] {
    match expression {
        [TokenTree::Punct(borrow), TokenTree::Ident(word), rest @ ..]
            if borrow.as_char() == '&' && word == "mut" =>
        {
            rest
        }
        [TokenTree::Punct(borrow), rest @ ..] if borrow.as_char() == '&' => rest,
        _ => expression,
    }
}

/// Whether the `=` of an assignment or of a `let` stands at `at`: no `==` and no `=>`.
fn is_assignment(tokens: &[TokenTree], at: usize) -> bool {
    is_punct(tokens.get(at), '=')
        && !is_punct(tokens.get(at + 1), '=')
        && !is_punct(tokens.get(at + 1), '>')
}

/// Whether the group before `after` is the end of a pattern (`Order { call } =>`, `let Order { call } = ..`,
/// `|Order { call }|`, `for Order { call } in ..`) and not a block or a value.
fn ends_a_pattern(after: Option<&TokenTree>) -> bool {
    is_punct(after, '=')
        || is_punct(after, '|')
        || ident_text(after).is_some_and(|word| word == "in")
}

/// A match of the floor, or another finding of the scan.
#[derive(Debug, Clone)]
pub(crate) struct Finding {
    pub(crate) code: &'static str,
    pub(crate) detail: String,
    pub(crate) span: Span,
}

/// A `new_segment::<D>(..)` call: the tokens of `D`.
#[derive(Debug, Clone)]
pub(crate) struct SegmentTarget {
    pub(crate) target: TokenStream,
    pub(crate) span: Span,
}

/// A step, child or node call whose argument names no target: it is no call of a definition `X` (`X::step_call(..)`,
/// `X::node_call(..)`) and no name bound to one.
#[derive(Debug, Clone)]
pub(crate) struct UnnamedCall {
    pub(crate) method: String,
    target: StepTarget,
    pub(crate) span: Span,
}

impl UnnamedCall {
    /// The constructor of the client's `UnnamedCall` for the kind of definition that the call names.
    fn constructor(&self) -> proc_macro2::Ident {
        let name = match self.target {
            StepTarget::Task | StepTarget::InlineTask => "task",
            StepTarget::Child => "workflow",
        };
        proc_macro2::Ident::new(name, Span::call_site())
    }
}

/// What the scan of one body found.
#[derive(Debug, Default)]
pub(crate) struct BodyScan {
    pub(crate) findings: Vec<Finding>,
    /// Each patch that `patch_applies` names as a constant path or `Patch::new("..")`.
    pub(crate) patches: Vec<TokenStream>,
    /// The type path of each task or database step that a step method or a node method names as `X::step_call(..)`,
    /// `X::inline_call(..)` or `X::node_call(..)`.
    pub(crate) task_targets: Vec<TokenStream>,
    /// The type paths of `task_targets` that the body runs as inline steps.
    pub(crate) inline_targets: Vec<TokenStream>,
    /// The type path of each child workflow that `run_child`, `start_child` or a node method names as `X::child_call(..)`.
    pub(crate) child_targets: Vec<TokenStream>,
    /// The type path of each task that a send method of the context names as `X::call(..)`. Another argument gives no
    /// fact: a send makes no wait edge, so the check asks for no declaration of it.
    pub(crate) sent_tasks: Vec<TokenStream>,
    /// As `sent_tasks`, for the workflows that a start method of the context names.
    pub(crate) started_workflows: Vec<TokenStream>,
    /// The step, child and node calls that name no target.
    pub(crate) unnamed_calls: Vec<UnnamedCall>,
    /// The places where the context or the builder is used other than as `ctx.method(..)`: the body may pass it to a
    /// function whose calls the scan cannot see.
    pub(crate) passed_on: Vec<Span>,
    /// The type `X` of each call that reads another run (`ctx.state`, `ctx.published`) or waits for its change
    /// (`ChangeOf::..`) and names it as `X::ref_of(..)`.
    pub(crate) observed_definitions: Vec<TokenStream>,
    /// The calls of this kind that take any other expression.
    pub(crate) unnamed_observing_sites: usize,
    pub(crate) segment_targets: Vec<SegmentTarget>,
    /// Whether the walk read the whole body. Every fact above holds what the walk read before it stopped.
    pub(crate) end: ScanEnd,
}

/// How the walk of a body ended.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ScanEnd {
    /// The walk read every token of the body.
    #[default]
    Finished,
    /// The walk met a group nested deeper than `NESTING_BOUND` and stopped.
    NestingBoundReached,
}

/// The walk stopped before the end of the body.
#[derive(Debug)]
enum ScanFailure {
    NestedTooDeep,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Region {
    Body,
    RecordCompute,
}

struct Scanner<'a> {
    kind: ImplKind,
    context_name: Option<&'a str>,
    scan: BodyScan,
    /// The names that hold a call at the token that the walk reads, with the tokens of its type path: `let name =
    /// X::call(..)` gives `name` the call of `X`.
    held_calls: HashMap<String, TokenStream>,
    /// The names that hold a list of calls at the token that the walk reads, with the tasks that their `let` names.
    held_lists: HashMap<String, Vec<TokenStream>>,
    /// The tasks of the calls that the body adds to a list after its `let`. A loop adds them in its own block, so the end
    /// of a block does not take them back.
    added_calls: HashMap<String, ListTasks>,
    /// The names that the body assigns: the scan names no target by one of them.
    assigned_names: HashSet<String>,
}

/// Scans the body of `run` or `build`. `context_name` is the name of the context parameter, when the function has one.
/// A body nested deeper than `NESTING_BOUND` gives the facts read until then, with `end` set to
/// `ScanEnd::NestingBoundReached`.
pub(crate) fn scan_body(body: TokenStream, kind: ImplKind, context_name: Option<&str>) -> BodyScan {
    let mut scanner = Scanner {
        kind,
        context_name,
        scan: BodyScan::default(),
        held_calls: HashMap::new(),
        held_lists: HashMap::new(),
        added_calls: HashMap::new(),
        assigned_names: assigned_names(&body),
    };
    match scanner.walk(body, Region::Body, 0) {
        Ok(()) => {}
        Err(ScanFailure::NestedTooDeep) => scanner.scan.end = ScanEnd::NestingBoundReached,
    }
    scanner.scan
}

pub(crate) fn is_punct(token: Option<&TokenTree>, character: char) -> bool {
    matches!(token, Some(TokenTree::Punct(punct)) if punct.as_char() == character)
}

fn is_path_separator(tokens: &[TokenTree], at: usize) -> bool {
    is_punct(tokens.get(at), ':') && is_punct(tokens.get(at + 1), ':')
}

pub(crate) fn ident_text(token: Option<&TokenTree>) -> Option<String> {
    match token {
        Some(TokenTree::Ident(ident)) => Some(ident.to_string()),
        _ => None,
    }
}

/// The segments and token bounds of one path read from a token slice.
struct ReadPath {
    segments: Vec<String>,
    /// The index of the first token after the path (including any trailing `::<..>`).
    end: usize,
    /// The index of the `::` before the last segment, when the path has at least two segments.
    last_sep: Option<usize>,
}

/// A path written at `start`, with an optional leading `::`. Generic argument lists after `::` are skipped.
fn read_path_parts(tokens: &[TokenTree], start: usize) -> Option<ReadPath> {
    let first_at = if is_path_separator(tokens, start) {
        start + 2
    } else {
        start
    };
    let first = ident_text(tokens.get(first_at))?;
    let mut segments = vec![first];
    let mut at = first_at + 1;
    let mut last_sep = None;
    while is_path_separator(tokens, at) {
        if let Some(next) = ident_text(tokens.get(at + 2)) {
            last_sep = Some(at);
            segments.push(next);
            at += 3;
        } else if is_punct(tokens.get(at + 2), '<') {
            at = skip_angle_arguments(tokens, at + 2);
        } else {
            break;
        }
    }
    Some(ReadPath {
        segments,
        end: at,
        last_sep,
    })
}

/// A path written at `start`: its segments, and the index after it. A generic argument list after `::` is skipped.
fn read_path(tokens: &[TokenTree], start: usize) -> Option<(Vec<String>, usize)> {
    let read = read_path_parts(tokens, start)?;
    Some((read.segments, read.end))
}

/// The index after the `<..>` that opens at `open`. The `>` of an arrow (`fn() -> T`) closes nothing.
fn skip_angle_arguments(tokens: &[TokenTree], open: usize) -> usize {
    let mut depth = 0usize;
    for at in open..tokens.len() {
        if is_angle_open(tokens, at) {
            depth += 1;
        } else if is_angle_close(tokens, at) {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return at + 1;
            }
        }
    }
    tokens.len()
}

fn entry_matches(entry: &FloorEntry, segments: &[String]) -> bool {
    let wanted: Vec<&str> = entry.path.to_vec();
    if entry.wildcard {
        segments.len() > wanted.len()
            && segments[..wanted.len()]
                .iter()
                .map(String::as_str)
                .eq(wanted.iter().copied())
    } else {
        segments.len() >= wanted.len()
            && segments[segments.len() - wanted.len()..]
                .iter()
                .map(String::as_str)
                .eq(wanted.iter().copied())
    }
}

fn path_text(segments: &[String]) -> String {
    segments.join("::")
}

/// True when `name` is written in SCREAMING_CASE, as a constant is.
fn is_constant_name(name: &str) -> bool {
    !name.is_empty()
        && name.chars().all(|character| {
            character.is_ascii_uppercase() || character.is_ascii_digit() || character == '_'
        })
        && name.chars().any(|character| character.is_ascii_uppercase())
}

fn starts_uppercase(name: &str) -> bool {
    name.chars()
        .next()
        .is_some_and(|character| character.is_ascii_uppercase())
}

impl Scanner<'_> {
    fn walk(
        &mut self,
        stream: TokenStream,
        region: Region,
        depth: usize,
    ) -> Result<(), ScanFailure> {
        let tokens: Vec<TokenTree> = stream.into_iter().collect();
        self.walk_from(&tokens, 0, region, depth)
    }

    /// Reads the tokens of one level from the index `start`.
    fn walk_from(
        &mut self,
        tokens: &[TokenTree],
        start: usize,
        region: Region,
        depth: usize,
    ) -> Result<(), ScanFailure> {
        let mut at = start;
        while at < tokens.len() {
            at = self.step(tokens, at, region, depth)?;
        }
        Ok(())
    }

    /// Reads the group at `at`. A block gives back the names of the code around it: what it binds ends with it.
    fn read_group(
        &mut self,
        tokens: &[TokenTree],
        at: usize,
        region: Region,
        depth: usize,
    ) -> Result<usize, ScanFailure> {
        let TokenTree::Group(group) = &tokens[at] else {
            return Ok(at + 1);
        };
        if depth + 1 > NESTING_BOUND {
            return Err(ScanFailure::NestedTooDeep);
        }
        let is_block = group.delimiter() == Delimiter::Brace && !ends_a_pattern(tokens.get(at + 1));
        let held_around = is_block.then(|| (self.held_calls.clone(), self.held_lists.clone()));
        self.walk(group.stream(), region, depth + 1)?;
        if let Some((held_calls, held_lists)) = held_around {
            self.held_calls = held_calls;
            self.held_lists = held_lists;
        }
        Ok(at + 1)
    }

    /// Reads the token at `at` and answers the index to go on from.
    fn step(
        &mut self,
        tokens: &[TokenTree],
        at: usize,
        region: Region,
        depth: usize,
    ) -> Result<usize, ScanFailure> {
        match &tokens[at] {
            TokenTree::Group(_) => self.read_group(tokens, at, region, depth),
            TokenTree::Ident(ident) if ident == "for" => {
                match region {
                    Region::Body => self.read_for_loop(tokens, at),
                    Region::RecordCompute => {}
                }
                Ok(at + 1)
            }
            TokenTree::Ident(ident) if ident == "let" => Ok(self.read_let(tokens, at)),
            TokenTree::Ident(_)
                if is_punct(at.checked_sub(1).and_then(|before| tokens.get(before)), '.') =>
            {
                self.read_method(tokens, at, region, depth)
            }
            TokenTree::Ident(_) => match wait_first_call_at(tokens, at) {
                Some((call, after)) => {
                    self.read_wait_first(&call, tokens[at].span(), region, depth)?;
                    Ok(after)
                }
                None => self.read_path_use(tokens, at, region),
            },
            TokenTree::Punct(_) | TokenTree::Literal(_) => Ok(at + 1),
        }
    }

    /// Reads the parts of a `wait_first!` as the code that they are: the context is the object of the wait, each member
    /// and each arm body is code of the body. In its arm a name is the answer of its member, so it holds no call there.
    fn read_wait_first(
        &mut self,
        call: &WaitFirstCall,
        span: Span,
        region: Region,
        depth: usize,
    ) -> Result<(), ScanFailure> {
        // The parentheses of the call and the braces of its arms.
        let depth = depth + 2;
        if depth > NESTING_BOUND {
            return Err(ScanFailure::NestedTooDeep);
        }
        let names_context = matches!(without_borrow(&call.context), [TokenTree::Ident(name)] if self.context_name.is_some_and(|context| name == context));
        match (names_context, region) {
            (true, Region::Body) => {}
            (true, Region::RecordCompute) => self.scan.findings.push(Finding {
                code: "RECORD_FUNCTION_CALLS_ENGINE",
                detail: "the compute of `record` calls `wait_first!` on the context; a compute does not call the context".to_owned(),
                span,
            }),
            (false, Region::Body | Region::RecordCompute) => {
                self.walk_from(&call.context, 0, region, depth)?;
            }
        }
        self.walk_from(&call.until, 0, region, depth)?;
        match &call.unfinished {
            UnfinishedOption::Given(value) => self.walk_from(value, 0, region, depth)?,
            UnfinishedOption::LeftOut => {}
        }
        for arm in &call.members {
            self.walk_from(&arm.member, 0, region, depth)?;
        }
        for arm in &call.members {
            let name = [TokenTree::Ident(arm.name.clone())];
            self.read_arm(&name, &arm.body, region, depth)?;
        }
        match &call.timeout.binding {
            TimeoutBinding::Named(pattern) => {
                self.read_arm(pattern, &call.timeout.body, region, depth)
            }
            TimeoutBinding::NotNamed => self.read_arm(&[], &call.timeout.body, region, depth),
        }
    }

    /// Reads one arm. The names that its pattern binds hold no call in its body, and what the arm changes ends with it.
    fn read_arm(
        &mut self,
        pattern: &[TokenTree],
        body: &[TokenTree],
        region: Region,
        depth: usize,
    ) -> Result<(), ScanFailure> {
        let held_around = (self.held_calls.clone(), self.held_lists.clone());
        self.walk_from(pattern, 0, region, depth)?;
        self.walk_from(body, 0, region, depth)?;
        (self.held_calls, self.held_lists) = held_around;
        Ok(())
    }

    fn read_path_use(
        &mut self,
        tokens: &[TokenTree],
        at: usize,
        region: Region,
    ) -> Result<usize, ScanFailure> {
        let Some((segments, end)) = read_path(tokens, at) else {
            return Ok(at + 1);
        };
        let span = tokens[at].span();
        let after = tokens.get(end);
        let is_call = matches!(after, Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Parenthesis);
        let is_macro = is_punct(after, '!');
        let names_context = segments.len() == 1 && self.context_name == Some(segments[0].as_str());
        if names_context && !is_punct(after, '.') {
            self.scan.passed_on.push(span);
        }
        // A name that is no receiver and takes no new value is moved or bound again (a pattern, a parameter of a
        // closure): it holds its call no more.
        if segments.len() == 1 && !is_punct(after, '.') && !is_assignment(tokens, end) {
            self.held_calls.remove(&segments[0]);
            self.held_lists.remove(&segments[0]);
        }
        if region == Region::RecordCompute {
            self.read_record_compute_use(&segments, span);
        }
        let waits_for_a_change = segments.len() > 1 && segments[segments.len() - 2] == "ChangeOf";
        if waits_for_a_change
            && region == Region::Body
            && let Some(TokenTree::Group(arguments)) = after
            && arguments.delimiter() == Delimiter::Parenthesis
        {
            let arguments: Vec<TokenTree> = arguments.stream().into_iter().collect();
            self.read_observed_run(&arguments);
        }
        for entry in FLOOR {
            let written_as_wanted = match entry.written {
                Written::Call => is_call,
                Written::Macro => is_macro,
                Written::Any => true,
            };
            let listed_for_graph = self.kind != ImplKind::Graph || entry.list == FloorList::Clock;
            if written_as_wanted && listed_for_graph && entry_matches(entry, &segments) {
                let code = match region {
                    Region::Body => Some(entry.list.code(self.kind)),
                    Region::RecordCompute => entry.list.code_in_record_compute(),
                };
                if let Some(code) = code {
                    self.scan.findings.push(Finding {
                        code,
                        detail: format!(
                            "the body uses `{}`; {}",
                            path_text(&segments),
                            entry.list.hint()
                        ),
                        span,
                    });
                }
                break;
            }
        }
        if self.kind == ImplKind::BlockingDurableFunction
            && region == Region::Body
            && is_call
            && segments.last().is_some_and(|last| last == "catch_unwind")
        {
            self.scan.findings.push(Finding {
                code: "DURABLE_BODY_SWALLOWS_SUSPEND",
                detail: format!(
                    "the body calls `{}`, which can catch the suspend; catch a narrower failure",
                    path_text(&segments)
                ),
                span,
            });
        }
        Ok(end)
    }

    /// The uses inside the compute of `record` that call the context or Perennial.
    fn read_record_compute_use(&mut self, segments: &[String], span: Span) {
        let calls_context = self
            .context_name
            .is_some_and(|name| segments.len() > 1 && segments[0] == name)
            || segments.first().is_some_and(|first| first == "perennial");
        if calls_context {
            self.scan.findings.push(Finding {
                code: "RECORD_FUNCTION_CALLS_ENGINE",
                detail: format!(
                    "the compute of `record` uses `{}`; a compute does not call the context",
                    path_text(segments)
                ),
                span,
            });
        }
    }

    /// The kind of target that the method `name` takes, and the index of the argument token at which the target starts: a
    /// step method takes it first, a node method of a graph builder takes it after the node id.
    fn target_method(
        &self,
        name: &str,
        argument_tokens: &[TokenTree],
        is_context_call: bool,
    ) -> Option<(StepTarget, usize)> {
        if let Some((_, target)) = STEP_METHODS.iter().find(|(method, _)| *method == name) {
            return Some((*target, 0));
        }
        let names_a_node = self.kind == ImplKind::Graph && is_context_call;
        let (_, target) = NODE_METHODS
            .iter()
            .find(|(method, _)| names_a_node && *method == name)?;
        Some((*target, second_argument_start(argument_tokens)))
    }

    /// The facts of the method call `name` at `at`: a patch, the target of a step, a child, a list or a send, and the calls
    /// that it adds to a list. Answers the index of the argument token that is a name whose call or list the step or the node
    /// takes: the walk does not read it, so the name keeps its call for another arm. `None`: the walk reads each token.
    fn read_call_facts(
        &mut self,
        tokens: &[TokenTree],
        at: usize,
        name: &str,
        argument_tokens: &[TokenTree],
        is_context_call: bool,
    ) -> Option<usize> {
        if name == "patch_applies" {
            self.read_patch_argument(argument_tokens);
        }
        let span = tokens[at].span();
        let mut kept_name = None;
        if let Some((target, start)) = self.target_method(name, argument_tokens, is_context_call) {
            let argument = &argument_tokens[start..];
            self.read_step_target(target, argument, name, span);
            kept_name = name_of_value(argument)
                .is_some_and(|name| self.held_calls.contains_key(&name))
                .then_some(start);
        }
        if STEP_LIST_METHODS.contains(&name) {
            self.read_step_list(argument_tokens, name, span);
            kept_name = name_of_value(argument_tokens)
                .is_some_and(|name| self.held_lists.contains_key(&name))
                .then_some(0);
        }
        if LIST_ADD_METHODS.contains(&name)
            && let Some(list) = at
                .checked_sub(2)
                .and_then(|index| ident_text(tokens.get(index)))
        {
            self.read_added_calls(list, argument_tokens);
        }
        if is_context_call
            && let Some((_method, target)) = SEND_METHODS.iter().find(|(method, _)| *method == name)
        {
            self.read_sent_target(*target, argument_tokens);
        }
        kept_name
    }

    /// A method call `.name(..)` or `.name::<T>(..)`.
    fn read_method(
        &mut self,
        tokens: &[TokenTree],
        at: usize,
        region: Region,
        depth: usize,
    ) -> Result<usize, ScanFailure> {
        let Some(name) = ident_text(tokens.get(at)) else {
            return Ok(at + 1);
        };
        let mut open = at + 1;
        if is_path_separator(tokens, open) && is_punct(tokens.get(open + 2), '<') {
            if name == "new_segment" {
                self.read_segment_target(tokens, open + 2);
            }
            open = skip_angle_arguments(tokens, open + 2);
        }
        let Some(TokenTree::Group(arguments)) = tokens.get(open) else {
            return Ok(at + 1);
        };
        if arguments.delimiter() != Delimiter::Parenthesis {
            return Ok(at + 1);
        }
        let is_context_call = at >= 2
            && ident_text(tokens.get(at - 2))
                .is_some_and(|receiver| self.context_name == Some(receiver.as_str()));
        if is_context_call && region == Region::RecordCompute {
            self.scan.findings.push(Finding {
                code: "RECORD_FUNCTION_CALLS_ENGINE",
                detail: format!("the compute of `record` calls `{name}` on the context; a compute does not call the context"),
                span: tokens[at].span(),
            });
        }
        let argument_tokens: Vec<TokenTree> = arguments.stream().into_iter().collect();
        let kept_name = self.read_call_facts(tokens, at, &name, &argument_tokens, is_context_call);
        if is_context_call && region == Region::Body && OBSERVING_METHODS.contains(&name.as_str()) {
            self.read_observed_run(&argument_tokens);
        }
        let inner_region = if is_context_call && name == "record" {
            Region::RecordCompute
        } else {
            region
        };
        if depth + 1 > NESTING_BOUND {
            return Err(ScanFailure::NestedTooDeep);
        }
        let read_from = match kept_name {
            Some(name_at) => {
                self.walk_from(&argument_tokens[..name_at], 0, inner_region, depth + 1)?;
                name_at + 1
            }
            None => 0,
        };
        self.walk_from(&argument_tokens, read_from, inner_region, depth + 1)?;
        Ok(open + 1)
    }

    fn read_segment_target(&mut self, tokens: &[TokenTree], open: usize) {
        let close = skip_angle_arguments(tokens, open);
        if close > open + 2 {
            let target: TokenStream = tokens[open + 1..close - 1].iter().cloned().collect();
            self.scan.segment_targets.push(SegmentTarget {
                target,
                span: tokens[open + 1].span(),
            });
        }
    }

    /// A patch written as a constant path or as `Patch::new("..")` is a fact; any other argument is computed.
    fn read_patch_argument(&mut self, argument: &[TokenTree]) {
        let Some((segments, end)) = read_path(argument, 0) else {
            return;
        };
        let whole_argument = end == argument.len();
        let is_constant_path =
            whole_argument && segments.last().is_some_and(|last| is_constant_name(last));
        let is_patch_new = segments.len() >= 2
            && segments[segments.len() - 2] == "Patch"
            && segments[segments.len() - 1] == "new"
            && end + 1 == argument.len()
            && matches!(argument.get(end), Some(TokenTree::Group(group)) if group.delimiter() == Delimiter::Parenthesis && matches!(group.stream().into_iter().collect::<Vec<_>>().as_slice(), [TokenTree::Literal(_)]));
        if is_constant_path || is_patch_new {
            self.scan.patches.push(argument.iter().cloned().collect());
        }
    }

    /// `let name = X::step_call(..)` gives `name` the call of `X`, so a later `ctx.run_step(name)` names `X`. Any other value
    /// takes the call from the name. Answers the index to go on from: the `=`, or the pattern of another form of `let`.
    fn read_let(&mut self, tokens: &[TokenTree], at: usize) -> usize {
        let is_mutable = ident_text(tokens.get(at + 1)).is_some_and(|word| word == "mut");
        let name_at = at + 1 + usize::from(is_mutable);
        let Some(name) = ident_text(tokens.get(name_at)) else {
            return at + 1;
        };
        let Some(equals_at) = let_value_at(tokens, name_at + 1) else {
            return at + 1;
        };
        let value = &tokens[equals_at + 1..];
        self.read_let_list(&name, value);
        match self.call_type_path_of(value) {
            Some(type_path) => self.held_calls.insert(name, type_path),
            None => self.held_calls.remove(&name),
        };
        equals_at
    }

    /// `let name = <a value with X::step_call>;` or `let name = Vec::new();` gives `name` a list of calls. Any other value
    /// takes the list from the name.
    fn read_let_list(&mut self, name: &str, value: &[TokenTree]) {
        let end = value
            .iter()
            .position(|token| is_punct(Some(token), ';'))
            .unwrap_or(value.len());
        let paths = self.call_type_paths_in(&value[..end]);
        let _calls_of_the_list_before = self.added_calls.remove(name);
        if paths.is_empty() && !is_new_list(&value[..end]) {
            self.held_lists.remove(name);
        } else {
            self.held_lists.insert(name.to_owned(), paths);
        }
    }

    /// `list.push(..)`, `list.extend(..)` or `list.insert(..)`: the tasks of the added calls, for a name that holds a list.
    fn read_added_calls(&mut self, list: String, added: &[TokenTree]) {
        if !self.held_lists.contains_key(&list) {
            return;
        }
        let paths = self.call_type_paths_in(added);
        let tasks = self
            .added_calls
            .entry(list)
            .or_insert(ListTasks::Named(Vec::new()));
        match tasks {
            ListTasks::Named(_) if paths.is_empty() => *tasks = ListTasks::Unknown,
            ListTasks::Named(known) => {
                for path in paths {
                    add_path(known, path);
                }
            }
            ListTasks::Unknown => {}
        }
    }

    /// The tasks of the list that a name holds, or none when the text does not name each of them.
    fn tasks_of_list(&self, name: &str) -> Vec<TokenStream> {
        let Some(held) = self.held_lists.get(name) else {
            return Vec::new();
        };
        if self.assigned_names.contains(name) {
            return Vec::new();
        }
        let mut paths = held.clone();
        match self.added_calls.get(name) {
            Some(ListTasks::Unknown) => return Vec::new(),
            Some(ListTasks::Named(added)) => {
                for path in added {
                    add_path(&mut paths, path.clone());
                }
            }
            None => {}
        }
        paths
    }

    /// The type path `X` of each `X::step_call` in `tokens`, at any depth, and of each name that holds a call or a list of
    /// calls. A list writes a call as an element (`vec![X::step_call(1)]`) or as the function of an iterator
    /// (`.map(X::step_call)`).
    fn call_type_paths_in(&self, tokens: &[TokenTree]) -> Vec<TokenStream> {
        let mut paths = Vec::new();
        let mut pending = vec![tokens.to_vec()];
        while let Some(level) = pending.pop() {
            let mut at = 0;
            while at < level.len() {
                if let TokenTree::Group(group) = &level[at] {
                    pending.push(group.stream().into_iter().collect());
                }
                let Some(read) = read_path_parts(&level, at) else {
                    at += 1;
                    continue;
                };
                let is_member =
                    is_punct(at.checked_sub(1).and_then(|before| level.get(before)), '.');
                if let ([.., owner, function], Some(sep)) =
                    (read.segments.as_slice(), read.last_sep)
                {
                    if function == "step_call" && starts_uppercase(owner) {
                        add_path(&mut paths, level[at..sep].iter().cloned().collect());
                    }
                } else if !is_member && !is_path_separator(&level, at) {
                    let held_call = self.call_type_path_of(&level[at..=at]);
                    for path in held_call
                        .into_iter()
                        .chain(self.tasks_of_list(&read.segments[0]))
                    {
                        add_path(&mut paths, path);
                    }
                }
                at = read.end;
            }
        }
        paths
    }

    /// The first argument of `start_steps`: each task that the list names is a task target. A list that names none is an
    /// unnamed call of `method` at `span`.
    fn read_step_list(&mut self, argument: &[TokenTree], method: &str, span: Span) {
        let mut paths = self.call_type_paths_in(argument);
        let mut is_readable = true;
        for among in Among::all_in(argument) {
            match among {
                Among::Listed(listed) => listed
                    .into_iter()
                    .for_each(|path| add_path(&mut paths, path)),
                Among::NotWritten => {}
                Among::NotReadable => is_readable = false,
            }
        }
        if paths.is_empty() || !is_readable {
            self.scan.unnamed_calls.push(UnnamedCall {
                method: method.to_owned(),
                target: StepTarget::Task,
                span,
            });
        }
        self.scan.task_targets.extend(paths);
    }

    /// The type path of the call that a value is: a call of `X` by one of `CALL_FUNCTIONS` (`X::node_call(..)`,
    /// `X::child_call(..)`), or a name that holds one.
    fn call_type_path_of(&self, value: &[TokenTree]) -> Option<TokenStream> {
        call_type_path(value).or_else(|| {
            let name = name_of_value(value)?;
            let held = self.held_calls.get(&name)?;
            (!self.assigned_names.contains(&name)).then(|| held.clone())
        })
    }

    /// The argument of a step method or a node method that names its target: `X::step_call(..)`, `X::inline_call(..)`,
    /// `X::node_call(..)`, `X::child_call(..)` or a name that holds one, and each `X::definition()` of its `.among([..])`, gives a fact `X`: a task target for a step and for a task node (an inline step also gives an inline
    /// target), and a child target for a child call and for a child node (with or without end hooks). Any other argument
    /// is an unnamed call of `method` at `span`.
    fn read_step_target(
        &mut self,
        target: StepTarget,
        argument: &[TokenTree],
        method: &str,
        span: Span,
    ) {
        let written = self.call_type_path_of(argument);
        let mut named: Vec<TokenStream> = written.into_iter().collect();
        let mut is_readable = true;
        match Among::of(argument) {
            Among::Listed(listed) => listed
                .into_iter()
                .for_each(|path| add_path(&mut named, path)),
            Among::NotWritten => {}
            Among::NotReadable => is_readable = false,
        }
        if named.is_empty() || !is_readable {
            self.scan.unnamed_calls.push(UnnamedCall {
                method: method.to_owned(),
                target,
                span,
            });
        }
        match target {
            StepTarget::Child => self.scan.child_targets.extend(named),
            StepTarget::Task => self.scan.task_targets.extend(named),
            StepTarget::InlineTask => {
                self.scan.inline_targets.extend(named.iter().cloned());
                self.scan.task_targets.extend(named);
            }
        }
    }

    /// The first argument of a call that observes another run: `X::ref_of(..)` gives the fact `X`.
    fn read_observed_run(&mut self, argument: &[TokenTree]) {
        match run_type_path(argument) {
            Some(type_path) => self.scan.observed_definitions.push(type_path),
            None => self.scan.unnamed_observing_sites += 1,
        }
    }

    /// The first argument of a send method: `X::call(..)` or a name that holds one gives the fact `X`.
    fn read_sent_target(&mut self, target: SentTarget, argument: &[TokenTree]) {
        let Some(type_path) = self.call_type_path_of(argument) else {
            return;
        };
        match target {
            SentTarget::Task => self.scan.sent_tasks.push(type_path),
            SentTarget::Workflow => self.scan.started_workflows.push(type_path),
        }
    }

    /// `for .. in <expression> {`: the written forms of unordered iteration in the expression.
    fn read_for_loop(&mut self, tokens: &[TokenTree], at: usize) {
        if is_punct(tokens.get(at + 1), '<') {
            return;
        }
        let Some(in_at) = (at + 1..tokens.len())
            .take_while(|&index| !matches!(&tokens[index], TokenTree::Group(group) if group.delimiter() == Delimiter::Brace))
            .find(|&index| ident_text(tokens.get(index)).is_some_and(|text| text == "in"))
        else {
            return;
        };
        let mut index = in_at + 1;
        while index < tokens.len()
            && !matches!(&tokens[index], TokenTree::Group(group) if group.delimiter() == Delimiter::Brace)
        {
            let unordered = |name: Option<String>| {
                name.is_some_and(|text| text == "HashSet" || text == "HashMap")
            };
            let from_literal = unordered(ident_text(tokens.get(index)))
                && is_path_separator(tokens, index + 1)
                && ident_text(tokens.get(index + 3)).is_some_and(|text| text == "from");
            let collected = ident_text(tokens.get(index)).is_some_and(|text| text == "collect")
                && is_path_separator(tokens, index + 1)
                && is_punct(tokens.get(index + 3), '<')
                && unordered(ident_text(tokens.get(index + 4)));
            if from_literal || collected {
                self.scan.findings.push(Finding {
                    code: "DURABLE_BODY_UNORDERED_ITERATION",
                    detail: "the body iterates an unordered collection; iterate a sorted list"
                        .to_owned(),
                    span: tokens[index].span(),
                });
                return;
            }
            index += 1;
        }
    }
}

/// The parts of the impl that the attribute reads.
struct ImplParts {
    kind: ImplKind,
    /// The type after `for`, when the impl has no generics: the module-level assertion names it.
    self_type: Option<TokenStream>,
    name: Option<String>,
    version: Option<String>,
    context_name: Option<String>,
    body_function: TokenStream,
}

pub(crate) fn compile_error(span: Span, message: &str) -> TokenStream {
    quote::quote_spanned!(span=> ::core::compile_error!(#message);)
}

/// True when the token at `at` opens an angle-bracket group (and is not `<=` or `<-`).
fn is_angle_open(tokens: &[TokenTree], at: usize) -> bool {
    let Some(TokenTree::Punct(punct)) = tokens.get(at) else {
        return false;
    };
    if punct.as_char() != '<' {
        return false;
    }
    let is_operator = punct.spacing() == proc_macro2::Spacing::Joint
        && (is_punct(tokens.get(at + 1), '=') || is_punct(tokens.get(at + 1), '-'));
    !is_operator
}

/// True when the token at `at` closes an angle-bracket group (and is not `->` or `=>`).
fn is_angle_close(tokens: &[TokenTree], at: usize) -> bool {
    if !is_punct(tokens.get(at), '>') {
        return false;
    }
    let is_arrow = at
        .checked_sub(1)
        .and_then(|before| tokens.get(before))
        .is_some_and(|token| {
            matches!(
                token,
                TokenTree::Punct(prev)
                    if prev.spacing() == proc_macro2::Spacing::Joint
                        && (prev.as_char() == '-' || prev.as_char() == '=')
            )
        });
    !is_arrow
}

/// The index of the first token of the trait path after `impl` and any `impl<..>` generics, or
/// `None` if the `impl<..>` generic list is unclosed.
pub(crate) fn impl_trait_start(head: &[TokenTree], impl_at: usize) -> Option<usize> {
    let mut at = impl_at.saturating_add(1);
    if !is_angle_open(head, at) {
        return Some(at);
    }
    let mut depth = 0usize;
    while at < head.len() {
        if is_angle_open(head, at) {
            depth += 1;
        } else if is_angle_close(head, at) {
            depth = depth.saturating_sub(1);
            if depth == 0 {
                return Some(at + 1);
            }
        }
        at += 1;
    }
    None
}

/// The index of the `for` of `impl .. Trait for Type` after `impl_at`, skipping any `for` inside
/// angle-bracket groups (such as higher-ranked bounds `for<'a> Fn(&'a u8) -> u8`).
pub(crate) fn find_impl_for(head: &[TokenTree], impl_at: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut at = impl_at.saturating_add(1);
    while at < head.len() {
        if is_angle_open(head, at) {
            depth += 1;
        } else if is_angle_close(head, at) {
            depth = depth.saturating_sub(1);
        } else if depth == 0 && ident_text(head.get(at)).is_some_and(|text| text == "for") {
            return Some(at);
        }
        at += 1;
    }
    None
}

/// The kind of the impl and its self type, from the tokens before the body.
fn read_head(head: &[TokenTree]) -> Option<(ImplKind, Option<TokenStream>)> {
    let impl_at = head
        .iter()
        .position(|token| ident_text(Some(token)).is_some_and(|text| text == "impl"))?;
    let trait_start = impl_trait_start(head, impl_at)?;
    let for_at = find_impl_for(head, impl_at)?;
    let has_generics = trait_start > impl_at + 1;
    let trait_name = head
        .get(trait_start..for_at)?
        .iter()
        .take_while(|token| !is_punct(Some(token), '<'))
        .filter_map(|token| ident_text(Some(token)))
        .last()?;
    let kind = ImplKind::from_trait_name(&trait_name)?;
    let self_tokens: TokenStream = head
        .get(for_at + 1..)?
        .iter()
        .take_while(|token| ident_text(Some(token)).is_none_or(|text| text != "where"))
        .cloned()
        .collect();
    let self_type = (!has_generics && !self_tokens.is_empty()).then_some(self_tokens);
    Some((kind, self_type))
}

/// The text of the literal after `const NAME: .. =` in the impl body.
fn read_const_literal(body: &[TokenTree], name: &str) -> Option<String> {
    let at = body.windows(2).position(|pair| {
        ident_text(Some(&pair[0])).is_some_and(|text| text == "const")
            && ident_text(Some(&pair[1])).is_some_and(|text| text == name)
    })?;
    let equals = (at + 2..body.len()).find(|&index| is_punct(body.get(index), '='))?;
    match body.get(equals + 1) {
        Some(TokenTree::Literal(literal)) => Some(literal.to_string().trim_matches('"').to_owned()),
        _ => None,
    }
}

/// The name of the first parameter of the function, the group of its parameters and the group of its body.
pub(crate) fn read_body_function(
    items: &[TokenTree],
    function: &str,
) -> Option<(Option<String>, proc_macro2::Group)> {
    let at = items.windows(2).position(|pair| {
        ident_text(Some(&pair[0])).is_some_and(|text| text == "fn")
            && ident_text(Some(&pair[1])).is_some_and(|text| text == function)
    })?;
    let parameters = items[at + 2..].iter().find_map(|token| match token {
        TokenTree::Group(group) if group.delimiter() == Delimiter::Parenthesis => {
            Some(group.clone())
        }
        TokenTree::Group(_) | TokenTree::Ident(_) | TokenTree::Punct(_) | TokenTree::Literal(_) => {
            None
        }
    })?;
    let body = items[at + 2..].iter().find_map(|token| match token {
        TokenTree::Group(group) if group.delimiter() == Delimiter::Brace => Some(group.clone()),
        TokenTree::Group(_) | TokenTree::Ident(_) | TokenTree::Punct(_) | TokenTree::Literal(_) => {
            None
        }
    })?;
    let parameter_tokens: Vec<TokenTree> = parameters.stream().into_iter().collect();
    let context_name = parameter_tokens
        .iter()
        .take_while(|token| !is_punct(Some(token), ':'))
        .filter_map(|token| ident_text(Some(token)))
        .find(|text| text != "mut");
    Some((context_name, body))
}

/// The index of the first token of the item that holds `fn function` (its attributes come first), or `None` when the
/// impl has no such function. The item starts after the `;` or the `{..}` group that ends the item before it.
fn body_item_start(items: &[TokenTree], function: &str) -> Option<usize> {
    let at = items.windows(2).position(|pair| {
        ident_text(Some(&pair[0])).is_some_and(|text| text == "fn")
            && ident_text(Some(&pair[1])).is_some_and(|text| text == function)
    })?;
    let previous_end = items[..at].iter().rposition(|token| {
        is_punct(Some(token), ';')
            || matches!(token, TokenTree::Group(group) if group.delimiter() == Delimiter::Brace)
    });
    Some(previous_end.map_or(0, |end| end + 1))
}

/// The items of the impl with `#[deny(unused_must_use)]` on the body function (`run` or `build`): a body that drops an
/// outcome does not compile, whatever lints the crate of the body sets. The Rust client has no run-time check of
/// dropped outcomes; this attribute is the check. Pure.
pub(crate) fn items_with_denied_must_use(items: &[TokenTree], function: &str) -> Vec<TokenTree> {
    let Some(start) = body_item_start(items, function) else {
        return items.to_vec();
    };
    let attribute: TokenStream = quote::quote!(#[deny(unused_must_use)]);
    let mut output: Vec<TokenTree> = items[..start].to_vec();
    output.extend(attribute);
    output.extend(items[start..].iter().cloned());
    output
}

fn read_impl(head: &[TokenTree], items: &[TokenTree]) -> Result<ImplParts, &'static str> {
    let (kind, self_type) = read_head(head).ok_or(
        "#[perennial::workflow] goes on `impl DurableFunction`, `impl BlockingDurableFunction` or `impl Graph`",
    )?;
    let (context_name, body_function) = read_body_function(items, kind.body_function())
        .ok_or("the impl has no body function `run` (durable functions) or `build` (graphs)")?;
    Ok(ImplParts {
        kind,
        self_type,
        name: read_const_literal(items, "NAME"),
        version: read_const_literal(items, "VERSION"),
        context_name,
        body_function: body_function.stream(),
    })
}

fn finding_message(parts: &ImplParts, finding: &Finding) -> String {
    let workflow = parts.name.as_deref().unwrap_or("(unnamed)");
    match parts.version.as_deref() {
        Some(version) => format!(
            "{}: workflow {workflow} version {version}: {}",
            finding.code, finding.detail
        ),
        None => format!("{}: workflow {workflow}: {}", finding.code, finding.detail),
    }
}

/// `tokens` with the type of the impl in place of each `Self`, which has no meaning after the impl.
fn with_self_named(tokens: &TokenStream, self_type: &TokenStream) -> TokenStream {
    tokens
        .clone()
        .into_iter()
        .flat_map(|token| match token {
            TokenTree::Ident(name) if name == "Self" => self_type.clone(),
            TokenTree::Group(group) => {
                let inner = with_self_named(&group.stream(), self_type);
                let mut named = proc_macro2::Group::new(group.delimiter(), inner);
                named.set_span(group.span());
                TokenStream::from(TokenTree::Group(named))
            }
            other @ (TokenTree::Ident(_) | TokenTree::Punct(_) | TokenTree::Literal(_)) => {
                TokenStream::from(other)
            }
        })
        .collect()
}

/// The items that follow the impl: one `compile_error!` per finding, and one assertion per `new_segment` target.
fn items_after_impl(parts: &ImplParts, scan: &BodyScan) -> TokenStream {
    let mut items = TokenStream::new();
    for finding in &scan.findings {
        items.extend(compile_error(
            finding.span,
            &finding_message(parts, finding),
        ));
    }
    let trait_ident = proc_macro2::Ident::new(parts.kind.trait_name(), Span::call_site());
    for segment in &scan.segment_targets {
        let Some(self_type) = &parts.self_type else {
            continue;
        };
        let target = with_self_named(&segment.target, self_type);
        items.extend(quote::quote_spanned!(segment.span=>
            const _: () = ::perennial::BodyFacts::assert_same_workflow(
                <#target as ::perennial::#trait_ident>::NAME,
                <#self_type as ::perennial::#trait_ident>::NAME,
            );
        ));
    }
    items
}

/// The expansion of `#[perennial::workflow]`: the impl with `BODY_FACTS`, and the compile errors of the scan.
pub(crate) fn expand(arguments: &TokenStream, item: TokenStream) -> TokenStream {
    if !arguments.is_empty() {
        return compile_error(
            Span::call_site(),
            "#[perennial::workflow] takes no arguments",
        );
    }
    let tokens: Vec<TokenTree> = item.into_iter().collect();
    let Some((TokenTree::Group(body), head)) = tokens.split_last() else {
        return compile_error(
            Span::call_site(),
            "#[perennial::workflow] goes on an impl block",
        );
    };
    if body.delimiter() != Delimiter::Brace {
        return compile_error(
            Span::call_site(),
            "#[perennial::workflow] goes on an impl block",
        );
    }
    let items: Vec<TokenTree> = body.stream().into_iter().collect();
    let parts = match read_impl(head, &items) {
        Ok(parts) => parts,
        Err(message) => return compile_error(body.span(), message),
    };
    let scan = scan_body(
        parts.body_function.clone(),
        parts.kind,
        parts.context_name.as_deref(),
    );
    let patches = &scan.patches;
    let task_targets = &scan.task_targets;
    let inline_targets = &scan.inline_targets;
    let child_targets = &scan.child_targets;
    let sent_tasks = &scan.sent_tasks;
    let started_workflows = &scan.started_workflows;
    let facts = match scan.end {
        ScanEnd::Finished => {
            let unnamed_calls = scan.unnamed_calls.iter().map(|call| {
                let (constructor, method) = (call.constructor(), &call.method);
                quote::quote_spanned!(call.span=>
                    ::perennial::UnnamedCall::#constructor(#method, ::core::line!(), ::core::column!())
                )
            });
            let passed_on = scan.passed_on.iter().map(|span| {
                quote::quote_spanned!(*span=>
                    ::perennial::PlaceInFile::new(::core::line!(), ::core::column!())
                )
            });
            let observed_definitions = &scan.observed_definitions;
            let unnamed_observing_sites = scan.unnamed_observing_sites;
            quote::quote!(
                #[doc(hidden)]
                const BODY_FACTS: ::perennial::BodyFacts = ::perennial::BodyFacts::written_by_workflow_attribute_with(
                    &[ #(#patches),* ],
                    &[ #(#task_targets::NAME),* ],
                    &[ #(#inline_targets::NAME),* ],
                    &[ #(#child_targets::NAME),* ],
                    &[ #(#unnamed_calls),* ],
                    &[ #(#passed_on),* ],
                )
                .with_sent_targets(
                    &[ #(#sent_tasks::NAME),* ],
                    &[ #(#started_workflows::NAME),* ],
                )
                .with_observed_runs(
                    &[ #(|| #observed_definitions::definition().with_plain_ids()),* ],
                    #unnamed_observing_sites,
                );
            )
        }
        ScanEnd::NestingBoundReached => quote::quote!(
            #[doc(hidden)]
            const BODY_FACTS: ::perennial::BodyFacts = ::perennial::BodyFacts::written_by_workflow_attribute_cut_short(
                &[ #(#patches),* ],
                &[ #(#task_targets::NAME),* ],
                &[ #(#inline_targets::NAME),* ],
                &[ #(#child_targets::NAME),* ],
                #NESTING_BOUND,
            )
            .with_sent_targets(
                &[ #(#sent_tasks::NAME),* ],
                &[ #(#started_workflows::NAME),* ],
            );
        ),
    };
    let item_span = head.first().map_or(Span::call_site(), |token| token.span());
    let mut inner: TokenStream = items_with_denied_must_use(&items, parts.kind.body_function())
        .into_iter()
        .collect();
    inner.extend(facts);
    inner.extend(quote::quote_spanned!(item_span=>
        #[doc(hidden)]
        const SITE_FILE: &'static str = ::core::file!();
        #[doc(hidden)]
        const SITE_LINE: u32 = ::core::line!();
        #[doc(hidden)]
        const SITE_COLUMN: u32 = ::core::column!();
    ));
    let mut output: TokenStream = head.iter().cloned().collect();
    output.extend([TokenTree::Group(proc_macro2::Group::new(
        Delimiter::Brace,
        inner,
    ))]);
    output.extend(items_after_impl(&parts, &scan));
    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn scan(kind: ImplKind, body: &str) -> BodyScan {
        let tokens = TokenStream::from_str(body).expect("the body parses");
        scan_body(tokens, kind, Some("ctx"))
    }

    /// The methods of the calls that name no task, or no child workflow.
    fn unnamed(scan: &BodyScan, constructor: &str) -> Vec<String> {
        scan.unnamed_calls
            .iter()
            .filter(|call| call.constructor() == constructor)
            .map(|call| call.method.clone())
            .collect()
    }

    fn codes(scan: &BodyScan) -> Vec<&'static str> {
        scan.findings.iter().map(|finding| finding.code).collect()
    }

    #[test]
    fn a_clock_call_is_found_by_its_last_two_segments() {
        let found = scan(
            ImplKind::DurableFunction,
            "{ let now = chrono::Utc::now(); }",
        );
        assert_eq!(codes(&found), ["DURABLE_BODY_READS_CLOCK"]);
    }

    #[test]
    fn a_name_that_only_looks_like_an_entry_is_not_found() {
        let found = scan(
            ImplKind::DurableFunction,
            "{ let a = ctx.now().await; let b = now(); let c = Utc::nowhere(); }",
        );
        assert!(found.findings.is_empty(), "{:?}", found.findings);
    }

    #[test]
    fn each_list_gives_its_own_code() {
        let found = scan(
            ImplKind::DurableFunction,
            "{ let a = Uuid::new_v4(); let b = reqwest::get(u); let c = sqlx::query(q); let d = env::var(k); \
             let e = std::fs::read(p); let f = tokio::spawn(g); let h = tokio::join!(x, y); }",
        );
        assert_eq!(
            codes(&found),
            [
                "DURABLE_BODY_READS_RANDOMNESS",
                "DURABLE_BODY_CALLS_NETWORK",
                "DURABLE_BODY_CALLS_DATABASE",
                "DURABLE_BODY_READS_ENVIRONMENT",
                "DURABLE_BODY_READS_FILE",
                "DURABLE_BODY_CONCURRENCY_PRIMITIVE",
                "DURABLE_BODY_CONCURRENCY_PRIMITIVE",
            ]
        );
    }

    #[test]
    fn a_wildcard_entry_matches_only_at_the_start_of_a_path() {
        let own = scan(
            ImplKind::DurableFunction,
            "{ let a = crate::postgres::format_id(x); let b = super::sqlx::helper(x); }",
        );
        assert!(own.findings.is_empty(), "{:?}", own.findings);
        for call in [
            "postgres::Client::connect(u)",
            "::postgres::Client::connect(u)",
        ] {
            let found = scan(ImplKind::DurableFunction, &format!("{{ let c = {call}; }}"));
            assert_eq!(codes(&found), ["DURABLE_BODY_CALLS_DATABASE"], "{call}");
        }
    }

    #[test]
    fn a_task_or_a_thread_that_the_body_starts_is_found_under_each_path_of_its_function() {
        for start in [
            "tokio::spawn(work)",
            "tokio::task::spawn(work)",
            "task::spawn(work)",
            "tokio::task::spawn_local(work)",
            "task::spawn_local(work)",
            "tokio::task::spawn_blocking(work)",
            "task::spawn_blocking(work)",
            "std::thread::spawn(work)",
            "thread::spawn(work)",
        ] {
            for kind in [ImplKind::DurableFunction, ImplKind::BlockingDurableFunction] {
                let found = scan(kind, &format!("{{ let started = {start}; }}"));
                assert_eq!(
                    codes(&found),
                    ["DURABLE_BODY_CONCURRENCY_PRIMITIVE"],
                    "{start}"
                );
            }
        }
        let own = scan(
            ImplKind::DurableFunction,
            "{ let a = tasks::spawn(work); let b = pool.spawn(work); }",
        );
        assert!(own.findings.is_empty(), "{:?}", own.findings);
    }

    #[test]
    fn a_graph_builder_is_scanned_for_the_clock_only() {
        let found = scan(
            ImplKind::Graph,
            "{ let a = Utc::now(); let b = Uuid::new_v4(); let c = reqwest::get(u); }",
        );
        assert_eq!(codes(&found), ["GRAPH_BUILDER_READS_CLOCK"]);
    }

    #[test]
    fn a_finding_inside_a_nested_group_is_found() {
        let found = scan(
            ImplKind::DurableFunction,
            "{ if x { for i in 0..3 { let t = Instant::now(); } } }",
        );
        assert_eq!(codes(&found), ["DURABLE_BODY_READS_CLOCK"]);
    }

    #[test]
    fn io_inside_a_record_compute_gives_the_record_code_and_the_context_call_gives_another() {
        let found = scan(
            ImplKind::DurableFunction,
            "{ ctx.record(|| { let a = reqwest::get(u); let b = ctx.now(); perennial::Thing::new() }) }",
        );
        assert_eq!(
            codes(&found),
            [
                "RECORD_FUNCTION_DOES_IO",
                "RECORD_FUNCTION_CALLS_ENGINE",
                "RECORD_FUNCTION_CALLS_ENGINE"
            ]
        );
    }

    #[test]
    fn the_compute_of_a_record_may_give_another_value_in_each_run() {
        for body in [
            "{ ctx.record(|| SystemTime::now()).await; }",
            "{ ctx.record(|| rand::random::<u64>()).await; }",
            "{ ctx.record(|| std::env::var(name)).await; }",
            "{ ctx.record(|| thread::spawn(sum).join()).await; }",
            "{ ctx.record(|| { let mut all = 0; for a in HashSet::from([1, 2]) { all += a; } all }).await; }",
        ] {
            let found = scan(ImplKind::DurableFunction, body);
            assert!(codes(&found).is_empty(), "{body}: {:?}", codes(&found));
        }
        let blocking = scan(
            ImplKind::BlockingDurableFunction,
            "{ ctx.record(|| std::panic::catch_unwind(parse).is_ok()) }",
        );
        assert!(codes(&blocking).is_empty(), "{:?}", codes(&blocking));
    }

    #[test]
    fn a_record_method_of_another_value_is_read_as_the_body() {
        let found = scan(
            ImplKind::DurableFunction,
            "{ histogram.record(Instant::now()); ctx.record(|| 1).await; Instant::now(); }",
        );
        assert_eq!(
            codes(&found),
            ["DURABLE_BODY_READS_CLOCK", "DURABLE_BODY_READS_CLOCK"]
        );
    }

    #[test]
    fn unordered_iteration_is_found_in_the_written_forms_only() {
        let found = scan(
            ImplKind::DurableFunction,
            "{ for a in HashSet::from([1]) {} for b in xs.iter().collect::<HashSet<_>>() {} for c in sorted {} }",
        );
        assert_eq!(
            codes(&found),
            [
                "DURABLE_BODY_UNORDERED_ITERATION",
                "DURABLE_BODY_UNORDERED_ITERATION"
            ]
        );
    }

    #[test]
    fn catch_unwind_is_found_in_a_blocking_body_only() {
        let body = "{ let r = std::panic::catch_unwind(f); }";
        assert_eq!(
            codes(&scan(ImplKind::BlockingDurableFunction, body)),
            ["DURABLE_BODY_SWALLOWS_SUSPEND"]
        );
        assert!(scan(ImplKind::DurableFunction, body).findings.is_empty());
    }

    #[test]
    fn a_patch_written_as_a_constant_or_patch_new_is_a_fact_and_a_computed_one_is_not() {
        let found = scan(
            ImplKind::DurableFunction,
            "{ ctx.patch_applies(NEW_FLOW).await; ctx.patch_applies(Patch::new(\"a\")).await; ctx.patch_applies(chosen).await; ctx.patch_applies(pick(x)).await; }",
        );
        let texts: Vec<String> = found.patches.iter().map(ToString::to_string).collect();
        assert_eq!(texts, ["NEW_FLOW", "Patch :: new (\"a\")"]);
    }

    #[test]
    fn a_step_target_is_a_fact_only_as_the_call_of_a_step_method() {
        let found = scan(
            ImplKind::DurableFunction,
            "{ ctx.run_step(Charge::step_call(i)).await; ctx.start_child(Settle::child_call(i)).await; other.run(Charge::call(i)); let x = Foo::call(1); ctx.run_step(helper::step_call(i)); }",
        );
        let tasks: Vec<String> = found.task_targets.iter().map(ToString::to_string).collect();
        let children: Vec<String> = found
            .child_targets
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(tasks, ["Charge"]);
        assert_eq!(children, ["Settle"]);
        assert_eq!(unnamed(&found, "task").len(), 1);
        assert_eq!(unnamed(&found, "workflow").len(), 0);
    }

    #[test]
    fn a_send_or_a_start_of_the_context_is_a_sent_target_and_no_step_target() {
        let found = scan(
            ImplKind::DurableFunction,
            "{ ctx.send(Notify::call(i)).await; let later = Remind::call(i); ctx.send_keyed(later, key).await; ctx.start(Settle::call(i)).await; ctx.start_keyed(Refund::call(i), key).await; ctx.signal_or_start(Watch::call(i), key, signal).await; tx.send(Other::call(i)); ctx.send(pick(i)).await; }",
        );
        let text = |targets: &[TokenStream]| -> Vec<String> {
            targets.iter().map(ToString::to_string).collect()
        };
        assert_eq!(text(&found.sent_tasks), ["Notify", "Remind"]);
        assert_eq!(
            text(&found.started_workflows),
            ["Settle", "Refund", "Watch"]
        );
        assert_eq!(text(&found.task_targets), Vec::<String>::new());
        assert_eq!(unnamed(&found, "task").len(), 0);
    }

    #[test]
    fn an_inline_step_is_a_task_target_and_an_inline_target() {
        let found = scan(
            ImplKind::DurableFunction,
            "{ ctx.run_step(Charge::step_call(i)).await; ctx.run_inline_step(Quote::inline_call(i)).await; let fee = Fee::inline_call(i); ctx.run_inline_step(fee).await; ctx.run_inline_step_with_end_hooks(Tax::inline_call(i), []).await; ctx.run_inline_step(pick(i)).await; }",
        );
        let text = |targets: &[TokenStream]| -> Vec<String> {
            targets.iter().map(ToString::to_string).collect()
        };
        assert_eq!(text(&found.task_targets), ["Charge", "Quote", "Fee", "Tax"]);
        assert_eq!(text(&found.inline_targets), ["Quote", "Fee", "Tax"]);
        assert_eq!(unnamed(&found, "task").len(), 1);
    }

    #[test]
    fn a_name_bound_to_a_call_names_its_target_and_another_argument_is_an_unresolved_site() {
        let found = scan(
            ImplKind::DurableFunction,
            "{ let first = Charge::step_call(i); let mut second = Settle::child_call(i); ctx.run_step(first).await; ctx.run_child(second).await; ctx.run_step(make()).await; ctx.start_child(pick(i)).await; }",
        );
        let tasks: Vec<String> = found.task_targets.iter().map(ToString::to_string).collect();
        let children: Vec<String> = found
            .child_targets
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(tasks, ["Charge"]);
        assert_eq!(children, ["Settle"]);
        assert_eq!(unnamed(&found, "task").len(), 1);
        assert_eq!(unnamed(&found, "workflow").len(), 1);
    }

    #[test]
    fn a_name_bound_to_a_call_names_its_target_beside_end_hooks_too() {
        let found = scan(
            ImplKind::DurableFunction,
            "{ let first = Charge::step_call(i); let second = Settle::child_call(i); ctx.run_step_with_end_hooks(first, [hook]).await; ctx.start_child_with_end_hooks(second, hooks).await; ctx.run_step_with_end_hooks(pick.call, hooks).await; }",
        );
        let tasks: Vec<String> = found.task_targets.iter().map(ToString::to_string).collect();
        let children: Vec<String> = found
            .child_targets
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(tasks, ["Charge"]);
        assert_eq!(children, ["Settle"]);
        assert_eq!(unnamed(&found, "task").len(), 1);
        assert_eq!(unnamed(&found, "workflow").len(), 0);
    }

    #[test]
    fn a_list_of_calls_names_the_task_of_its_calls() {
        for (body, tasks, unresolved) in [
            (
                "{ let p = ctx.start_steps(vec![Charge::step_call(1), Charge::step_call(2)]).await; }",
                vec!["Charge"],
                0,
            ),
            (
                "{ let p = ctx.start_steps(ids.into_iter().map(Charge::step_call).collect()).await; }",
                vec!["Charge"],
                0,
            ),
            (
                "{ let p = ctx.start_steps(ids.iter().map(|id| steps::Charge::step_call(*id).priority(3)).collect()).await; }",
                vec!["steps :: Charge"],
                0,
            ),
            (
                "{ let p = ctx.start_steps_with_end_hooks(vec![(Charge::step_call(1), vec![hook])]).await; }",
                vec!["Charge"],
                0,
            ),
            ("{ let p = ctx.start_steps(calls).await; }", vec![], 1),
            (
                "{ let calls = vec![Charge::step_call(1)]; let p = ctx.start_steps(calls).await; }",
                vec!["Charge"],
                0,
            ),
            (
                "{ let calls: Vec<StepCall<i64, i64, Never>> = ids.iter().map(Charge::step_call).collect(); ctx.start_steps(calls).await; }",
                vec!["Charge"],
                0,
            ),
            (
                "{ let mut calls = Vec::new(); for id in ids { calls.push(Charge::step_call(id)); } ctx.start_steps(calls).await; }",
                vec!["Charge"],
                0,
            ),
            (
                "{ let late = Charge::step_call(9); let mut calls = vec![]; calls.push(late); ctx.start_steps(calls).await; }",
                vec!["Charge"],
                0,
            ),
            (
                "{ let calls = if b { vec![Charge::step_call(1)] } else { vec![Refund::step_call(1)] }; ctx.start_steps(calls).await; }",
                vec!["Refund", "Charge"],
                0,
            ),
            (
                "{ let calls = vec![Charge::step_call(1)]; match k { K::A => ctx.start_steps(calls).await, K::B => ctx.start_steps(calls).await } }",
                vec!["Charge", "Charge"],
                0,
            ),
        ] {
            let (found, children, sites) = targets(body);
            assert_eq!(found, tasks, "{body}");
            assert_eq!((children.len(), sites), (0, unresolved), "{body}");
        }
    }

    #[test]
    fn a_name_that_can_hold_a_list_of_another_task_is_an_unresolved_site() {
        for body in [
            "{ let calls = Vec::new(); ctx.start_steps(calls).await; }",
            "{ let calls = pick(i); ctx.start_steps(calls).await; }",
            "{ let calls = vec![Charge::step_call(1)]; let calls = pick(i); ctx.start_steps(calls).await; }",
            "{ let mut calls = vec![Charge::step_call(1)]; calls = pick(i); ctx.start_steps(calls).await; }",
            "{ let mut calls = vec![Charge::step_call(1)]; calls.push(pick(i)); ctx.start_steps(calls).await; }",
            "{ let calls = vec![Charge::step_call(1)]; for calls in batches { ctx.start_steps(calls).await; } }",
        ] {
            let (tasks, children, unresolved) = targets(body);
            assert!(tasks.is_empty() && children.is_empty(), "{body}: {tasks:?}");
            assert_eq!(unresolved, 1, "{body}");
        }
    }

    #[test]
    fn a_run_that_a_call_observes_is_named_by_its_definition_or_is_an_unnamed_site() {
        for (body, sites) in [
            ("{ let end = ctx.wait(ChangeOf::end(&run), DAY).await; }", 1),
            (
                "{ let seen = ctx.wait(perennial::ChangeOf::published(&run, PRICE), DAY).await; }",
                1,
            ),
            (
                "{ let state = ctx.state(&run).await?; let price = ctx.published(&run, PRICE).await?; }",
                2,
            ),
            (
                "{ let ran = ctx.run_step(Charge::step_call(i)).await?; ctx.publish(PRICE, 1).await?; other.state(); }",
                0,
            ),
        ] {
            let found = scan(ImplKind::DurableFunction, body);
            assert_eq!(found.unnamed_observing_sites, sites, "{body}");
            assert!(found.observed_definitions.is_empty(), "{body}");
        }
        let named = scan(
            ImplKind::DurableFunction,
            "{ let state = ctx.state(&Charge::ref_of(id)).await?; ctx.published(&jobs::Quote::ref_of(id), PRICE).await?; \
             let end = ctx.wait(perennial::ChangeOf::end(&Billing::ref_of(id)), DAY).await; }",
        );
        let types: Vec<String> = named
            .observed_definitions
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(types, ["Charge", "jobs :: Quote", "Billing"]);
        assert_eq!(named.unnamed_observing_sites, 0);
    }

    #[test]
    fn a_turbofish_in_a_call_path_keeps_the_type_path() {
        fn normalized(path: &str) -> String {
            TokenStream::from_str(path)
                .expect("the path parses")
                .to_string()
        }
        for (body, expected, unresolved) in [
            ("{ ctx.run_step(X::step_call::<>(v)).await; }", vec!["X"], 0),
            (
                "{ ctx.run_step(a::X::<u32>::step_call::<String>(v)).await; }",
                vec!["a::X::<u32>"],
                0,
            ),
            (
                "{ ctx.run_step(X::<fn(u8) -> String>::step_call(v)).await; }",
                vec!["X::<fn(u8) -> String>"],
                0,
            ),
            (
                "{ ctx.run_step(::a::X::step_call::<T>(v)).await; }",
                vec!["::a::X"],
                0,
            ),
            (
                "{ ctx.start_steps(vec![X::step_call::<>(v)]).await; }",
                vec!["X"],
                0,
            ),
            (
                "{ ctx.start_steps(vec![a::X::<u32>::step_call::<String>(v), ::a::Y::step_call::<T>(v)]).await; }",
                vec!["a::X::<u32>", "::a::Y"],
                0,
            ),
            (
                "{ ctx.start_steps(ids.into_iter().map(X::step_call::<>).collect()).await; }",
                vec!["X"],
                0,
            ),
            ("{ ctx.run_step(step_call::<>(v)).await; }", vec![], 1),
        ] {
            let (found, children, sites) = targets(body);
            let wanted: Vec<String> = expected.into_iter().map(normalized).collect();
            assert_eq!(found, wanted, "{body}");
            assert_eq!((children.len(), sites), (0, unresolved), "{body}");
        }
        let observed = scan(
            ImplKind::DurableFunction,
            "{ let state = ctx.state(&X::ref_of::<>(id)).await?; \
             ctx.published(&a::X::<u32>::ref_of::<String>(id), PRICE).await?; \
             let end = ctx.wait(ChangeOf::end(&::a::X::ref_of::<T>(id)), DAY).await; }",
        );
        let types: Vec<String> = observed
            .observed_definitions
            .iter()
            .map(ToString::to_string)
            .collect();
        let wanted: Vec<String> = ["X", "a::X::<u32>", "::a::X"]
            .into_iter()
            .map(normalized)
            .collect();
        assert_eq!(types, wanted);
        assert_eq!(observed.unnamed_observing_sites, 0);
    }

    #[test]
    fn a_wait_first_reads_its_members_and_its_arms_as_code_of_the_body() {
        let found = scan(
            ImplKind::DurableFunction,
            "{ let paid = Charge::step_call(input); \
             let first = perennial::wait_first!(ctx, until = DAY, unfinished = Unfinished::Stop, { \
                 ended = ChangeOf::end(&Billing::ref_of(id)) => { ctx.run_step(paid).await? }, \
                 other = ChangeOf::end(&run) => { let at = Utc::now(); ctx.run_step(paid).await? }, \
                 timeout(reached) => ctx.run_child(Refund::child_call(input)).await?, \
             }); }",
        );
        let text = |types: &[TokenStream]| -> Vec<String> {
            types.iter().map(ToString::to_string).collect()
        };
        assert_eq!(text(&found.observed_definitions), ["Billing"]);
        assert_eq!(found.unnamed_observing_sites, 1);
        assert_eq!(text(&found.task_targets), ["Charge", "Charge"]);
        assert_eq!(text(&found.child_targets), ["Refund"]);
        assert_eq!(codes(&found), ["DURABLE_BODY_READS_CLOCK"]);
        assert!(found.unnamed_calls.is_empty() && found.passed_on.is_empty());
    }

    #[test]
    fn the_name_of_a_member_is_no_assignment_and_holds_no_call_in_its_arm() {
        let found = scan(
            ImplKind::DurableFunction,
            "{ let charge = Charge::step_call(input); ctx.run_step(charge).await?; \
             wait_first!(ctx, until = DAY, { charge = step => {}, other = two => {}, timeout => {} }); }",
        );
        assert_eq!(found.task_targets.len(), 1);
        assert!(found.unnamed_calls.is_empty());
        let in_the_arm = scan(
            ImplKind::DurableFunction,
            "{ let charge = Charge::step_call(input); \
             wait_first!(ctx, until = DAY, { charge = step => { ctx.run_step(charge).await? }, other = two => {}, timeout => {} }); }",
        );
        assert!(in_the_arm.task_targets.is_empty());
        assert_eq!(unnamed(&in_the_arm, "task"), ["run_step"]);
    }

    #[test]
    fn a_wait_first_of_another_context_passes_the_context_on_and_one_in_a_record_is_found() {
        let helper = scan(
            ImplKind::DurableFunction,
            "{ wait_first!(own(ctx), until = DAY, { a = one => {}, b = two => {}, timeout => {} }); }",
        );
        assert_eq!(helper.passed_on.len(), 1);
        let in_record = scan(
            ImplKind::BlockingDurableFunction,
            "{ ctx.record(|| blocking::wait_first!(ctx, until = DAY, { a = one => 1, b = two => 2, timeout => 3 })); }",
        );
        assert_eq!(codes(&in_record), ["RECORD_FUNCTION_CALLS_ENGINE"]);
    }

    #[test]
    fn a_borrowed_context_of_a_wait_first_is_the_context_itself() {
        for context in ["ctx", "&ctx", "&mut ctx"] {
            let body = format!(
                "{{ wait_first!({context}, until = DAY, {{ a = one => {{}}, b = two => {{}}, timeout => {{}} }}); }}"
            );
            let found = scan(ImplKind::DurableFunction, &body);
            assert!(found.passed_on.is_empty(), "{body}");
            let record = format!(
                "{{ ctx.record(|| wait_first!({context}, until = DAY, {{ a = one => 1, b = two => 2, timeout => 3 }})); }}"
            );
            let in_record = scan(ImplKind::DurableFunction, &record);
            assert_eq!(
                codes(&in_record),
                ["RECORD_FUNCTION_CALLS_ENGINE"],
                "{record}"
            );
        }
    }

    /// The task targets, the child targets and the count of the unresolved sites of a durable body.
    fn targets(body: &str) -> (Vec<String>, Vec<String>, usize) {
        let found = scan(ImplKind::DurableFunction, body);
        let text = |targets: &[TokenStream]| -> Vec<String> {
            targets.iter().map(ToString::to_string).collect()
        };
        (
            text(&found.task_targets),
            text(&found.child_targets),
            found.unnamed_calls.len(),
        )
    }

    #[test]
    fn a_name_that_can_hold_another_call_is_an_unresolved_site() {
        for body in [
            "{ let call = Charge::step_call(i); let call = pick(i); ctx.run_step(call).await; }",
            "{ let call = Charge::step_call(i); let (call, rest) = pair; ctx.run_step(call).await; }",
            "{ let call = Charge::step_call(i); let call: AnyCall = pick(i); ctx.run_step(call).await; }",
            "{ let mut call = Charge::step_call(i); if b { call = Refund::step_call(i); } ctx.run_step(call).await; }",
            "{ let mut call = Charge::step_call(i); loop { ctx.run_step(call).await; call = Refund::step_call(i); } }",
            "{ let call = Charge::step_call(i); for call in calls { ctx.run_step(call).await; } }",
            "{ let call = Charge::step_call(i); for (call, at) in calls { ctx.run_step(call).await; } }",
            "{ let call = Charge::step_call(i); if let Some(call) = next { ctx.run_step(call).await; } }",
            "{ let call = Charge::step_call(i); match next { Some(call) => ctx.run_step(call).await, None => none } }",
            "{ let call = Charge::step_call(i); match next { Next { call, .. } => ctx.run_step(call).await } }",
            "{ let call = Charge::step_call(i); pick(|call| ctx.run_step(call)).await; }",
        ] {
            let (tasks, children, unresolved) = targets(body);
            assert!(tasks.is_empty() && children.is_empty(), "{body}: {tasks:?}");
            assert_eq!(unresolved, 1, "{body}");
        }
    }

    #[test]
    fn a_name_that_is_bound_again_to_a_call_names_the_call_that_it_holds_at_the_step() {
        let (tasks, _children, unresolved) = targets(
            "{ let call = Charge::step_call(i); ctx.run_step(call).await; let call = Refund::step_call(i); ctx.run_step(call).await; }",
        );
        assert_eq!(tasks, ["Charge", "Refund"]);
        assert_eq!(unresolved, 0);
        let (tasks, _children, unresolved) = targets(
            "{ let call = Charge::step_call(i); if b { let call = Refund::step_call(i); ctx.run_step(call).await; } ctx.run_step(call).await; }",
        );
        assert_eq!(tasks, ["Refund", "Charge"]);
        assert_eq!(unresolved, 0);
        let (tasks, _children, unresolved) = targets(
            "{ let call = Charge::step_call(i); match kind { Kind::A => ctx.run_step(call).await, Kind::B => ctx.start_step(call).await } }",
        );
        assert_eq!(tasks, ["Charge", "Charge"]);
        assert_eq!(unresolved, 0);
    }

    #[test]
    fn the_options_of_a_call_keep_its_target() {
        let (tasks, children, unresolved) = targets(
            "{ let call = Charge::step_call(i).priority(3); let call = call.start_by(d); ctx.run_step(call).await; let mut child = Settle::child_call(i); if b { child = child.deadline(d); } ctx.run_child(child.priority(3)).await; let other = child; }",
        );
        assert_eq!(tasks, ["Charge"]);
        assert_eq!(children, ["Settle"]);
        assert_eq!(unresolved, 0);
    }

    #[test]
    fn the_definitions_of_among_are_the_targets_of_its_call() {
        let (tasks, children, unresolved) = targets(
            "{ ctx.run_step(pick(i).priority(3).among([Road::definition(), sea::Sea::definition()])).await; ctx.run_inline_step(quote(i).among([Quote::definition(),])).await; ctx.start_child(flow.among([Settle::definition()]), end).await; ctx.start_steps(items.map(|i| pick(i).among([Air::definition()])).collect()).await; }",
        );
        assert_eq!(tasks, ["Road", "sea :: Sea", "Quote", "Air"]);
        assert_eq!(children, ["Settle"]);
        assert_eq!(unresolved, 0);
        let node = scan(
            ImplKind::Graph,
            "{ ctx.task_after(\"a\", pick(i).among([Road::definition()]), join); }",
        );
        assert_eq!(node.task_targets.len(), 1);
        assert!(node.unnamed_calls.is_empty());
    }

    #[test]
    fn an_among_that_is_no_written_list_of_definitions_leaves_the_call_unnamed() {
        for among in [
            "CARRIERS",
            "carriers()",
            "[]",
            "[road]",
            "[Road::definition(), sea]",
        ] {
            let (tasks, _children, unresolved) = targets(&format!(
                "{{ ctx.run_step(pick(i).among({among})).await; }}"
            ));
            assert_eq!(tasks, Vec::<String>::new(), "{among}");
            assert_eq!(unresolved, 1, "{among}");
        }
    }

    #[test]
    fn a_context_that_is_not_the_object_of_a_method_is_passed_on() {
        let only_methods = scan(
            ImplKind::DurableFunction,
            "{ ctx.sleep(d).await; ctx.now().await; }",
        );
        assert!(only_methods.passed_on.is_empty());
        let passed = scan(ImplKind::DurableFunction, "{ helper(&ctx).await; }");
        assert_eq!(passed.passed_on.len(), 1);
    }

    #[test]
    fn a_node_target_is_the_call_in_the_second_argument_of_a_builder_method() {
        let found = scan(
            ImplKind::Graph,
            "{ let a = ctx.task(\"a\", Fetch::node_call(i)); let sum = Total::node_call(i); let b = if x { ctx.task(format!(\"b{}\", 1), sum) } else { ctx.task_after(\"b\", sum, AllOf::new()) }; ctx.child_after_with_end_hooks(\"c\", Settle::child_call(i).priority(3), join, hooks); ctx.sleep(\"d\", pick(i)); other.task(\"e\", pick(i)); }",
        );
        let text = |targets: &[TokenStream]| -> Vec<String> {
            targets.iter().map(ToString::to_string).collect()
        };
        assert_eq!(text(&found.task_targets), ["Fetch", "Total", "Total"]);
        assert_eq!(text(&found.child_targets), ["Settle"]);
        assert!(found.unnamed_calls.is_empty(), "{:?}", found.unnamed_calls);
        assert!(found.passed_on.is_empty());
    }

    #[test]
    fn a_node_call_with_another_argument_is_an_unnamed_call_of_its_kind() {
        let found = scan(
            ImplKind::Graph,
            "{ ctx.task(\"a\", pick(i)); ctx.child(\"b\", held.call, i); ctx.task_after(id); }",
        );
        assert!(found.task_targets.is_empty() && found.child_targets.is_empty());
        assert_eq!(unnamed(&found, "task"), ["task", "task_after"]);
        assert_eq!(unnamed(&found, "workflow"), ["child"]);
    }

    #[test]
    fn a_node_method_name_on_the_context_of_a_durable_body_names_no_target() {
        let found = scan(ImplKind::DurableFunction, "{ ctx.task(\"a\", pick(i)); }");
        assert!(found.unnamed_calls.is_empty());
    }

    #[test]
    fn a_new_segment_target_is_a_fact() {
        let found = scan(
            ImplKind::DurableFunction,
            "{ ctx.new_segment::<Next<A>>(input) }",
        );
        let texts: Vec<String> = found
            .segment_targets
            .iter()
            .map(|segment| segment.target.to_string())
            .collect();
        assert_eq!(texts, ["Next < A >"]);
    }

    fn expanded(source: &str) -> String {
        let tokens = TokenStream::from_str(source).expect("the impl parses");
        expand(&TokenStream::new(), tokens).to_string()
    }

    #[test]
    fn a_new_segment_of_self_names_the_type_of_the_impl_after_the_impl() {
        for (target, written) in [("Self", "Pay"), ("Next<(Self, A)>", "Next<(Pay,A)>")] {
            let text = expanded(&format!(
                "impl DurableFunction for Pay {{ const NAME: &'static str = \"pay\"; async fn run(ctx: WorkflowContext, value: In) -> Out {{ ctx.new_segment::<{target}>(value) }} }}",
            ));
            let (_the_impl, after) = text
                .split_once("assert_same_workflow")
                .expect("the assertion");
            let after: String = after.split_whitespace().collect();
            assert!(
                after.contains(&format!("<{written}as::perennial::")),
                "{after}"
            );
            assert!(!after.contains("Self"), "{after}");
        }
    }

    #[test]
    fn the_body_function_of_each_form_is_denied_unused_must_use() {
        let attribute = "# [deny (unused_must_use)]";
        let durable = expanded(
            "impl DurableFunction for Pay { const NAME: &'static str = \"pay\"; async fn run(ctx: WorkflowContext, value: In) -> Out { ctx.run_step(Charge::step_call(value)).await; } }",
        );
        assert!(
            durable.contains(&format!("{attribute} async fn run")),
            "{durable}"
        );
        let blocking = expanded(
            "impl BlockingDurableFunction for Pay { const NAME: &'static str = \"pay\"; pub fn run(ctx: WorkflowContext, value: In) -> Out { } }",
        );
        assert!(
            blocking.contains(&format!("{attribute} pub fn run")),
            "{blocking}"
        );
        let graph = expanded(
            "impl Graph for Plan { const NAME: &'static str = \"plan\"; fn build(g: Builder) -> Out { } }",
        );
        assert!(graph.contains(&format!("{attribute} fn build")), "{graph}");
    }

    #[test]
    fn the_attribute_stands_before_the_body_function_and_after_the_item_before_it() {
        let text = expanded(
            "impl DurableFunction for Pay { fn spec() -> S { S::new() } #[doc = \"the body\"] async fn run(ctx: WorkflowContext, value: In) -> Out { } }",
        );
        assert!(
            text.contains("} # [deny (unused_must_use)] # [doc = \"the body\"] async fn run"),
            "{text}"
        );
        assert_eq!(text.matches("deny (unused_must_use)").count(), 1, "{text}");
    }

    #[test]
    fn only_the_body_function_is_denied() {
        let text = expanded(
            "impl DurableFunction for Pay { const NAME: &'static str = \"pay\"; fn spec() -> S { S::new() } async fn run(ctx: WorkflowContext, value: In) -> Out { } }",
        );
        let at_spec = text.find("fn spec").expect("spec is kept");
        let at_deny = text
            .find("deny (unused_must_use)")
            .expect("the attribute is written");
        assert!(at_spec < at_deny, "{text}");
    }

    fn head_tokens(source: &str) -> Vec<TokenTree> {
        TokenStream::from_str(source)
            .expect("the head parses")
            .into_iter()
            .collect()
    }

    #[test]
    fn a_higher_ranked_bound_in_impl_generics_does_not_shadow_the_impl_for() {
        let text = expanded(
            "impl<F: for<'a> Fn(&'a u8) -> u8> DurableFunction for W<F> { const NAME: &'static str = \"w\"; async fn run(ctx: WorkflowContext, value: In) -> Out { } }",
        );
        assert!(
            text.contains("# [deny (unused_must_use)] async fn run"),
            "{text}"
        );
        assert!(
            text.contains("# [doc (hidden)] const BODY_FACTS : :: perennial :: BodyFacts = "),
            "{text}"
        );
        assert!(!text.contains("compile_error"), "{text}");

        let (kind, self_type) = read_head(&head_tokens(
            "impl<F: for<'a> Fn(&'a u8) -> u8> DurableFunction for W<F> where F: Send",
        ))
        .expect("the head reads");
        assert_eq!(kind, ImplKind::DurableFunction);
        assert!(self_type.is_none());
    }

    #[test]
    fn nested_generics_and_qualified_trait_path_are_read_in_impl_head() {
        let text = expanded(
            "impl<T: Trait<Item = Vec<u8>>> DurableFunction for W<T> { const NAME: &'static str = \"w\"; async fn run(ctx: WorkflowContext, value: In) -> Out { } }",
        );
        assert!(
            text.contains("# [deny (unused_must_use)] async fn run"),
            "{text}"
        );
        assert!(!text.contains("compile_error"), "{text}");

        let (kind, self_type) = read_head(&head_tokens(
            "impl<T: Trait<Item = Vec<u8>>> crate::DurableFunction for W<T>",
        ))
        .expect("the head reads");
        assert_eq!(kind, ImplKind::DurableFunction);
        assert!(self_type.is_none());

        assert!(read_head(&head_tokens("impl<T: DurableFunction> OtherTrait for W<T>")).is_none());
    }

    #[test]
    fn a_for_before_impl_is_refused_without_panicking() {
        assert!(read_head(&head_tokens("for impl DurableFunction")).is_none());
        let text = expanded(
            "for impl DurableFunction { async fn run(ctx: WorkflowContext, value: In) -> Out { } }",
        );
        assert!(text.contains("goes on `impl DurableFunction`"), "{text}");
    }

    #[test]
    fn a_body_nested_deeper_than_the_bound_ends_the_scan_with_the_bound_reached() {
        let body = format!(
            "{}{}",
            "{".repeat(NESTING_BOUND + 2),
            "}".repeat(NESTING_BOUND + 2)
        );
        let tokens = TokenStream::from_str(&body).expect("parses");
        let scan = scan_body(tokens, ImplKind::DurableFunction, None);
        assert_eq!(scan.end, ScanEnd::NestingBoundReached);
    }

    #[test]
    fn a_body_nested_to_the_bound_is_read_to_its_end() {
        let body = format!("{}{}", "{".repeat(NESTING_BOUND), "}".repeat(NESTING_BOUND));
        let tokens = TokenStream::from_str(&body).expect("parses");
        let scan = scan_body(tokens, ImplKind::DurableFunction, None);
        assert_eq!(scan.end, ScanEnd::Finished);
    }

    #[test]
    fn the_facts_read_before_the_bound_are_kept() {
        let body = format!(
            "Instant::now(); {}{}",
            "{".repeat(NESTING_BOUND + 2),
            "}".repeat(NESTING_BOUND + 2)
        );
        let tokens = TokenStream::from_str(&body).expect("parses");
        let scan = scan_body(tokens, ImplKind::DurableFunction, None);
        assert_eq!(scan.end, ScanEnd::NestingBoundReached);
        assert_eq!(codes(&scan), ["DURABLE_BODY_READS_CLOCK"]);
    }
}

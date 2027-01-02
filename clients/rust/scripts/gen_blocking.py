"""Writes perennial/src/blocking_forms.rs from the async surfaces of client.rs and context.rs.

The blocking forms have the same calls, names and outcomes as the async forms; a call blocks until its answer. The
generator copies each async impl block, drops `async`, keeps every signature, and writes the body: each blocking call
runs its async call on the runtime of its type (`self.runtime.run("<Surface>::<name>", self.inner.<name>(<arguments>))`): for
the context of a durable body and for an attempt the runtime that runs the body, else the shared runtime. A blocking
transaction has no async twin that lives as long as it does: it makes one for each call (`next_call`). No blocking body is
written by hand. A synchronous method that builds or lends a blocking type has a body template in `TEMPLATES`; a
synchronous method that returns a plain value delegates as it is.

Run it after an edit of an async surface: python3 -I scripts/gen_blocking.py [--check] (from clients/rust).
"""

import pathlib
import re
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))  # `python3 -I` does not put the script folder on the path
from rustfmt_text import formatted  # noqa: E402

SOURCE = pathlib.Path(__file__).resolve().parent.parent / "perennial" / "src"
CHECK = "--check" in sys.argv

# (source file, impl header as written in the source) of the surfaces that have a blocking twin.
SURFACES = [
    ("client.rs", "impl<'c, C: TransactionConnection> CallerTransaction<'c, C> {"),
    ("client.rs", "impl<'t, C: TransactionConnection> CallsNow<'t, C> {"),
    ("client.rs", "impl<'t, C: TransactionConnection> CallsAfterCommit<'t, C> {"),
    ("client.rs", "impl<'c, C: CallerConnection> OutboxTransaction<'c, C> {"),
    ("client.rs", "impl<'t, C: CallerConnection> OutboxCallsAfterCommit<'t, C> {"),
    ("client.rs", "impl Schedules {"),
    ("client.rs", "impl Queues {"),
    ("client.rs", "impl Tasks {"),
    ("client.rs", "impl Limits {"),
    ("client.rs", "impl Feed {"),
    ("client.rs", "impl Ops {"),
    ("client.rs", "impl Client {"),
    ("context.rs", "impl OutputWriter {"),
    ("context.rs", "impl NoWaitApp {"),
    ("context.rs", "impl Attempt {"),
    ("context.rs", "impl WorkflowContext {"),
    ("context.rs", "impl UnfinishedWait<'_> {"),
]

HEADER = '''//! The blocking forms: the blocking client and its sub-surfaces, the blocking caller transactions, and the contexts
//! of blocking bodies ([`BlockingTask`](crate::BlockingTask), [`BlockingDurableFunction`](crate::BlockingDurableFunction),
//! [`BlockingDatabaseStepTask`](crate::BlockingDatabaseStepTask)).
//!
//! Each blocking type has the same calls, names and outcomes as its async form; a call blocks until its answer. A
//! blocking type holds its async twin (`inner`) and runs each async call on its [`BlockingRuntime`]; a blocking
//! transaction makes its async twin for each call. Written by `scripts/gen_blocking.py` from the async surfaces; do
//! not edit.

use std::future::Future;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use crate::durable_calls::StartCallRunTypes;
use crate::sets::*;
use crate::*;

/// The runtime that runs the async call of each blocking call: for the context of a durable body and for an attempt, the
/// runtime that runs the body ([`BlockingRuntime::of_body`]), and one shared runtime for every other blocking type of the
/// process ([`BlockingRuntime::shared`]).
#[derive(Debug, Clone)]
pub(crate) struct BlockingRuntime {
    runtime: tokio::runtime::Handle,
}

impl BlockingRuntime {
    /// The shared runtime. A runtime that cannot start is a defect of the process (no thread, no memory).
    pub(crate) fn shared() -> BlockingRuntime {
        static SHARED: OnceLock<Result<tokio::runtime::Runtime, String>> = OnceLock::new();
        let built = SHARED.get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .thread_name("perennial-blocking")
                .build()
                .map_err(|cause| cause.to_string())
        });
        match built {
            Ok(runtime) => BlockingRuntime { runtime: runtime.handle().clone() },
            Err(cause) => std::panic::panic_any(PerennialDefect {
                subject: "blocking runtime".to_owned(),
                cause: cause.clone(),
            }),
        }
    }

    /// The runtime `of_process`, which runs the calling body and drives the database connections and the link of its
    /// process. A context call spawns its work on the runtime that it is made on, and each statement of that work goes to
    /// the task that drives its connection. On one runtime both are tasks of the same threads; on the shared runtime each
    /// statement and its answer would pass from the threads of one runtime to the threads of the other.
    pub(crate) fn of_body(of_process: tokio::runtime::Handle) -> BlockingRuntime {
        BlockingRuntime { runtime: of_process }
    }

    /// Runs `future` to its end on the calling thread. `call` names the blocking call (`Ops::database_time`).
    ///
    /// Defect: a call from a thread that a runtime drives (an async task, or the thread that blocks on a runtime's own
    /// future) is a defect of the caller. It panics with a [`PerennialDefect`] whose subject is `blocking <call>` and
    /// whose cause says to call the async form. A blocking body runs on a thread of the blocking pool, which no
    /// runtime drives as a task thread, so it is allowed.
    pub(crate) fn run<F: Future>(&self, call: &'static str, future: F) -> F::Output {
        fn defect_inside_runtime(call: &str) -> ! {
            std::panic::panic_any(PerennialDefect {
                subject: format!("blocking {call}"),
                cause: "a blocking call ran on a thread that an async runtime drives; call the async form of the call, \\
                        or call it from a thread that no async runtime drives"
                    .to_owned(),
            })
        }
        // The runtime refuses `block_on` on a thread that another runtime drives, by a panic before it polls the
        // future. A panic of the future itself is not that refusal: the flag tells the two apart.
        let started = std::sync::atomic::AtomicBool::new(false);
        let guarded = async {
            started.store(true, std::sync::atomic::Ordering::Release);
            future.await
        };
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.runtime.block_on(guarded))) {
            Ok(output) => output,
            Err(payload) => match started.load(std::sync::atomic::Ordering::Acquire) {
                true => std::panic::resume_unwind(payload),
                false => defect_inside_runtime(call),
            },
        }
    }
}

/// The caller's own blocking driver connection, in an open transaction. Parameters use PostgreSQL `$1, $2, ...`.
///
/// The server reads each parameter text by the type that the statement gives it. It refuses a text that does not fit the
/// type with its SQLSTATE (`22P02` for a text that is no number), and the transaction is then aborted: it can only roll back. The
/// adapter for `sqlx` reads the text before it sends the statement: its failure is [`crate::DriverFailureCause::DriverFailed`],
/// and the transaction goes on. A call of Perennial on the connection that meets such a failure answers
/// `CALLER_DRIVER_FAILED`, and the transaction can only roll back.
pub trait CallerConnection: Send {
    /// Executes a statement and answers the number of rows affected.
    fn execute(&mut self, statement: &str, params: &[&str]) -> Result<u64, CallerStatementError>;
    /// Runs a query and answers rows of column text values (`None` for SQL NULL).
    fn query(&mut self, statement: &str, params: &[&str]) -> Result<Vec<Vec<Option<String>>>, CallerStatementError>;
}

/// The connection of a blocking [`CallerTransaction`]: the connection of a driver ([`CallerConnection`]), or the
/// [`StepConnection`] of a database step. Sealed: an application implements `CallerConnection` for its driver.
pub trait TransactionConnection: transaction_connection::Sealed + Send {}

impl<C: CallerConnection> TransactionConnection for C {}
impl TransactionConnection for StepConnection {}

mod transaction_connection {
    use super::{CallerConnection, StepConnection};

    pub trait Sealed {
        /// The driver connection. `None`: the calls run on the transaction of a database step.
        fn driver(&mut self) -> Option<&mut dyn CallerConnection>;
    }

    impl<C: CallerConnection> Sealed for C {
        fn driver(&mut self) -> Option<&mut dyn CallerConnection> {
            Some(self)
        }
    }

    impl Sealed for StepConnection {
        fn driver(&mut self) -> Option<&mut dyn CallerConnection> {
            None
        }
    }
}

/// The async connection that a blocking connection becomes inside a blocking caller transaction: each statement runs
/// on the calling thread, outside the runtime that drives the call, so that a driver may block on a runtime of its own.
#[derive(Debug)]
pub(crate) struct ConnectionAdapter<'c, C: TransactionConnection> {
    connection: &'c mut C,
}

impl<C: TransactionConnection> ConnectionAdapter<'_, C> {
    fn driver(&mut self) -> &mut dyn CallerConnection {
        match self.connection.driver() {
            Some(driver) => driver,
            None => crate::link::defect(
                "caller transaction".to_owned(),
                "a call of a database step ran on a driver connection".to_owned(),
            ),
        }
    }
}

impl<C: TransactionConnection> crate::CallerConnection for ConnectionAdapter<'_, C> {
    async fn execute(&mut self, statement: &str, params: &[&str]) -> Result<u64, CallerStatementError> {
        tokio::task::block_in_place(|| self.driver().execute(statement, params))
    }
    async fn query(&mut self, statement: &str, params: &[&str]) -> Result<Vec<Vec<Option<String>>>, CallerStatementError> {
        tokio::task::block_in_place(|| self.driver().query(statement, params))
    }
}

/// The connection of a blocking database step body: its statements and its caller-transaction calls run in the
/// transaction of the step, as [`crate::StepConnection`].
#[derive(Debug)]
pub struct StepConnection {
    inner: crate::StepConnection,
    runtime: BlockingRuntime,
}

impl StepConnection {
    /// Runs one statement and answers its rows and the row count of its command.
    pub fn execute(&mut self, statement: &str, params: &[SqlValue]) -> Result<StatementAnswer, DatabaseStatementFailed> {
        self.runtime.run("StepConnection::execute", self.inner.execute(statement, params))
    }
}

/// The caller's own transaction on the Perennial database (blocking), as [`crate::CallerTransaction`]: `now()` writes a call
/// in the transaction, `after_commit()` holds it. No `Drop`.
pub struct CallerTransaction<'c, C: TransactionConnection = StepConnection> {
    connection: ConnectionAdapter<'c, C>,
    route: crate::client::TransactionRoute,
    runtime: BlockingRuntime,
}

/// `tx.now()` (blocking): the calls that are written in the transaction, as [`crate::CallsNow`].
pub struct CallsNow<'t, C: TransactionConnection = StepConnection> {
    connection: ConnectionAdapter<'t, C>,
    route: crate::client::TransactionRoute,
    runtime: BlockingRuntime,
}

impl<'t, C: TransactionConnection> CallsNow<'t, C> {
    /// The runtime and the async transaction of the next call.
    fn next_call(&mut self) -> (&BlockingRuntime, crate::CallerTransaction<'_, ConnectionAdapter<'t, C>>) {
        let inner = crate::CallerTransaction::over(&mut self.connection, self.route.clone());
        (&self.runtime, inner)
    }
}

/// `tx.after_commit()` (blocking): the held calls, as [`crate::CallsAfterCommit`].
pub struct CallsAfterCommit<'t, C: TransactionConnection = StepConnection> {
    connection: ConnectionAdapter<'t, C>,
    route: crate::client::TransactionRoute,
    runtime: BlockingRuntime,
}

impl<'t, C: TransactionConnection> CallsAfterCommit<'t, C> {
    /// The runtime and the async transaction of the next call.
    fn next_call(&mut self) -> (&BlockingRuntime, crate::CallerTransaction<'_, ConnectionAdapter<'t, C>>) {
        let inner = crate::CallerTransaction::over(&mut self.connection, self.route.clone());
        (&self.runtime, inner)
    }
}

impl StepConnection {
    /// The connection that serves its statements and caller calls through `requests`.
    pub(crate) fn of_requests(requests: crate::step_connection::StepRequests) -> StepConnection {
        StepConnection { inner: crate::StepConnection::of_requests(requests), runtime: BlockingRuntime::shared() }
    }
}

impl<'c> CallerTransaction<'c, StepConnection> {
    /// The transaction of a blocking database step body: its calls run on the transaction of the step, which commits
    /// or rolls back with the step. `connection` is the connection of the step.
    pub(crate) fn of_step(
        specs: std::sync::Arc<crate::registry::CallSpecs>,
        connection: &'c mut StepConnection,
    ) -> CallerTransaction<'c, StepConnection> {
        let requests = connection.inner.requests().clone();
        CallerTransaction {
            connection: ConnectionAdapter { connection },
            route: crate::client::TransactionRoute::Step { specs, requests },
            runtime: BlockingRuntime::shared(),
        }
    }
}

/// The caller's own transaction on a separate app database (blocking), as [`crate::OutboxTransaction`]: it has only
/// `after_commit()`.
pub struct OutboxTransaction<'c, C: CallerConnection> {
    connection: ConnectionAdapter<'c, C>,
    shared: Arc<crate::client_shared::ClientShared>,
    app_database: String,
    runtime: BlockingRuntime,
}

/// `tx.after_commit()` of a transaction on an app database (blocking), as [`crate::OutboxCallsAfterCommit`].
pub struct OutboxCallsAfterCommit<'t, C: CallerConnection> {
    connection: ConnectionAdapter<'t, C>,
    shared: Arc<crate::client_shared::ClientShared>,
    app_database: String,
    runtime: BlockingRuntime,
}

impl<'t, C: CallerConnection> OutboxCallsAfterCommit<'t, C> {
    /// The runtime and the async transaction of the next call.
    fn next_call(&mut self) -> (&BlockingRuntime, crate::OutboxTransaction<'_, ConnectionAdapter<'t, C>>) {
        let inner = crate::OutboxTransaction::over(
            &mut self.connection,
            Arc::clone(&self.shared),
            self.app_database.clone(),
        );
        (&self.runtime, inner)
    }
}

/// Schedules at run time (blocking).
#[derive(Debug)]
pub struct Schedules {
    inner: crate::Schedules,
    runtime: BlockingRuntime,
}

/// Queues at run time (blocking).
#[derive(Debug)]
pub struct Queues {
    inner: crate::Queues,
    runtime: BlockingRuntime,
}

/// Where the attempts of a task run (blocking).
#[derive(Debug)]
pub struct Tasks {
    inner: crate::Tasks,
    runtime: BlockingRuntime,
}

/// Run limits at run time (blocking).
#[derive(Debug)]
pub struct Limits {
    inner: crate::Limits,
    runtime: BlockingRuntime,
}

/// The event feed (blocking).
#[derive(Debug)]
pub struct Feed {
    inner: crate::Feed,
    runtime: BlockingRuntime,
}

/// Operator, monitoring and deploy calls (blocking).
#[derive(Debug)]
pub struct Ops {
    inner: crate::Ops,
    runtime: BlockingRuntime,
}

/// The blocking client: the same calls as the async [`crate::Client`], each blocking until its answer.
#[derive(Debug)]
pub struct Client {
    /// The async client, for the command line (`crate::cli`), which reads its definitions.
    pub(crate) inner: crate::Client,
    runtime: BlockingRuntime,
    schedules: Schedules,
    queues: Queues,
    tasks: Tasks,
    limits: Limits,
    feed: Feed,
    ops: Ops,
}

impl Client {
    /// The blocking client of an async client.
    pub(crate) fn of(inner: crate::Client) -> Client {
        let runtime = BlockingRuntime::shared();
        Client {
            schedules: Schedules { inner: inner.schedules().clone(), runtime: runtime.clone() },
            queues: Queues { inner: inner.queues().clone(), runtime: runtime.clone() },
            tasks: Tasks { inner: inner.tasks().clone(), runtime: runtime.clone() },
            limits: Limits { inner: inner.limits().clone(), runtime: runtime.clone() },
            feed: Feed { inner: inner.feed().clone(), runtime: runtime.clone() },
            ops: Ops { inner: inner.ops().clone(), runtime: runtime.clone() },
            inner,
            runtime,
        }
    }
}

/// The live output of one attempt of a blocking body.
#[derive(Debug)]
pub struct OutputWriter {
    inner: crate::OutputWriter,
    runtime: BlockingRuntime,
}

/// The no-wait app of a blocking task body.
#[derive(Debug)]
pub struct NoWaitApp {
    inner: crate::NoWaitApp,
    runtime: BlockingRuntime,
}

/// One attempt of a task run, as its blocking body sees it.
#[derive(Debug)]
pub struct Attempt {
    inner: crate::Attempt,
    runtime: BlockingRuntime,
    output: OutputWriter,
    app: NoWaitApp,
}

impl Attempt {
    /// The blocking attempt of an async attempt, inside the scope of its blocking body: its calls, its output writer and
    /// its no-wait app run on the runtime of that scope.
    ///
    /// Defect: a call outside the scope of a blocking body.
    pub(crate) fn of_current_scope(inner: crate::Attempt) -> Attempt {
        let runtime = match perennial_core::host::attempt_scope::runtime_of_blocking_attempt() {
            Ok(runtime) => BlockingRuntime::of_body(runtime),
            Err(missing) => crate::link::defect("Attempt".to_owned(), missing.to_string()),
        };
        Attempt {
            output: OutputWriter { inner: inner.output().clone(), runtime: runtime.clone() },
            app: NoWaitApp { inner: inner.app().clone(), runtime: runtime.clone() },
            inner,
            runtime,
        }
    }
}

/// The context of a blocking durable body: the same recorded calls as the async form.
#[derive(Debug)]
pub struct WorkflowContext {
    inner: crate::WorkflowContext,
    runtime: BlockingRuntime,
}

impl WorkflowContext {
    /// The blocking context of an async context. Its calls run on `wake_up`, the runtime that runs the wake-up.
    pub(crate) fn of(inner: crate::WorkflowContext, wake_up: tokio::runtime::Handle) -> WorkflowContext {
        WorkflowContext { inner, runtime: BlockingRuntime::of_body(wake_up) }
    }

    /// The slot that holds the end request that the body accepted.
    pub(crate) fn end_run_cancelled_slot(
        &self,
    ) -> std::sync::Arc<std::sync::Mutex<Option<perennial_core::host::EndRunCancelled>>> {
        self.inner.end_run_cancelled_slot()
    }
}

/// The wait of a blocking durable body with the option [`Unfinished`](crate::Unfinished):
/// `ctx.unfinished(Unfinished::Stop).wait(member, until)`.
#[derive(Debug)]
#[must_use = "the option belongs to the wait that comes after it"]
pub struct UnfinishedWait<'c> {
    inner: crate::UnfinishedWait<'c>,
    runtime: BlockingRuntime,
}
'''

# The body of a synchronous method that builds or lends a blocking type: (type, method) -> body.
TEMPLATES = {
    ("CallerTransaction", "connection"): "self.connection.connection",
    ("CallerTransaction", "now"): (
        "CallsNow { connection: ConnectionAdapter { connection: &mut *self.connection.connection }, "
        "route: self.route.clone(), runtime: self.runtime.clone() }"
    ),
    ("CallerTransaction", "after_commit"): (
        "CallsAfterCommit { connection: ConnectionAdapter { connection: &mut *self.connection.connection }, "
        "route: self.route.clone(), runtime: self.runtime.clone() }"
    ),
    ("OutboxTransaction", "connection"): "self.connection.connection",
    ("OutboxTransaction", "after_commit"): (
        "OutboxCallsAfterCommit { connection: ConnectionAdapter { connection: &mut *self.connection.connection }, "
        "shared: Arc::clone(&self.shared), app_database: self.app_database.clone(), runtime: self.runtime.clone() }"
    ),
    ("Client", "create"): "crate::Client::create(definitions, config).map(Client::of)",
    ("Client", "with_give_up_after"): "self.inner.with_give_up_after(bound).map(Client::of)",
    ("Client", "transaction"): (
        "CallerTransaction { connection: ConnectionAdapter { connection }, "
        "route: crate::client::TransactionRoute::Client(Arc::clone(&self.inner.shared)), "
        "runtime: self.runtime.clone() }"
    ),
    ("Client", "transaction_in"): (
        "OutboxTransaction { connection: ConnectionAdapter { connection }, shared: Arc::clone(&self.inner.shared), "
        "app_database: app_database.to_owned(), runtime: self.runtime.clone() }"
    ),
    ("Client", "schedules"): "&self.schedules",
    ("Client", "queues"): "&self.queues",
    ("Client", "tasks"): "&self.tasks",
    ("Client", "limits"): "&self.limits",
    ("Client", "feed"): "&self.feed",
    ("Client", "ops"): "&self.ops",
    ("WorkflowContext", "new_segment"): "crate::durable_calls::new_segment(&self.inner.inner, D::NAME, D::VERSION, &input)",
    ("WorkflowContext", "unfinished"): (
        "UnfinishedWait { inner: self.inner.unfinished(unfinished), runtime: self.runtime.clone() }"
    ),
    ("Attempt", "output"): "&self.output",
    ("Attempt", "app"): "&self.app",
}


def impl_block(text: str, header: str) -> str:
    start = text.index(header)
    depth = 0
    for index in range(start, len(text)):
        if text[index] == "{":
            depth += 1
        elif text[index] == "}":
            depth -= 1
            if depth == 0:
                return text[start : index + 1]
    raise SystemExit(f"no end of {header!r}")


def split_top(text: str) -> list[str]:
    parts: list[str] = []
    depth = 0
    current: list[str] = []
    for char in text:
        if char in "<([{":
            depth += 1
        elif char in ">)]}":
            depth -= 1
        if char == "," and depth == 0:
            parts.append("".join(current).strip())
            current = []
        else:
            current.append(char)
    if "".join(current).strip():
        parts.append("".join(current).strip())
    return parts


HEAD = re.compile(r"^    pub (?P<async>async )?fn (?P<name>\w+)", re.M)


def matching(text: str, start: int, open_char: str, close_char: str) -> int:
    """The index of the character that closes the group opened at `start`."""
    depth = 0
    for index in range(start, len(text)):
        if text[index] == open_char:
            depth += 1
        elif text[index] == close_char:
            depth -= 1
            if depth == 0:
                return index
    raise SystemExit(f"no {close_char} for the {open_char} at {start}")


def parse_function(block: str, match: "re.Match[str]") -> dict[str, object]:
    """One method: its head (up to the body), its parameters, its return type and the span of its body."""
    index = match.end()
    if block[index] == "<":
        index = matching(block, index, "<", ">") + 1
    params_end = matching(block, index, "(", ")")
    brace = block.index("{", params_end)
    body_end = matching(block, brace, "{", "}")
    return {
        "start": match.start(),
        "head_end": brace,
        "body_end": body_end,
        "params": block[index + 1 : params_end],
        "ret": block[params_end + 1 : brace],
    }


def argument_names(params: str) -> list[str]:
    names: list[str] = []
    for part in split_top(params):
        if part in ("&self", "&mut self", "self", "mut self"):
            continue
        names.append(part.split(":", 1)[0].replace("mut ", "").strip())
    return names


# The surfaces whose async twin borrows the connection of the caller, and the method of the async transaction that gives
# the twin. The blocking type makes the twin for each call.
TWIN_OF_ONE_CALL = {
    "CallsNow": "now",
    "CallsAfterCommit": "after_commit",
    "OutboxCallsAfterCommit": "after_commit",
}

# Stands for the body of a method that has no template. `main` refuses to write or accept a text that holds it.
NO_TEMPLATE = "<no template>"


def body_of(owner: str, name: str, is_async: bool, params: str, returns: str, unwritten: list[str]) -> str:
    arguments = ", ".join(argument_names(params))
    template = TEMPLATES.get((owner, name))
    if template is not None:
        return template
    if is_async and owner in TWIN_OF_ONE_CALL:
        return (
            "let (runtime, mut transaction) = self.next_call();\n        "
            f"let mut twin = transaction.{TWIN_OF_ONE_CALL[owner]}();\n        "
            f'runtime.run("{owner}::{name}", twin.{name}({arguments}))'
        )
    if is_async:
        return f'self.runtime.run("{owner}::{name}", self.inner.{name}({arguments}))'
    # A synchronous method delegates when it answers a plain value. A return type that names a blocking type has to
    # have a template, so the generator names it as not written.
    blocking_words = ("Client", "Transaction", "CallsNow", "CallsAfterCommit", "Schedules", "Queues", "Tasks", "Limits", "Feed", "Ops", "Self", "OutputWriter", "NoWaitApp", "UnfinishedWait")
    if any(word in returns for word in blocking_words):
        unwritten.append(f"{owner}::{name}")
        return NO_TEMPLATE
    return f"self.inner.{name}({arguments})"


def body_is_expression(body: str) -> bool:
    """Whether the body is a call whose unit value is dropped with a semicolon (not the no-template marker)."""
    return body != NO_TEMPLATE


def to_blocking(block: str, owner: str, unwritten: list[str]) -> str:
    # The blocking WorkflowContext rolls over into a blocking durable function.
    block = block.replace("pub fn new_segment<D: DurableFunction>", "pub fn new_segment<D: BlockingDurableFunction>")
    # A blocking call has no future that its caller can drop.
    block = re.sub(r" Keep the future until it ends: [^\n]*\n\s*/// gives the worker no drain\. [^\n]*", "", block)
    out: list[str] = []
    cursor = 0
    for match in HEAD.finditer(block):
        if match.start() < cursor:
            continue
        fn = parse_function(block, match)
        head = block[fn["start"] : fn["head_end"]].rstrip()
        head = re.sub(r"\bpub async fn\b", "pub fn", head)
        body = body_of(owner, match.group("name"), bool(match.group("async")), str(fn["params"]), str(fn["ret"]), unwritten)
        out.append(block[cursor : fn["start"]])
        unit = "->" not in str(fn["ret"]) and body_is_expression(body)
        out.append(f"{head} {{\n        {body}{';' if unit else ''}\n    }}")
        cursor = int(fn["body_end"]) + 1
    out.append(block[cursor:])
    return "".join(out)


def owner_of(header: str) -> str:
    return re.search(r"impl(?:<[^>]*>)? (\w+)", header).group(1)


def render() -> tuple[str, list[str]]:
    parts = [HEADER]
    unwritten: list[str] = []
    for file_name, header in SURFACES:
        text = (SOURCE / file_name).read_text(encoding="utf-8")
        parts.append("\n" + to_blocking(impl_block(text, header), owner_of(header), unwritten) + "\n")
    return "".join(parts), unwritten


def main() -> int:
    unformatted, unwritten = render()
    text = formatted(unformatted)
    target = SOURCE / "blocking_forms.rs"
    if unwritten:
        print(f"methods with no body template in scripts/gen_blocking.py: {unwritten}")
        return 1
    if CHECK:
        if target.read_text(encoding="utf-8") != text:
            print("blocking_forms.rs differs from the generated text")
            return 1
        print("blocking_forms.rs is current")
        return 0
    target.write_text(text, encoding="utf-8")
    print(f"wrote {target}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

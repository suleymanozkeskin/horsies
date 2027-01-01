"""Writes perennial/src/blocking_forms.rs from the async surfaces of client.rs and context.rs.

The blocking forms have the same calls, names and outcomes as the async forms; a call blocks until its answer. The
generator copies each async impl block, drops `async`, and keeps every signature. Run it after an edit of an async
surface: python3 tools/gen_blocking.py (from spec/rust). `--check` writes nothing and exits 1 when the file differs
from the generated text.
"""

import pathlib
import re
import sys

# One definition of the format of generated Rust text, for the client and for the specification.
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[3] / "clients" / "rust" / "scripts"))
from rustfmt_text import formatted  # noqa: E402

SOURCE = pathlib.Path(__file__).resolve().parent.parent / "perennial" / "src"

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
//! Each blocking type has the same calls, names and outcomes as its async form; a call blocks until its answer. The
//! blocking client runs its own runtime and delegates to the async client. Written by `tools/gen_blocking.py` from the
//! async surfaces.

use std::time::Duration;

use crate::sets::*;
use crate::*;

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
    pub trait Sealed {}
    impl<C: super::CallerConnection> Sealed for C {}
    impl Sealed for super::StepConnection {}
}

/// The connection of a blocking database step body: its statements and its caller-transaction calls run in the
/// transaction of the step, as [`crate::StepConnection`].
#[derive(Debug)]
pub struct StepConnection {
    _private: (),
}

impl StepConnection {
    /// Runs one statement and answers its rows and the row count of its command.
    pub fn execute(&mut self, statement: &str, params: &[SqlValue]) -> Result<StatementAnswer, DatabaseStatementFailed> {
        unimplemented!("API design crate")
    }
}

/// The caller's own transaction on the Perennial database (blocking), as [`crate::CallerTransaction`]: `now()` writes a call
/// in the transaction, `after_commit()` holds it. No `Drop`.
pub struct CallerTransaction<'c, C: TransactionConnection = StepConnection> {
    connection: &'c mut C,
}

/// The caller's own transaction on a separate app database (blocking), as [`crate::OutboxTransaction`]: it has only
/// `after_commit()`.
pub struct OutboxTransaction<'c, C: CallerConnection> {
    connection: &'c mut C,
}

/// `tx.now()` (blocking): the calls that are written in the transaction, as [`crate::CallsNow`].
pub struct CallsNow<'t, C: TransactionConnection = StepConnection> {
    connection: &'t mut C,
}

/// `tx.after_commit()` (blocking): the held calls, as [`crate::CallsAfterCommit`].
pub struct CallsAfterCommit<'t, C: TransactionConnection = StepConnection> {
    connection: &'t mut C,
}

/// `tx.after_commit()` of a transaction on an app database (blocking), as [`crate::OutboxCallsAfterCommit`].
pub struct OutboxCallsAfterCommit<'t, C: CallerConnection> {
    connection: &'t mut C,
}

/// Schedules at run time (blocking).
#[derive(Debug)]
pub struct Schedules {
    client: (),
}

/// Queues at run time (blocking).
#[derive(Debug)]
pub struct Queues {
    client: (),
}

/// Where the attempts of a task run (blocking).
#[derive(Debug)]
pub struct Tasks {
    client: (),
}

/// Run limits at run time (blocking).
#[derive(Debug)]
pub struct Limits {
    client: (),
}

/// The event feed (blocking).
#[derive(Debug)]
pub struct Feed {
    client: (),
}

/// Operator, monitoring and deploy calls (blocking).
#[derive(Debug)]
pub struct Ops {
    client: (),
}

/// The blocking client: the same calls as the async [`crate::Client`], each blocking until its answer.
#[derive(Debug)]
pub struct Client {
    schedules: Schedules,
    queues: Queues,
    tasks: Tasks,
    limits: Limits,
    feed: Feed,
    ops: Ops,
}

/// The live output of one attempt of a blocking body.
#[derive(Debug)]
pub struct OutputWriter {
    attempt: u32,
}

/// The no-wait app of a blocking task body.
#[derive(Debug)]
pub struct NoWaitApp {
    attempt: u32,
}

/// One attempt of a task run, as its blocking body sees it.
#[derive(Debug)]
pub struct Attempt {
    output: OutputWriter,
    app: NoWaitApp,
}

/// The context of a blocking durable body: the same recorded calls as the async form.
#[derive(Debug)]
pub struct WorkflowContext {
    run: u32,
}

/// The wait of a blocking durable body with the option [`Unfinished`](crate::Unfinished):
/// `ctx.unfinished(Unfinished::Stop).wait(member, until)`.
#[derive(Debug)]
#[must_use = "the option belongs to the wait that comes after it"]
pub struct UnfinishedWait<'c> {
    _context: std::marker::PhantomData<&'c WorkflowContext>,
}
'''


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


def to_blocking(block: str) -> str:
    # A blocking call has no future that its caller can drop.
    block = re.sub(r" Keep the future until it ends: [^\n]*\n\s*/// gives the worker no drain\. [^\n]*", "", block)
    block = re.sub(r"\bpub async fn\b", "pub fn", block)
    # The blocking WorkflowContext rolls over into a blocking durable function.
    block = block.replace("pub fn new_segment<D: DurableFunction>", "pub fn new_segment<D: BlockingDurableFunction>")
    return block


def main() -> int:
    parts = [HEADER]
    for file_name, header in SURFACES:
        text = (SOURCE / file_name).read_text(encoding="utf-8")
        parts.append("\n" + to_blocking(impl_block(text, header)) + "\n")
    text = formatted("".join(parts))
    target = SOURCE / "blocking_forms.rs"
    if sys.argv[1:] == ["--check"]:
        if target.read_text(encoding="utf-8") != text:
            print("blocking_forms.rs differs from the generated text")
            return 1
        print("blocking_forms.rs is current")
        return 0
    target.write_text(text, encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())

//! Typed statements: SQL text plus the types of its parameters.
//!
//! Rules of the statement layer:
//! - Parameter types are built-in PostgreSQL types only ([`ParameterType`] is
//!   closed). Result columns must be built-in types too: a function that
//!   returns a composite is called as `SELECT * FROM fn(...)`. A custom type in
//!   a result column makes the driver look the type up with a named prepared
//!   statement, which PgBouncer transaction mode cannot carry.
//! - [`StatementProtocol::PreparedPerConnection`] (direct and session
//!   connections) prepares each statement once per connection and then runs
//!   it in one round trip.
//! - [`StatementProtocol::UnnamedOnly`] (PgBouncer transaction mode) sends
//!   Parse, Bind, Describe, Execute and Sync in one write with the unnamed
//!   statement (`query_typed`, `execute_typed`). No named statement is ever
//!   prepared in that mode.
//! - Each run of a bound statement counts the bytes that the driver encodes
//!   for its parameter values ([`ParameterBytes`]), and a run that reads rows
//!   counts its largest row as each row arrives ([`LargestRow`]), for the
//!   payload limit of a pooled connection (`super::payload`).

use std::borrow::Cow;
use std::error::Error;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::Duration;

use bytes::BytesMut;
use deadpool_postgres::ClientWrapper;
use futures_core::Stream;
use tokio_postgres::types::{Format, IsNull, ToSql, Type};
use tokio_postgres::{Row, RowStream, Statement};

use super::pool::SCHEMA_CHANGE_STATEMENT_TIMEOUT_SQL;
use crate::db::sized_value::{SizedValue, VALUE_LENGTH_BYTES};
use perennial_core_model::compiled_once::compiled_once;
use perennial_core_model::core::width::u64_of_usize;
use perennial_core_model::core::ByteSize;

/// The time the core waits for the reply of a cancelled statement after its
/// cancel request. When it passes, the connection is discarded and the
/// outcome is unknown.
pub const CANCEL_GRACE: Duration = Duration::from_secs(5);

/// The longest time of the cancel request of a statement past its bound:
/// the connection that carries the request and the request itself. The
/// connect timeout of the URL bounds it too, when it is shorter.
pub const CANCEL_REQUEST_BOUND: Duration = Duration::from_secs(5);

/// The built-in PostgreSQL types a statement parameter may have.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ParameterType {
    Bool,
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
    Text,
    Bytea,
    Uuid,
    Json,
    Jsonb,
    Timestamptz,
    BoolArray,
    Int2Array,
    Int4Array,
    Int8Array,
    Float8Array,
    TextArray,
    ByteaArray,
    UuidArray,
    TimestamptzArray,
    JsonbArray,
}

impl ParameterType {
    /// The driver's type value.
    pub fn postgres_type(self) -> Type {
        match self {
            ParameterType::Bool => Type::BOOL,
            ParameterType::Int2 => Type::INT2,
            ParameterType::Int4 => Type::INT4,
            ParameterType::Int8 => Type::INT8,
            ParameterType::Float4 => Type::FLOAT4,
            ParameterType::Float8 => Type::FLOAT8,
            ParameterType::Text => Type::TEXT,
            ParameterType::Bytea => Type::BYTEA,
            ParameterType::Uuid => Type::UUID,
            ParameterType::Json => Type::JSON,
            ParameterType::Jsonb => Type::JSONB,
            ParameterType::Timestamptz => Type::TIMESTAMPTZ,
            ParameterType::BoolArray => Type::BOOL_ARRAY,
            ParameterType::Int2Array => Type::INT2_ARRAY,
            ParameterType::Int4Array => Type::INT4_ARRAY,
            ParameterType::Int8Array => Type::INT8_ARRAY,
            ParameterType::Float8Array => Type::FLOAT8_ARRAY,
            ParameterType::TextArray => Type::TEXT_ARRAY,
            ParameterType::ByteaArray => Type::BYTEA_ARRAY,
            ParameterType::UuidArray => Type::UUID_ARRAY,
            ParameterType::TimestamptzArray => Type::TIMESTAMPTZ_ARRAY,
            ParameterType::JsonbArray => Type::JSONB_ARRAY,
        }
    }

    /// The SQL spelling, for messages.
    pub fn sql_name(self) -> &'static str {
        match self {
            ParameterType::Bool => "bool",
            ParameterType::Int2 => "int2",
            ParameterType::Int4 => "int4",
            ParameterType::Int8 => "int8",
            ParameterType::Float4 => "float4",
            ParameterType::Float8 => "float8",
            ParameterType::Text => "text",
            ParameterType::Bytea => "bytea",
            ParameterType::Uuid => "uuid",
            ParameterType::Json => "json",
            ParameterType::Jsonb => "jsonb",
            ParameterType::Timestamptz => "timestamptz",
            ParameterType::BoolArray => "bool[]",
            ParameterType::Int2Array => "int2[]",
            ParameterType::Int4Array => "int4[]",
            ParameterType::Int8Array => "int8[]",
            ParameterType::Float8Array => "float8[]",
            ParameterType::TextArray => "text[]",
            ParameterType::ByteaArray => "bytea[]",
            ParameterType::UuidArray => "uuid[]",
            ParameterType::TimestamptzArray => "timestamptz[]",
            ParameterType::JsonbArray => "jsonb[]",
        }
    }
}

/// What the commit at the end of a run shows to others. It decides whether the
/// core may cancel the run at its deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommitOfRun {
    /// The run is inside an open transaction, or it writes no row. A cancel
    /// request can end nothing but the work of the run.
    ShowsNothing,
    /// The run is a `COMMIT`, or one statement that writes with no transaction
    /// around it. A cancel request can end the wait of its commit for a
    /// synchronous standby, and others then read what a failover takes back. So
    /// the core never cancels it.
    ShowsItsWrites,
    /// One statement that writes with no transaction around it, and that a later pass
    /// writes again until it holds. The core cancels it at its deadline: a write that
    /// waits, for a lock or in a trigger of the user, then gives its connection back.
    ///
    /// Only for a write of which both are true:
    ///
    /// - A later pass finds what a cancel left, or what a failover took back, and runs
    ///   the same statement again. A second run changes nothing more.
    /// - Nobody acts on the write in a way that is wrong when a failover takes it back.
    ///
    /// The end of a run is no such write: its reader acts on it at once.
    RepeatedUntilItHolds,
}

/// One SQL statement with the types of its parameters (`$1` is the first
/// type). Most statements are statics built by a `const fn`:
///
/// ```ignore
/// static CLAIM_PROBE: TypedStatement = TypedStatement::new(
///     "claim_probe",
///     "SELECT count(*) FROM perennial_tasks WHERE queue_name = $1",
///     &[ParameterType::Text],
/// );
/// ```
///
/// A statement whose text names an object that a configuration chooses (the
/// schema of an app database's outbox) is built once from that checked name
/// with [`TypedStatement::with_text`]. A clone of a constant statement
/// borrows the same text.
#[derive(Debug, Clone)]
pub struct TypedStatement {
    name: &'static str,
    sql: Cow<'static, str>,
    parameter_types: &'static [ParameterType],
}

/// Parameters up to this count stay inline on the stack without allocating a
/// `Vec` during bind, metering, or type marshalling.
const INLINE_PARAM_SLOTS: usize = 5;

/// Sentinel value filling unused slots of [`BoundValues::Inline`].
static UNUSED_PARAM: i32 = 0;

/// Storage for bound parameter references: inline on the stack for common
/// statements (`<= 5` parameters), spilling to a heap `Vec` for wider ones.
enum BoundValues<'a> {
    Inline {
        items: [&'a dyn SizedValue; INLINE_PARAM_SLOTS],
        len: usize,
    },
    Spilled(Vec<&'a dyn SizedValue>),
}

impl<'a> BoundValues<'a> {
    fn with_capacity(capacity: usize) -> Self {
        if capacity <= INLINE_PARAM_SLOTS {
            Self::Inline {
                items: [&UNUSED_PARAM; INLINE_PARAM_SLOTS],
                len: 0,
            }
        } else {
            Self::Spilled(Vec::with_capacity(capacity))
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Inline { len, .. } => *len,
            Self::Spilled(vec) => vec.len(),
        }
    }

    fn push(&mut self, value: &'a dyn SizedValue) {
        match self {
            Self::Inline { items, len } if *len < INLINE_PARAM_SLOTS => {
                items[*len] = value;
                *len += 1;
            }
            Self::Inline { items, len } => {
                let mut vec = Vec::with_capacity(*len + 1);
                vec.extend_from_slice(&items[..*len]);
                vec.push(value);
                *self = Self::Spilled(vec);
            }
            Self::Spilled(vec) => vec.push(value),
        }
    }

    fn as_slice(&self) -> &[&'a dyn SizedValue] {
        match self {
            Self::Inline { items, len } => &items[..*len],
            Self::Spilled(vec) => vec.as_slice(),
        }
    }
}

/// Inline buffer of PostgreSQL [`Type`] values for `prepare_typed_cached` and
/// `prepare_typed` without heap allocation up to [`INLINE_PARAM_SLOTS`].
enum InlineTypes {
    Inline {
        items: [Type; INLINE_PARAM_SLOTS],
        len: usize,
    },
    Spilled(Vec<Type>),
}

impl InlineTypes {
    fn from_parameter_types(parameter_types: &[ParameterType]) -> Self {
        let len = parameter_types.len();
        if len <= INLINE_PARAM_SLOTS {
            let items = std::array::from_fn(|index| {
                parameter_types
                    .get(index)
                    .copied()
                    .map_or(Type::BOOL, ParameterType::postgres_type)
            });
            Self::Inline { items, len }
        } else {
            Self::Spilled(
                parameter_types
                    .iter()
                    .map(|parameter_type| parameter_type.postgres_type())
                    .collect(),
            )
        }
    }

    fn as_slice(&self) -> &[Type] {
        match self {
            Self::Inline { items, len } => &items[..*len],
            Self::Spilled(vec) => vec.as_slice(),
        }
    }
}

impl std::ops::Deref for InlineTypes {
    type Target = [Type];

    fn deref(&self) -> &[Type] {
        self.as_slice()
    }
}

impl TypedStatement {
    /// `name` names the statement in errors and logs.
    pub const fn new(
        name: &'static str,
        sql: &'static str,
        parameter_types: &'static [ParameterType],
    ) -> TypedStatement {
        TypedStatement {
            name,
            sql: Cow::Borrowed(sql),
            parameter_types,
        }
    }

    /// A statement whose text was built at run time. `sql` names only
    /// identifiers that a parser checked and quoted; never a value (values
    /// are parameters).
    pub fn with_text(
        name: &'static str,
        sql: String,
        parameter_types: &'static [ParameterType],
    ) -> TypedStatement {
        TypedStatement {
            name,
            sql: Cow::Owned(sql),
            parameter_types,
        }
    }

    pub const fn name(&self) -> &'static str {
        self.name
    }

    pub fn sql(&self) -> &str {
        &self.sql
    }

    pub const fn parameter_types(&self) -> &'static [ParameterType] {
        self.parameter_types
    }

    /// The text, for a read that outlives the borrow of this statement
    /// ([`super::read_ahead::AheadRead`]). A copy only of a text that is made at run time.
    pub fn text(&self) -> Cow<'static, str> {
        self.sql.clone()
    }

    /// Starts binding parameter values, in order.
    pub fn bind(&self) -> ParameterBinder<'_> {
        ParameterBinder {
            statement: self,
            values: BoundValues::with_capacity(self.parameter_types.len()),
        }
    }
}

/// Binds values to a statement's parameters, in order.
///
/// A value whose Rust type does not encode as the declared type, a value past
/// the declared count, and a missing value are defects of the caller: the
/// binder panics with the statement name, the position and both types.
pub struct ParameterBinder<'a> {
    statement: &'a TypedStatement,
    values: BoundValues<'a>,
}

impl<'a> ParameterBinder<'a> {
    /// Binds the next parameter.
    ///
    /// Panics when the statement declares no further parameter, or when `T`
    /// does not encode as the declared type.
    #[must_use]
    pub fn value<T: SizedValue>(mut self, value: &'a T) -> ParameterBinder<'a> {
        let position = self.values.len() + 1;
        let declared = match self.statement.parameter_types.get(position - 1) {
            Some(declared) => *declared,
            None => panic!(
                "statement `{}` declares {} parameters; ${position} has no declared type",
                self.statement.name,
                self.statement.parameter_types.len(),
            ),
        };
        assert!(
            <T as ToSql>::accepts(&declared.postgres_type()),
            "statement `{}` parameter ${position}: the Rust type `{}` does not encode as {}",
            self.statement.name,
            std::any::type_name::<T>(),
            declared.sql_name(),
        );
        self.values.push(value);
        self
    }

    /// Ends binding.
    ///
    /// Panics when fewer values than declared parameters were bound.
    pub fn finish(self) -> BoundStatement<'a> {
        assert_eq!(
            self.values.len(),
            self.statement.parameter_types.len(),
            "statement `{}` declares {} parameters and {} were bound",
            self.statement.name,
            self.statement.parameter_types.len(),
            self.values.len(),
        );
        BoundStatement {
            statement: self.statement,
            values: self.values,
        }
    }
}

/// A statement with one value per declared parameter.
pub struct BoundStatement<'a> {
    statement: &'a TypedStatement,
    values: BoundValues<'a>,
}

impl<'a> BoundStatement<'a> {
    pub fn statement(&self) -> &'a TypedStatement {
        self.statement
    }

    /// The values, one for each declared parameter, in order: for a longer
    /// statement whose first part is the text of this one.
    pub fn values(&self) -> &[&'a dyn SizedValue] {
        self.values.as_slice()
    }

    /// Lazy iterator of metered parameter values (zero heap allocations).
    fn metered_iter<'m>(
        &'m self,
        meter: &'m ParameterBytes,
    ) -> MeteredIter<'m, std::iter::Copied<std::slice::Iter<'m, &'m dyn SizedValue>>> {
        metered_iter(self.values.as_slice().iter().copied(), meter)
    }

    fn postgres_types(&self) -> InlineTypes {
        InlineTypes::from_parameter_types(self.statement.parameter_types)
    }
}

/// The bytes that the driver encoded for the parameter values of one run.
/// A run whose encoding failed part way counts the values that it encoded:
/// they passed through the driver's buffer.
#[derive(Debug, Default)]
pub struct ParameterBytes(AtomicU64);

impl ParameterBytes {
    /// The bytes counted so far.
    pub fn encoded(&self) -> ByteSize {
        ByteSize::from_bytes(self.0.load(Ordering::Relaxed))
    }

    fn add(&self, written: usize) {
        let written = u64_of_usize(written);
        let _before = self
            .0
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |counted| {
                Some(counted.saturating_add(written))
            });
    }
}

/// The bytes that the driver writes after the last value of a statement, into
/// the same buffer, by the messages of the protocol: one format of the results
/// (4), a Describe (7) and an Execute (10) with empty names, and a Sync (5).
const BYTES_AFTER_THE_VALUES: usize = 26;

/// Whether a value makes the room of its statement in the buffer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RoomFirst {
    /// The first value: the bytes from its own start to the end of the statement.
    Bytes(usize),
    /// Each later value: the first one made its room.
    MadeByTheFirstValue,
}

/// Lazy iterator of [`MeteredValue`]s with zero heap allocation. The first
/// yielded value reserves buffer room for the full statement.
struct MeteredIter<'v, I> {
    values: I,
    meter: &'v ParameterBytes,
    first_room: Option<usize>,
}

impl<'v, I> Iterator for MeteredIter<'v, I>
where
    I: ExactSizeIterator<Item = &'v dyn SizedValue>,
{
    type Item = MeteredValue<'v>;

    fn next(&mut self) -> Option<Self::Item> {
        let value = self.values.next()?;
        let room = match self.first_room.take() {
            Some(bytes) => RoomFirst::Bytes(bytes),
            None => RoomFirst::MadeByTheFirstValue,
        };
        Some(MeteredValue {
            value,
            meter: self.meter,
            room,
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.values.size_hint()
    }
}

impl<'v, I> ExactSizeIterator for MeteredIter<'v, I>
where
    I: ExactSizeIterator<Item = &'v dyn SizedValue>,
{
    fn len(&self) -> usize {
        self.values.len()
    }
}

/// The values of one statement for the driver, each adding its encoded bytes to
/// `meter`. The first one makes the room for all of them, so the buffer of the
/// connection grows at most once, and keeps the bytes of the statement and not
/// twice that. Reads the size of each value once without allocating a `Vec`.
fn metered_iter<'v, I>(values: I, meter: &'v ParameterBytes) -> MeteredIter<'v, I>
where
    I: ExactSizeIterator<Item = &'v dyn SizedValue> + Clone,
{
    let mut bytes = BYTES_AFTER_THE_VALUES;
    for value in values.clone() {
        bytes += VALUE_LENGTH_BYTES + value.encoded_bytes();
    }
    let first_room = if values.len() > 0 {
        Some(bytes - VALUE_LENGTH_BYTES)
    } else {
        None
    };
    MeteredIter {
        values,
        meter,
        first_room,
    }
}

fn total_first_room(values: &[&dyn SizedValue]) -> usize {
    let mut bytes = BYTES_AFTER_THE_VALUES;
    for value in values {
        bytes += VALUE_LENGTH_BYTES + value.encoded_bytes();
    }
    bytes.saturating_sub(VALUE_LENGTH_BYTES)
}

/// One parameter value of a run, whose encoding adds its bytes to `meter`.
/// The driver encodes each value once, with `to_sql_checked`, when it
/// writes the Bind message of the run; the 4-byte length of a value is not
/// counted.
#[derive(Debug)]
struct MeteredValue<'v> {
    value: &'v dyn SizedValue,
    meter: &'v ParameterBytes,
    /// The room that the buffer gets before this value is written.
    room: RoomFirst,
}

impl ToSql for MeteredValue<'_> {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        self.to_sql_checked(ty, out)
    }

    /// Every type: the `to_sql_checked` of the value checks its own type.
    fn accepts(_ty: &Type) -> bool {
        true
    }

    fn to_sql_checked(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        match self.room {
            RoomFirst::Bytes(bytes) => out.reserve(bytes),
            RoomFirst::MadeByTheFirstValue => {}
        }
        let before = out.len();
        let encoded = self.value.to_sql_checked(ty, out);
        self.meter.add(out.len().saturating_sub(before));
        encoded
    }

    fn encode_format(&self, ty: &Type) -> Format {
        self.value.encode_format(ty)
    }
}

/// A metered value as the driver takes a parameter.
fn as_parameter<'v>(value: &'v MeteredValue<'_>) -> &'v (dyn ToSql + Sync) {
    value
}

/// The bytes of the largest row that one run read, each column with its
/// 4-byte length (`Row::raw_size_bytes`). Each row counts when the driver
/// hands it over, so a run that ended with an error after some rows keeps
/// them: they passed through the driver's read buffer.
#[derive(Debug, Default)]
pub struct LargestRow(AtomicU64);

impl LargestRow {
    /// The bytes of the largest row read so far: zero when no row was read.
    pub fn bytes(&self) -> ByteSize {
        ByteSize::from_bytes(self.0.load(Ordering::Relaxed))
    }

    fn record(&self, row: &Row) {
        let size = u64_of_usize(row.raw_size_bytes());
        let _before = self.0.fetch_max(size, Ordering::Relaxed);
    }
}

/// The rows of one run of a statement, and the count of its command.
#[derive(Debug)]
pub struct CountedRows {
    pub rows: Vec<Row>,
    pub count: CommandCount,
}

/// The count that the server gives at the end of a command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandCount {
    /// The rows that the command read or wrote, also when it answers none of
    /// them: an `UPDATE` with no `RETURNING` counts the rows that it changed.
    Rows(u64),
    /// The command has no count (`CREATE TABLE`, `SET`, `SHOW`), or the
    /// statement is empty. A `CREATE TABLE ... AS` that stored no row is here
    /// too: the driver gives zero for it as for a command with no count.
    NoCount,
}

/// The first words of the commands that have a count. `WITH`, `VALUES` and
/// `TABLE` start a query or a write, and `EXECUTE` runs a prepared one.
const COUNTED_COMMAND_WORDS: [&str; 12] = [
    "SELECT", "INSERT", "UPDATE", "DELETE", "MERGE", "WITH", "VALUES", "TABLE", "EXECUTE", "FETCH",
    "MOVE", "COPY",
];

impl CommandCount {
    /// The count of the command `sql`. `rows_affected` is what the driver read
    /// at the end of its answer: nothing for an empty statement, and zero both
    /// for a command that counted no row and for a command with no count. The
    /// first word of `sql` tells the two apart. Pure.
    fn of_command(sql: &str, rows_affected: Option<u64>) -> CommandCount {
        match rows_affected {
            None => CommandCount::NoCount,
            Some(0) => {
                let counted = COUNTED_COMMAND_WORDS
                    .into_iter()
                    .any(|word| starts_with_words(sql, word));
                match counted {
                    true => CommandCount::Rows(0),
                    false => CommandCount::NoCount,
                }
            }
            Some(count) => CommandCount::Rows(count),
        }
    }
}

/// Whether the command `sql` starts with `words`, one or more words with a
/// space between them, in letters of any case. What [`next_word`] leaves out
/// can stand before each word. Pure.
pub fn starts_with_words(sql: &str, words: &str) -> bool {
    let mut rest = sql;
    words.split(' ').all(|word| {
        let (found, after) = next_word(rest);
        rest = after;
        found.eq_ignore_ascii_case(word)
    })
}

/// The first word of `sql` and the text after it. The word is empty when the
/// text has none. White space, comments, empty statements (`;`) and opening
/// parentheses before the word are left out. Pure.
fn next_word(sql: &str) -> (&str, &str) {
    let mut rest = sql;
    // Each round but the last drops the two characters that open a comment.
    let command = loop {
        let text = rest.trim_start_matches(|c: char| c.is_whitespace() || matches!(c, ';' | '('));
        rest = match (text.strip_prefix("--"), text.strip_prefix("/*")) {
            (Some(comment), _) => comment
                .split_once(['\n', '\r'])
                .map_or("", |(_comment, after)| after),
            (None, Some(comment)) => after_block_comment(comment),
            (None, None) => break text,
        };
    };
    let end = command
        .find(|c: char| !c.is_ascii_alphabetic())
        .unwrap_or(command.len());
    command.split_at(end)
}

/// The text after a block comment. `comment` is the text after its `/*`.
/// Block comments nest, as in PostgreSQL. A comment that does not end has no
/// text after it. Pure.
fn after_block_comment(comment: &str) -> &str {
    let mut open_comments = 1_usize;
    let mut at = 0_usize;
    while let Some(pair) = comment.as_bytes().get(at..at + 2) {
        at += match pair {
            b"/*" => {
                open_comments += 1;
                2
            }
            b"*/" => {
                open_comments -= 1;
                2
            }
            _ => 1,
        };
        if open_comments == 0 {
            return comment.get(at..).unwrap_or_default();
        }
    }
    ""
}

/// Reads every row of `rows`, the answer of the command `sql`, oldest first,
/// and then the count of the command. Each row adds to `read` when the driver
/// hands it over. The deadline of the run bounds the read in time; the server
/// decides the count of rows, as for `Client::query`.
///
/// Errors: the driver error that ended the stream; the rows before it are
/// in `read`, not in the result.
#[compiled_once]
async fn read_rows(
    rows: RowStream,
    sql: &str,
    read: &LargestRow,
) -> Result<CountedRows, tokio_postgres::Error> {
    let mut rows = std::pin::pin!(rows);
    let mut collected = Vec::new();
    while let Some(row) = std::future::poll_fn(|context| rows.as_mut().poll_next(context))
        .await
        .transpose()?
    {
        read.record(&row);
        collected.push(row);
    }
    Ok(CountedRows {
        rows: collected,
        count: CommandCount::of_command(sql, rows.rows_affected()),
    })
}

/// The first rows of an answer, and the count of all its rows.
#[derive(Debug, PartialEq, Eq)]
pub struct FirstRows<T> {
    pub rows: Vec<T>,
    pub answered: usize,
}

/// The first rows of an answer, and the count of its command.
#[derive(Debug)]
pub struct CountedFirstRows {
    pub first: FirstRows<Row>,
    pub count: CommandCount,
}

/// Reads `rows` to its end and keeps the first `most` of them: each later row
/// is dropped when the driver hands it over. `seen` gets every row. The read
/// goes to the end because the server can refuse the statement after its first
/// rows, and the count is a part of the answer.
///
/// Errors: the error that ended the stream.
async fn keep_first<T, E>(
    rows: impl Stream<Item = Result<T, E>>,
    most: usize,
    seen: impl Fn(&T),
) -> Result<FirstRows<T>, E> {
    let mut rows = std::pin::pin!(rows);
    let mut first = FirstRows {
        rows: Vec::new(),
        answered: 0,
    };
    while let Some(row) = std::future::poll_fn(|context| rows.as_mut().poll_next(context))
        .await
        .transpose()?
    {
        seen(&row);
        first.answered += 1;
        if first.rows.len() < most {
            first.rows.push(row);
        }
    }
    Ok(first)
}

/// A SQL text of one or more statements with no parameters, such as a
/// migration. It is sent with the simple query protocol, in one `Query`
/// message: nothing is prepared, so a script also passes PgBouncer
/// transaction mode. The server runs the statements in order and stops at the
/// first error.
///
/// A script holds no transaction control (`BEGIN`, `COMMIT`, `ROLLBACK`): a
/// [`crate::db::Transaction`] knows its state only from its own commands.
#[derive(Clone, Copy)]
pub struct SqlScript {
    name: &'static str,
    sql: &'static str,
}

/// The name and the length of the text: a migration text is too long for a
/// log line.
impl std::fmt::Debug for SqlScript {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SqlScript")
            .field("name", &self.name)
            .field("bytes", &self.sql.len())
            .finish()
    }
}

impl SqlScript {
    /// `name` names the script in errors and logs.
    pub const fn new(name: &'static str, sql: &'static str) -> SqlScript {
        SqlScript { name, sql }
    }

    pub const fn name(&self) -> &'static str {
        self.name
    }

    pub const fn sql(&self) -> &'static str {
        self.sql
    }
}

/// The text of one schema change: a setting that turns `statement_timeout` off for
/// the rest of the transaction ([`SCHEMA_CHANGE_STATEMENT_TIMEOUT_SQL`]), then the
/// parts of the change, one after the other with no separator.
pub struct SchemaChangeText {
    name: &'static str,
    sql: String,
}

impl SchemaChangeText {
    /// Joins `parts` into the text of the change. `name` names it in errors and logs.
    /// It makes one allocation, of the exact length of the text.
    pub fn of_parts<'part>(
        name: &'static str,
        parts: impl Iterator<Item = &'part str> + Clone,
    ) -> SchemaChangeText {
        let parts_bytes: usize = parts.clone().map(str::len).sum();
        let bytes = SCHEMA_CHANGE_STATEMENT_TIMEOUT_SQL.len() + 1 + parts_bytes;
        let mut sql = String::with_capacity(bytes);
        sql.push_str(SCHEMA_CHANGE_STATEMENT_TIMEOUT_SQL);
        sql.push('\n');
        for part in parts {
            sql.push_str(part);
        }
        SchemaChangeText { name, sql }
    }

    pub const fn name(&self) -> &'static str {
        self.name
    }

    pub fn sql(&self) -> &str {
        &self.sql
    }
}

/// How statements reach the server on one pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatementProtocol {
    /// Direct and session connections: prepare once per connection (cached),
    /// then one round trip per run.
    PreparedPerConnection,
    /// PgBouncer transaction mode: the unnamed statement in one write, every
    /// time. Never prepares a named statement.
    UnnamedOnly,
}

/// The step that failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    /// The prepare round trip; the statement did not run.
    Prepare,
    /// The run of the statement, whose text goes with it.
    Run,
    /// The run of a prepared statement by the name that its connection gave it.
    RunByName,
}

/// A driver error and the step it came from.
#[derive(Debug)]
pub struct AttemptError {
    pub stage: Stage,
    pub error: tokio_postgres::Error,
}

fn at(stage: Stage) -> impl Fn(tokio_postgres::Error) -> AttemptError {
    move |error| AttemptError { stage, error }
}

/// Runs a statement and reads every row. The bytes that the driver encodes
/// for the parameter values add to `sent`, and each row that the driver
/// hands over adds to `read` ([`read_rows`]).
#[compiled_once]
pub(crate) async fn query_rows(
    client: &ClientWrapper,
    protocol: StatementProtocol,
    statement: &BoundStatement<'_>,
    sent: &ParameterBytes,
    read: &LargestRow,
) -> Result<Vec<Row>, AttemptError> {
    let sql = statement.statement().sql();
    let rows = match protocol {
        StatementProtocol::UnnamedOnly => client
            .query_typed_raw(
                sql,
                statement.metered_iter(sent).zip(
                    statement
                        .statement()
                        .parameter_types()
                        .iter()
                        .map(|parameter_type| parameter_type.postgres_type()),
                ),
            )
            .await
            .map_err(at(Stage::Run))?,
        StatementProtocol::PreparedPerConnection => {
            let prepared = client
                .prepare_typed_cached(sql, &statement.postgres_types())
                .await
                .map_err(at(Stage::Prepare))?;
            client
                .query_raw(&prepared, statement.metered_iter(sent))
                .await
                .map_err(at(Stage::RunByName))?
        }
    };
    read_rows(rows, sql, read)
        .await
        .map(|answer| answer.rows)
        .map_err(at(Stage::Run))
}

/// What became of the follower of a pair ([`query_rows_with_follower`]).
#[derive(Debug)]
pub(crate) enum FollowerAttempt {
    /// The server ran the follower.
    Ran,
    /// The follower did not run to its end: the server refused it, or its
    /// answer was lost.
    Failed(AttemptError),
}

/// One statement of a pair with its two meters: the bytes of its parameter
/// values, and its largest row.
pub(crate) type MeteredStatement<'a, 'values> = (
    &'a BoundStatement<'values>,
    &'a ParameterBytes,
    &'a LargestRow,
);

/// The answer of the first statement of a pair, from the moment that it came:
/// its rows, or its failure ([`query_rows_with_follower`]). The caller of the
/// pair takes it when the run of the pair ended, whatever became of the
/// follower: also when the follower gave no answer within the bound of the
/// pair.
#[derive(Debug, Default)]
pub(crate) struct FirstAnswer(OnceLock<Result<Vec<Row>, AttemptError>>);

impl FirstAnswer {
    /// Keeps the answer of the statement. A pair puts it once.
    fn put(&self, answer: Result<Vec<Row>, AttemptError>) {
        let put = self.0.set(answer);
        assert!(put.is_ok(), "the first statement of a pair answered twice");
    }

    /// Whether the answer of the statement came: its commit has ended then.
    pub(crate) fn is_there(&self) -> bool {
        self.0.get().is_some()
    }

    /// The answer of the statement, when it came.
    pub fn take(self) -> Option<Result<Vec<Row>, AttemptError>> {
        self.0.into_inner()
    }
}

/// Runs `statement` and its prepared `follower` as one pipeline: both are
/// written to the connection before an answer of either is read, `statement`
/// first, each with a `Sync` of its own. So each has a transaction of its own,
/// and the server runs `follower` after the commit of `statement`.
///
/// `statement` runs with its prepared form of the cache of the connection. That
/// prepare is the only wait before the pair is written, and it is the prepare
/// of `statement` itself. `follower` runs with `prepared_follower`, which its
/// connection holds, so the pair waits for no prepare of the follower.
///
/// The answer of `statement` goes to `first_answer` when it came, its rows or
/// its failure, before the answer of `follower`. The rows of `follower` are
/// read and dropped.
///
/// Errors: the prepare of `statement` failed (`Stage::Prepare`). Nothing of the
/// pair is written then, and `first_answer` is empty. Each other end is an
/// answer: `first_answer` holds what became of `statement`, and the value says
/// what became of `follower`.
pub(crate) async fn query_rows_with_follower(
    client: &ClientWrapper,
    (statement, sent, read): MeteredStatement<'_, '_>,
    (follower, follower_sent, follower_read): MeteredStatement<'_, '_>,
    prepared_follower: &Statement,
    first_answer: &FirstAnswer,
) -> Result<FollowerAttempt, AttemptError> {
    let prepared = client
        .prepare_typed_cached(statement.statement().sql(), &statement.postgres_types())
        .await
        .map_err(at(Stage::Prepare))?;
    let answer_of_the_statement = async {
        first_answer.put(run_prepared(client, statement, &prepared, sent, read).await);
    };
    // `biased`: the first poll of each run writes its messages, and the
    // statement must be written before its follower.
    let ((), followed) = tokio::join!(
        biased;
        answer_of_the_statement,
        run_prepared(client, follower, prepared_follower, follower_sent, follower_read),
    );
    Ok(match followed {
        Ok(_rows) => FollowerAttempt::Ran,
        Err(failure) => FollowerAttempt::Failed(failure),
    })
}

/// Runs `statement` with its prepared form `prepared` and reads every row. The
/// first poll writes the whole request. Meters as [`query_rows`].
async fn run_prepared(
    client: &ClientWrapper,
    statement: &BoundStatement<'_>,
    prepared: &Statement,
    sent: &ParameterBytes,
    read: &LargestRow,
) -> Result<Vec<Row>, AttemptError> {
    let rows = client
        .query_raw(prepared, statement.metered_iter(sent))
        .await
        .map_err(at(Stage::RunByName))?;
    read_rows(rows, statement.statement().sql(), read)
        .await
        .map(|answer| answer.rows)
        .map_err(at(Stage::Run))
}

/// One read of a group that goes to the server in one write ([`query_rows_together`]).
pub(crate) struct TogetherRead<'a> {
    pub sql: &'a str,
    pub values: &'a [&'a dyn SizedValue],
    pub prepared: Statement,
    pub sent: &'a ParameterBytes,
    pub read: &'a LargestRow,
}

/// Runs `reads` in their order: each request is written before an answer of any is read. Gives
/// one answer for each, in the same order. The server runs them one after the other, and
/// each has its own `Sync`. After a refusal in a transaction it refuses the later ones too.
pub(crate) async fn query_rows_together(
    client: &ClientWrapper,
    reads: Vec<TogetherRead<'_>>,
) -> Vec<Result<CountedRows, AttemptError>> {
    // On the heap: a group holds the runs of all its statements.
    let mut runs: Vec<_> = reads
        .into_iter()
        .map(|read| Box::pin(run_together_read(client, read)))
        .collect();
    let mut answers: Vec<Option<Result<CountedRows, AttemptError>>> =
        runs.iter().map(|_run| None).collect();
    // The first poll of each run writes its whole request, so the order of the first polls
    // is the order on the server.
    std::future::poll_fn(|context| {
        let mut all_answered = true;
        for (run, answer) in runs.iter_mut().zip(&mut answers) {
            if answer.is_some() {
                continue;
            }
            match run.as_mut().poll(context) {
                std::task::Poll::Ready(ended) => *answer = Some(ended),
                std::task::Poll::Pending => all_answered = false,
            }
        }
        match all_answered {
            true => std::task::Poll::Ready(()),
            false => std::task::Poll::Pending,
        }
    })
    .await;
    answers.into_iter().flatten().collect()
}

/// Runs one read of a group. The first poll writes the whole request.
async fn run_together_read(
    client: &ClientWrapper,
    read: TogetherRead<'_>,
) -> Result<CountedRows, AttemptError> {
    let rows = client
        .query_raw(
            &read.prepared,
            metered_iter(read.values.iter().copied(), read.sent),
        )
        .await
        .map_err(at(Stage::RunByName))?;
    read_rows(rows, read.sql, read.read)
        .await
        .map_err(at(Stage::Run))
}

/// The prepared form of the text `sql` on the connection of `client`: of its cache, or
/// prepared now.
pub(crate) async fn prepared_text(
    client: &ClientWrapper,
    sql: &str,
    parameter_types: &[ParameterType],
) -> Result<Statement, AttemptError> {
    let postgres_types = InlineTypes::from_parameter_types(parameter_types);
    client
        .prepare_typed_cached(sql, &postgres_types)
        .await
        .map_err(at(Stage::Prepare))
}

/// The prepared form of `statement` on the connection of `client`: of its
/// cache, or prepared now. For the connection that holds the form of a
/// follower ([`query_rows_with_follower`]).
pub(crate) async fn prepared_form(
    client: &ClientWrapper,
    statement: &BoundStatement<'_>,
) -> Result<Statement, AttemptError> {
    client
        .prepare_typed_cached(statement.statement().sql(), &statement.postgres_types())
        .await
        .map_err(at(Stage::Prepare))
}

/// Runs a dynamically constructed query (such as a leaf-targeted statement
/// naming a validated [`crate::db::SqlIdentifier`]) using the unnamed
/// statement protocol so one-off leaf names do not accumulate in the
/// connection's prepared statement cache. Reads every row and the count of
/// the command.
#[compiled_once]
pub(crate) async fn query_rows_unnamed(
    client: &ClientWrapper,
    sql: &str,
    parameter_types: &[ParameterType],
    values: &[&dyn SizedValue],
    sent: &ParameterBytes,
    read: &LargestRow,
) -> Result<CountedRows, AttemptError> {
    assert_eq!(
        parameter_types.len(),
        values.len(),
        "unnamed query parameter type count ({}) differs from bound values ({})",
        parameter_types.len(),
        values.len(),
    );
    let rows = client
        .query_typed_raw(
            sql,
            metered_iter(values.iter().copied(), sent)
                .zip(parameter_types.iter().map(|kind| kind.postgres_type())),
        )
        .await
        .map_err(at(Stage::Run))?;
    read_rows(rows, sql, read).await.map_err(at(Stage::Run))
}

/// What a run of a leaf statement takes from the prepared leaf statements of
/// its connection, and what it hands back for them.
pub(crate) struct LeafRun<'a> {
    /// The statement that the connection holds prepared for the text, when
    /// it holds one.
    pub held: Option<Statement>,
    /// Empty before the run. A run that prepares the statement itself puts
    /// it here, for the connection to hold.
    pub prepared: &'a OnceLock<Statement>,
}

/// Runs a statement whose text names a leaf, as a prepared statement of the
/// connection: with `leaf.held`, or, when the connection holds none, with a
/// statement that this run prepares first and puts into `leaf.prepared`.
/// Reads every row and the count of the command.
///
/// Only for [`StatementProtocol::PreparedPerConnection`]: PgBouncer
/// transaction mode carries no named statement ([`query_rows_unnamed`]).
///
/// Errors: at [`Stage::Prepare`] the statement did not run and
/// `leaf.prepared` is empty. At [`Stage::Run`] a statement that this run
/// prepared is in `leaf.prepared`: it is valid on the connection.
#[compiled_once]
pub(crate) async fn query_rows_leaf(
    client: &ClientWrapper,
    leaf: LeafRun<'_>,
    sql: &str,
    parameter_types: &[ParameterType],
    values: &[&dyn SizedValue],
    sent: &ParameterBytes,
    read: &LargestRow,
) -> Result<CountedRows, AttemptError> {
    assert_eq!(
        parameter_types.len(),
        values.len(),
        "leaf query parameter type count ({}) differs from bound values ({})",
        parameter_types.len(),
        values.len(),
    );
    let statement = match leaf.held {
        Some(held) => held,
        None => {
            let postgres_types = InlineTypes::from_parameter_types(parameter_types);
            let prepared = client
                .prepare_typed(sql, &postgres_types)
                .await
                .map_err(at(Stage::Prepare))?;
            // This run is the only writer of the slot, so the slot is empty.
            let _already_set = leaf.prepared.set(prepared.clone());
            prepared
        }
    };
    let rows = client
        .query_raw(&statement, metered_iter(values.iter().copied(), sent))
        .await
        .map_err(at(Stage::RunByName))?;
    read_rows(rows, sql, read).await.map_err(at(Stage::Run))
}

/// Runs `begin_sql` (simple query) and then the already-prepared leaf query
/// `prepared` in one pipeline: both are written to the connection before an
/// answer of either is read, `begin_sql` first. The server opens the
/// transaction and then runs `prepared` inside it.
///
/// Returns `Err(begin_err)` when `begin_sql` fails, or `Ok(query_result)`
/// when `begin_sql` opened the transaction and `prepared` produced
/// `query_result`.
pub(crate) async fn begin_and_query_rows_leaf(
    client: &ClientWrapper,
    begin_sql: &str,
    prepared: &Statement,
    (sql, parameter_types, values): (&str, &[ParameterType], &[&dyn SizedValue]),
    sent: &ParameterBytes,
    read: &LargestRow,
) -> Result<Result<CountedRows, AttemptError>, AttemptError> {
    assert_eq!(
        parameter_types.len(),
        values.len(),
        "leaf query parameter type count ({}) differs from bound values ({})",
        parameter_types.len(),
        values.len(),
    );
    let run_query = async {
        let rows = client
            .query_raw(prepared, metered_iter(values.iter().copied(), sent))
            .await
            .map_err(at(Stage::RunByName))?;
        read_rows(rows, sql, read).await.map_err(at(Stage::Run))
    };
    // `biased`: the first poll of `run_command` writes `BEGIN` before
    // `run_query` writes Bind, Execute, and Sync for the leaf query.
    let (begin_res, query_res) = tokio::join!(
        biased;
        run_command(client, begin_sql),
        run_query,
    );
    begin_res?;
    Ok(query_res)
}

/// Runs a statement as [`query_rows_unnamed`] and keeps the first `most` rows
/// of its answer ([`keep_first`]), with the count of its command.
pub(crate) async fn query_first_rows_unnamed(
    client: &ClientWrapper,
    sql: &str,
    parameters: &[(ParameterType, &dyn SizedValue)],
    most: usize,
    sent: &ParameterBytes,
    read: &LargestRow,
) -> Result<CountedFirstRows, AttemptError> {
    let postgres_types = parameters
        .iter()
        .map(|(parameter_type, _value)| parameter_type.postgres_type());
    let rows = client
        .query_typed_raw(
            sql,
            metered_iter(parameters.iter().map(|(_type, value)| *value), sent).zip(postgres_types),
        )
        .await
        .map_err(at(Stage::Run))?;
    let mut rows = std::pin::pin!(rows);
    let first = keep_first(rows.as_mut(), most, |row| read.record(row))
        .await
        .map_err(at(Stage::Run))?;
    let count = CommandCount::of_command(sql, rows.rows_affected());
    Ok(CountedFirstRows { first, count })
}

async fn execute_typed_values(
    client: &ClientWrapper,
    sql: &str,
    parameter_types: &[ParameterType],
    values: &[&dyn SizedValue],
    sent: &ParameterBytes,
) -> Result<u64, AttemptError> {
    if values.len() <= INLINE_PARAM_SLOTS {
        let first_room = total_first_room(values);
        let metered: [MeteredValue<'_>; INLINE_PARAM_SLOTS] = std::array::from_fn(|index| {
            let value = values.get(index).copied().unwrap_or(&UNUSED_PARAM);
            let room = if index == 0 {
                RoomFirst::Bytes(first_room)
            } else {
                RoomFirst::MadeByTheFirstValue
            };
            MeteredValue {
                value,
                meter: sent,
                room,
            }
        });
        let typed: [(&(dyn ToSql + Sync), Type); INLINE_PARAM_SLOTS] =
            std::array::from_fn(|index| {
                let ty = parameter_types
                    .get(index)
                    .copied()
                    .map_or(Type::BOOL, ParameterType::postgres_type);
                (as_parameter(&metered[index]), ty)
            });
        return client
            .execute_typed(sql, &typed[..values.len()])
            .await
            .map_err(at(Stage::Run));
    }
    let metered: Vec<MeteredValue<'_>> = metered_iter(values.iter().copied(), sent).collect();
    let typed: Vec<(&(dyn ToSql + Sync), Type)> = metered
        .iter()
        .map(as_parameter)
        .zip(parameter_types.iter().map(|kind| kind.postgres_type()))
        .collect();
    client
        .execute_typed(sql, &typed)
        .await
        .map_err(at(Stage::Run))
}

/// Runs a dynamically constructed statement using the unnamed statement
/// protocol and reads the count of affected rows. The bytes that the driver
/// encodes for the parameter values add to `sent`.
pub(crate) async fn execute_count_unnamed(
    client: &ClientWrapper,
    sql: &str,
    parameter_types: &[ParameterType],
    values: &[&dyn SizedValue],
    sent: &ParameterBytes,
) -> Result<u64, AttemptError> {
    assert_eq!(
        parameter_types.len(),
        values.len(),
        "unnamed execute parameter type count ({}) differs from bound values ({})",
        parameter_types.len(),
        values.len(),
    );
    execute_typed_values(client, sql, parameter_types, values, sent).await
}

/// Runs a statement and reads the count of affected rows. The bytes that the
/// driver encodes for the parameter values add to `sent`.
#[compiled_once]
pub(crate) async fn execute_count(
    client: &ClientWrapper,
    protocol: StatementProtocol,
    statement: &BoundStatement<'_>,
    sent: &ParameterBytes,
) -> Result<u64, AttemptError> {
    let sql = statement.statement().sql();
    match protocol {
        StatementProtocol::UnnamedOnly => {
            execute_typed_values(
                client,
                sql,
                statement.statement().parameter_types(),
                statement.values(),
                sent,
            )
            .await
        }
        StatementProtocol::PreparedPerConnection => {
            let prepared = client
                .prepare_typed_cached(sql, &statement.postgres_types())
                .await
                .map_err(at(Stage::Prepare))?;
            client
                .execute_raw(&prepared, statement.metered_iter(sent))
                .await
                .map_err(at(Stage::RunByName))
        }
    }
}

/// Runs one command with the simple query protocol: `BEGIN`, `COMMIT`,
/// `ROLLBACK`, the text of a [`SqlScript`], or the text of a
/// [`crate::db::PartitionDdl`]. A command has no parameter, so nothing is
/// prepared, also under PgBouncer transaction mode.
pub(crate) async fn run_command(client: &ClientWrapper, sql: &str) -> Result<(), AttemptError> {
    client.batch_execute(sql).await.map_err(at(Stage::Run))
}

#[cfg(test)]
mod tests {
    use super::*;

    static TWO_PARAMETERS: TypedStatement = TypedStatement::new(
        "two_parameters",
        "SELECT $1::text, $2::int8",
        &[ParameterType::Text, ParameterType::Int8],
    );

    /// Each row that the read does not keep is dropped before the next one is
    /// read, so the read holds at most the rows that it keeps and one more.
    #[tokio::test]
    async fn a_read_of_the_first_rows_counts_every_row_and_holds_no_later_one() {
        use std::cell::Cell;
        use std::rc::Rc;

        let alive = Rc::new(());
        let most_alive = Cell::new(0);
        let rows = futures::stream::iter((0..100).map(|_row| Ok::<_, ()>(Rc::clone(&alive))));
        let first = keep_first(rows, 10, |_row| {
            // `alive` itself is not a row.
            most_alive.set(most_alive.get().max(Rc::strong_count(&alive) - 1));
        })
        .await
        .expect("the stream has no error");
        assert_eq!((first.rows.len(), first.answered), (10, 100));
        assert_eq!(most_alive.get(), 11);
    }

    #[test]
    fn a_script_keeps_its_name_and_text() {
        const SCRIPT: SqlScript = SqlScript::new(
            "two_statements",
            "CREATE TABLE a (x int); CREATE TABLE b (y int);",
        );
        assert_eq!(SCRIPT.name(), "two_statements");
        assert_eq!(
            SCRIPT.sql(),
            "CREATE TABLE a (x int); CREATE TABLE b (y int);"
        );
        let shown = format!("{SCRIPT:?}");
        assert!(shown.contains("two_statements"), "{shown}");
        assert!(!shown.contains("CREATE TABLE"), "{shown}");
    }

    #[test]
    fn the_first_word_of_a_command_is_read_behind_comments_and_parentheses() {
        for (sql, word) in [
            ("SELECT 1", "SELECT"),
            ("  \n\tupdate orders SET paid = true", "update"),
            ("-- pay\nUPDATE orders SET paid = true", "UPDATE"),
            ("/* pay */ UPDATE orders SET paid = true", "UPDATE"),
            ("/* a /* b */ c */ -- d\r\n DELETE FROM orders", "DELETE"),
            ("/* a /*/ b */ c */ DELETE FROM orders", "DELETE"),
            ("/***/ /* \u{e9} */ SELECT 1", "SELECT"),
            ("((SELECT 1) UNION (SELECT 2))", "SELECT"),
            ("; ;COMMIT", "COMMIT"),
            ("/* no end", ""),
            ("-- no command", ""),
            ("", ""),
        ] {
            assert_eq!(next_word(sql).0, word, "{sql}");
        }
    }

    #[test]
    fn the_words_of_a_command_are_compared_one_by_one() {
        for (sql, words, starts) in [
            ("PREPARE TRANSACTION 'x'", "PREPARE TRANSACTION", true),
            (
                "prepare/* a */\n-- b\ntransaction 'x'",
                "PREPARE TRANSACTION",
                true,
            ),
            (
                "PREPARE find_order AS SELECT 1",
                "PREPARE TRANSACTION",
                false,
            ),
            ("PREPARE", "PREPARE TRANSACTION", false),
            ("PREPARE TRANSACTION 'x'", "PREPARE", true),
            ("COMMITTED", "COMMIT", false),
        ] {
            assert_eq!(starts_with_words(sql, words), starts, "{sql}");
        }
    }

    #[test]
    fn a_command_that_counted_no_row_has_the_count_zero() {
        for sql in [
            "UPDATE orders SET n = 1",
            "/* pay */ update orders SET n = 1",
            "WITH paid AS (SELECT 1) DELETE FROM orders",
            "(SELECT 1) EXCEPT (SELECT 1)",
        ] {
            let count = CommandCount::of_command(sql, Some(0));
            assert_eq!(count, CommandCount::Rows(0), "{sql}");
        }
    }

    /// The driver gives zero for these commands too.
    #[test]
    fn a_command_with_no_count_is_not_a_count_of_zero() {
        for sql in [
            "CREATE TABLE orders (n bigint)",
            "SHOW work_mem",
            "SET jit = off",
        ] {
            let count = CommandCount::of_command(sql, Some(0));
            assert_eq!(count, CommandCount::NoCount, "{sql}");
        }
        assert_eq!(CommandCount::of_command("", None), CommandCount::NoCount);
    }

    #[test]
    fn a_number_above_zero_is_the_count_of_each_command() {
        for sql in [
            "UPDATE orders SET n = 1",
            "CREATE TABLE copies AS TABLE orders",
        ] {
            let count = CommandCount::of_command(sql, Some(3));
            assert_eq!(count, CommandCount::Rows(3), "{sql}");
        }
    }

    #[test]
    fn binding_in_order_keeps_the_declared_types() {
        let name = "queue".to_owned();
        let count: i64 = 3;
        let bound = TWO_PARAMETERS.bind().value(&name).value(&count).finish();
        assert_eq!(&*bound.postgres_types(), &[Type::TEXT, Type::INT8]);
        let meter = ParameterBytes::default();
        assert_eq!(bound.metered_iter(&meter).len(), 2);
        assert_eq!(bound.statement().name(), "two_parameters");
    }

    #[test]
    fn bind_metered_iter_and_postgres_types_make_zero_heap_allocs_up_to_inline_limit() {
        static FIVE_PARAMETERS: TypedStatement = TypedStatement::new(
            "five_parameters",
            "SELECT $1::text, $2::int8, $3::int4, $4::bool, $5::text",
            &[
                ParameterType::Text,
                ParameterType::Int8,
                ParameterType::Int4,
                ParameterType::Bool,
                ParameterType::Text,
            ],
        );
        let a = "alpha";
        let b: i64 = 10;
        let c: i32 = 20;
        let d = true;
        let e = "beta";
        let meter = ParameterBytes::default();

        let before =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        let bound = FIVE_PARAMETERS
            .bind()
            .value(&a)
            .value(&b)
            .value(&c)
            .value(&d)
            .value(&e)
            .finish();
        let types = bound.postgres_types();
        assert_eq!(types.len(), 5);
        let mut count = 0usize;
        for item in bound.metered_iter(&meter) {
            let _ = std::hint::black_box(item);
            count += 1;
        }
        let after =
            perennial_core_model::model_test_support::allocator::alloc_count_of_this_thread();
        assert_eq!(count, 5);
        assert_eq!(
            after - before,
            0,
            "DB-02: binding, metering, and type marshalling for 5 params allocated {} heap blocks (expected 0)",
            after - before,
        );
    }

    #[test]
    fn wide_statement_past_inline_limit_spills_cleanly() {
        static FOURTEEN_PARAMETERS: TypedStatement = TypedStatement::new(
            "fourteen_parameters",
            "SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14",
            &[ParameterType::Int4; 14],
        );
        let v: i32 = 7;
        let mut binder = FOURTEEN_PARAMETERS.bind();
        for _ in 0..14 {
            binder = binder.value(&v);
        }
        let bound = binder.finish();
        assert_eq!(bound.values().len(), 14);
        assert_eq!(bound.postgres_types().len(), 14);
        let meter = ParameterBytes::default();
        assert_eq!(bound.metered_iter(&meter).count(), 14);
    }

    /// Each metered value adds the bytes of its encoding, as the driver
    /// writes it into the Bind message: the text bytes, 8 for an int8, none
    /// for a NULL.
    #[test]
    fn the_meter_counts_the_encoded_bytes_of_each_value() {
        static THREE_PARAMETERS: TypedStatement = TypedStatement::new(
            "three_parameters",
            "SELECT $1::text, $2::int8, $3::text",
            &[
                ParameterType::Text,
                ParameterType::Int8,
                ParameterType::Text,
            ],
        );
        let text = "x".repeat(1_000);
        let count: i64 = 3;
        let null: Option<&str> = None;
        let bound = THREE_PARAMETERS
            .bind()
            .value(&text)
            .value(&count)
            .value(&null)
            .finish();
        let meter = ParameterBytes::default();
        let mut out = BytesMut::new();
        for (value, ty) in bound
            .metered_iter(&meter)
            .zip(bound.postgres_types().iter())
        {
            let _is_null = value
                .to_sql_checked(ty, &mut out)
                .expect("each value encodes as its declared type");
        }
        assert_eq!(meter.encoded().size_bytes(), 1_008);
        assert_eq!(out.len(), 1_008);
    }

    /// A value whose type the declared type refuses writes nothing and
    /// counts nothing.
    /// The buffer of the driver as the values of a statement find it: the length of
    /// a value stands there before the value, and more messages follow the last one.
    #[test]
    fn the_first_value_makes_the_room_of_the_whole_statement() {
        let (large, small, text) = (vec![1_u8; 100_000], 2_i32, "after the large value");
        let types = [Type::BYTEA, Type::INT4, Type::TEXT];
        let values: [&dyn SizedValue; 3] = [&large, &small, &text];
        let meter = ParameterBytes::default();
        let metered = metered_iter(values.into_iter(), &meter);

        let mut out = BytesMut::new();
        let mut after_the_first = None;
        for (value, ty) in metered.zip(&types) {
            out.extend_from_slice(&[0; VALUE_LENGTH_BYTES]);
            let _null = value.to_sql_checked(ty, &mut out).expect("it encodes");
            let _capacity = after_the_first.get_or_insert(out.capacity());
        }
        out.extend_from_slice(&[0; BYTES_AFTER_THE_VALUES]);

        assert_eq!(Some(out.capacity()), after_the_first, "it grew once");
        assert_eq!(out.capacity(), out.len(), "the room is exact");
    }

    #[test]
    fn a_value_refused_by_its_type_counts_nothing() {
        let meter = ParameterBytes::default();
        let wrong: i32 = 7;
        let metered = MeteredValue {
            value: &wrong,
            meter: &meter,
            room: RoomFirst::MadeByTheFirstValue,
        };
        let mut out = BytesMut::new();
        let refused = metered.to_sql_checked(&Type::TEXT, &mut out);
        assert!(refused.is_err(), "an int4 does not encode as text");
        assert_eq!(meter.encoded().size_bytes(), 0);
    }

    #[test]
    #[should_panic(expected = "does not encode as int8")]
    fn a_value_of_the_wrong_type_is_a_defect() {
        let name = "queue".to_owned();
        let wrong: i32 = 3;
        let _bound = TWO_PARAMETERS.bind().value(&name).value(&wrong).finish();
    }

    #[test]
    #[should_panic(expected = "declares 2 parameters and 1 were bound")]
    fn a_missing_value_is_a_defect() {
        let name = "queue".to_owned();
        let _bound = TWO_PARAMETERS.bind().value(&name).finish();
    }

    #[test]
    #[should_panic(expected = "$3 has no declared type")]
    fn an_extra_value_is_a_defect() {
        let name = "queue".to_owned();
        let count: i64 = 3;
        let _bound = TWO_PARAMETERS
            .bind()
            .value(&name)
            .value(&count)
            .value(&count)
            .finish();
    }

    #[test]
    fn every_parameter_type_maps_to_its_driver_type() {
        let all = [
            ParameterType::Bool,
            ParameterType::Int2,
            ParameterType::Int4,
            ParameterType::Int8,
            ParameterType::Float4,
            ParameterType::Float8,
            ParameterType::Text,
            ParameterType::Bytea,
            ParameterType::Uuid,
            ParameterType::Json,
            ParameterType::Jsonb,
            ParameterType::Timestamptz,
            ParameterType::BoolArray,
            ParameterType::Int2Array,
            ParameterType::Int4Array,
            ParameterType::Int8Array,
            ParameterType::Float8Array,
            ParameterType::TextArray,
            ParameterType::ByteaArray,
            ParameterType::UuidArray,
            ParameterType::TimestamptzArray,
            ParameterType::JsonbArray,
        ];
        for parameter_type in all {
            let driver_name = parameter_type.postgres_type().name().to_owned();
            let expected = match parameter_type.sql_name().strip_suffix("[]") {
                Some(element) => format!("_{element}"),
                None => parameter_type.sql_name().to_owned(),
            };
            assert_eq!(driver_name, expected, "{parameter_type:?}");
        }
    }
}

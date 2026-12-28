//! One core statement in a transaction that the caller owns (Python
//! `rerun_task_in_async(connection, ...)`: the core builds each statement, and the
//! caller's connection runs it, so all of it commits or rolls back with the
//! caller's own writes).
//!
//! - [`CallerStatement`]: a frozen core statement, its parameter values and
//!   its result columns. Its SQL text is positional (`$1`, `$2`, ...) with a
//!   cast on each parameter, and every value and column has a built-in type
//!   ([`CallerType`]), so the caller's driver infers nothing and needs no
//!   type extension.
//! - [`CallerTransaction`]: the two methods a transaction needs, to run one
//!   such statement and give its result in the shape that the statement
//!   declares ([`RowShape`], [`CallerResult`]), and to classify its driver
//!   error by SQLSTATE ([`SqlStateOf`]). The Rust client implements it for
//!   `tokio_postgres::Transaction` and `sqlx::Transaction<'_, Postgres>`.
//!   The core's own [`Transaction`] implements it here, so the core's own
//!   path needs no adapter.
//!
//! Nothing here commits: the caller commits or rolls back.

use std::future::Future;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{one_row, RowDecodeError};
use crate::core::defaults::{BATCH_ITEM_MAXIMUM, WAIT_MEMBER_MAXIMUM};
use crate::db::{
    NotSentCause, ParameterBinder, ParameterType, Row, StatementFailure, Transaction,
    TypedStatement, UnknownOutcomeCause, WorkDeadline, IN_FAILED_SQL_TRANSACTION,
};

/// The types a caller statement binds and reads: built-in PostgreSQL types
/// that every driver encodes and decodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallerType {
    Bool,
    Int2,
    Int4,
    Int8,
    Text,
    Bytea,
    Uuid,
    Timestamptz,
    Int2Array,
    Int4Array,
    Int8Array,
    TextArray,
    ByteaArray,
    UuidArray,
    TimestamptzArray,
}

/// The most elements of one array value of a caller statement: the longest
/// list that any call binds is a wait of [`WAIT_MEMBER_MAXIMUM`] members.
pub const CALLER_ARRAY_ELEMENTS_MAXIMUM: usize = WAIT_MEMBER_MAXIMUM;

impl CallerType {
    /// The SQL name, as the casts of the statement text spell it.
    pub fn sql_name(self) -> &'static str {
        self.parameter_type().sql_name()
    }

    fn parameter_type(self) -> ParameterType {
        match self {
            Self::Bool => ParameterType::Bool,
            Self::Int2 => ParameterType::Int2,
            Self::Int4 => ParameterType::Int4,
            Self::Int8 => ParameterType::Int8,
            Self::Text => ParameterType::Text,
            Self::Bytea => ParameterType::Bytea,
            Self::Uuid => ParameterType::Uuid,
            Self::Timestamptz => ParameterType::Timestamptz,
            Self::Int2Array => ParameterType::Int2Array,
            Self::Int4Array => ParameterType::Int4Array,
            Self::Int8Array => ParameterType::Int8Array,
            Self::TextArray => ParameterType::TextArray,
            Self::ByteaArray => ParameterType::ByteaArray,
            Self::UuidArray => ParameterType::UuidArray,
            Self::TimestamptzArray => ParameterType::TimestamptzArray,
        }
    }

    /// The caller type of a parameter type, or `None` for a type that a
    /// caller statement does not use (floats, JSON, bool and JSON arrays).
    fn of_parameter(parameter: ParameterType) -> Option<Self> {
        match parameter {
            ParameterType::Bool => Some(Self::Bool),
            ParameterType::Int2 => Some(Self::Int2),
            ParameterType::Int4 => Some(Self::Int4),
            ParameterType::Int8 => Some(Self::Int8),
            ParameterType::Text => Some(Self::Text),
            ParameterType::Bytea => Some(Self::Bytea),
            ParameterType::Uuid => Some(Self::Uuid),
            ParameterType::Timestamptz => Some(Self::Timestamptz),
            ParameterType::Int2Array => Some(Self::Int2Array),
            ParameterType::Int4Array => Some(Self::Int4Array),
            ParameterType::Int8Array => Some(Self::Int8Array),
            ParameterType::TextArray => Some(Self::TextArray),
            ParameterType::ByteaArray => Some(Self::ByteaArray),
            ParameterType::UuidArray => Some(Self::UuidArray),
            ParameterType::TimestamptzArray => Some(Self::TimestamptzArray),
            ParameterType::Float4
            | ParameterType::Float8
            | ParameterType::Json
            | ParameterType::Jsonb
            | ParameterType::BoolArray
            | ParameterType::Float8Array
            | ParameterType::JsonbArray => None,
        }
    }
}

/// One value of a parameter or of a result column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StatementValue {
    Bool(bool),
    Int2(i16),
    Int4(i32),
    Int8(i64),
    Text(String),
    Bytea(Vec<u8>),
    Uuid(Uuid),
    Timestamptz(DateTime<Utc>),
    Int2Array(Vec<i16>),
    Int4Array(Vec<i32>),
    Int8Array(Vec<i64>),
    TextArray(Vec<String>),
    ByteaArray(Vec<Vec<u8>>),
    UuidArray(Vec<Uuid>),
    TimestamptzArray(Vec<DateTime<Utc>>),
    /// SQL `NULL` of this type.
    Null(CallerType),
}

impl StatementValue {
    /// The type of the value.
    pub fn caller_type(&self) -> CallerType {
        match self {
            Self::Bool(_) => CallerType::Bool,
            Self::Int2(_) => CallerType::Int2,
            Self::Int4(_) => CallerType::Int4,
            Self::Int8(_) => CallerType::Int8,
            Self::Text(_) => CallerType::Text,
            Self::Bytea(_) => CallerType::Bytea,
            Self::Uuid(_) => CallerType::Uuid,
            Self::Timestamptz(_) => CallerType::Timestamptz,
            Self::Int2Array(_) => CallerType::Int2Array,
            Self::Int4Array(_) => CallerType::Int4Array,
            Self::Int8Array(_) => CallerType::Int8Array,
            Self::TextArray(_) => CallerType::TextArray,
            Self::ByteaArray(_) => CallerType::ByteaArray,
            Self::UuidArray(_) => CallerType::UuidArray,
            Self::TimestamptzArray(_) => CallerType::TimestamptzArray,
            Self::Null(value_type) => *value_type,
        }
    }

    /// The number of elements of an array value, or `None` for a value that
    /// is not an array. Pure.
    pub fn array_elements(&self) -> Option<usize> {
        match self {
            Self::Int2Array(values) => Some(values.len()),
            Self::Int4Array(values) => Some(values.len()),
            Self::Int8Array(values) => Some(values.len()),
            Self::TextArray(values) => Some(values.len()),
            Self::ByteaArray(values) => Some(values.len()),
            Self::UuidArray(values) => Some(values.len()),
            Self::TimestamptzArray(values) => Some(values.len()),
            Self::Bool(_)
            | Self::Int2(_)
            | Self::Int4(_)
            | Self::Int8(_)
            | Self::Text(_)
            | Self::Bytea(_)
            | Self::Uuid(_)
            | Self::Timestamptz(_)
            | Self::Null(_) => None,
        }
    }
}

/// One result column of a caller statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CallerColumn {
    pub name: &'static str,
    pub value_type: CallerType,
}

/// Why the core cannot build a caller statement: a defect of the core code
/// that builds it. Each names the statement.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CallerStatementRefused {
    #[error("statement `{statement}` declares {declared} parameters; {given} values were given")]
    CountMismatch {
        statement: &'static str,
        declared: usize,
        given: usize,
    },
    #[error("statement `{statement}` parameter ${position} is {declared}; the value is {given:?}")]
    TypeMismatch {
        statement: &'static str,
        position: usize,
        declared: &'static str,
        given: CallerType,
    },
    #[error(
        "statement `{statement}` parameter ${position} is {declared}, which a caller statement \
         does not use"
    )]
    UnsupportedType {
        statement: &'static str,
        position: usize,
        declared: &'static str,
    },
    #[error("statement `{statement}` names ${position}, which it does not declare")]
    UndeclaredParameter {
        statement: &'static str,
        position: usize,
    },
    #[error(
        "statement `{statement}` parameter ${position} is an array of {given} elements; an \
         array has at most {CALLER_ARRAY_ELEMENTS_MAXIMUM}"
    )]
    ArrayTooLong {
        statement: &'static str,
        position: usize,
        given: usize,
    },
}

/// The most rows that a statement of a caller transaction gives.
pub const CALLER_ROWS_MAXIMUM: usize = BATCH_ITEM_MAXIMUM;

/// Why a row bound is refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a caller statement gives at most {CALLER_ROWS_MAXIMUM} rows; the bound is {given}")]
pub struct RowBoundRefused {
    pub given: usize,
}

/// The most rows that a statement may give: 1 to [`CALLER_ROWS_MAXIMUM`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowBound(u16);

impl RowBound {
    /// The bound `rows`.
    ///
    /// Errors: [`RowBoundRefused`] for 0 or more than [`CALLER_ROWS_MAXIMUM`].
    pub fn new(rows: usize) -> Result<Self, RowBoundRefused> {
        match u16::try_from(rows) {
            Ok(small) if small >= 1 && usize::from(small) <= CALLER_ROWS_MAXIMUM => Ok(Self(small)),
            Ok(_) | Err(_) => Err(RowBoundRefused { given: rows }),
        }
    }

    /// The bound as a count.
    pub const fn get(self) -> usize {
        self.0 as usize
    }
}

/// How many rows a statement gives: declared by the statement, so the bound
/// is in the statement and not in a loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowShape {
    /// A write: the count of rows affected only.
    NoRows,
    /// Exactly one row.
    One,
    /// 0 to n rows.
    AtMost(RowBound),
}

/// The rows of a statement of shape [`RowShape::AtMost`]: at most its bound.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundedRows(Vec<CallerRow>);

impl BoundedRows {
    /// The rows `rows` of a statement with the bound `bound`.
    ///
    /// Errors: [`CallerRowRefused::MoreRowsThanBound`] when there are more.
    pub fn new(
        statement: &'static str,
        bound: RowBound,
        rows: Vec<CallerRow>,
    ) -> Result<Self, CallerRowRefused> {
        match rows.len() > bound.get() {
            true => Err(CallerRowRefused::MoreRowsThanBound {
                statement,
                bound: bound.get(),
                given: rows.len(),
            }),
            false => Ok(Self(rows)),
        }
    }

    /// The rows, in the order of the statement.
    pub fn rows(&self) -> &[CallerRow] {
        &self.0
    }
}

/// What a statement gave, in the shape that it declared.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerResult {
    /// [`RowShape::NoRows`]: the count of rows affected.
    Affected(u64),
    /// [`RowShape::One`]: the row.
    One(CallerRow),
    /// [`RowShape::AtMost`]: the rows.
    Rows(BoundedRows),
}

impl CallerResult {
    /// The result itself when it has the shape that `statement` declares.
    ///
    /// Errors: [`CallerRowRefused::ResultOfAnotherShape`] when a driver gave
    /// another shape, and [`CallerRowRefused::MoreRowsThanBound`] when it
    /// gave more rows than the bound.
    pub fn in_shape_of(
        self,
        statement: &CallerStatement,
    ) -> Result<CallerResult, CallerRowRefused> {
        let declared = statement.shape();
        match (&self, declared) {
            (CallerResult::Affected(_), RowShape::NoRows)
            | (CallerResult::One(_), RowShape::One) => Ok(self),
            (CallerResult::Rows(rows), RowShape::AtMost(bound)) => {
                match rows.rows().len() > bound.get() {
                    true => Err(CallerRowRefused::MoreRowsThanBound {
                        statement: statement.name(),
                        bound: bound.get(),
                        given: rows.rows().len(),
                    }),
                    false => Ok(self),
                }
            }
            (CallerResult::Affected(_) | CallerResult::One(_) | CallerResult::Rows(_), _) => {
                Err(CallerRowRefused::ResultOfAnotherShape {
                    statement: statement.name(),
                    declared,
                })
            }
        }
    }
}

/// One core statement for a transaction that the caller owns: the frozen
/// statement, one value per parameter, and the result columns in order.
/// Frozen once built.
#[derive(Debug, Clone)]
pub struct CallerStatement {
    name: &'static str,
    /// The statement as the core declared it, for the core's own path.
    statement: TypedStatement,
    sql: String,
    named_sql: String,
    parameters: Vec<StatementValue>,
    columns: &'static [CallerColumn],
    shape: RowShape,
}

/// Two caller statements are equal when their name, text, values and
/// columns are: the frozen statement is named by its name and text.
impl PartialEq for CallerStatement {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name
            && self.sql == other.sql
            && self.parameters == other.parameters
            && self.columns == other.columns
            && self.shape == other.shape
    }
}

impl Eq for CallerStatement {}

impl CallerStatement {
    /// `statement` with `parameters`, read as `columns`, giving exactly one
    /// row ([`RowShape::One`]).
    ///
    /// Errors: as [`CallerStatement::with_shape`].
    pub fn new(
        statement: &TypedStatement,
        parameters: Vec<StatementValue>,
        columns: &'static [CallerColumn],
    ) -> Result<Self, CallerStatementRefused> {
        Self::with_shape(statement, parameters, columns, RowShape::One)
    }

    /// `statement` with `parameters`, read as `columns`, giving its result in
    /// the shape `shape`.
    ///
    /// Errors: [`CallerStatementRefused`] when the values do not fit the
    /// declared parameters (count, then type, in order), when a declared
    /// type is not a [`CallerType`], when an array has more than
    /// [`CALLER_ARRAY_ELEMENTS_MAXIMUM`] elements, or when the text names a
    /// parameter it does not declare.
    pub fn with_shape(
        statement: &TypedStatement,
        parameters: Vec<StatementValue>,
        columns: &'static [CallerColumn],
        shape: RowShape,
    ) -> Result<Self, CallerStatementRefused> {
        let declared = statement.parameter_types();
        if declared.len() != parameters.len() {
            return Err(CallerStatementRefused::CountMismatch {
                statement: statement.name(),
                declared: declared.len(),
                given: parameters.len(),
            });
        }
        for (index, (declared, value)) in declared.iter().zip(&parameters).enumerate() {
            let position = index + 1;
            match CallerType::of_parameter(*declared) {
                None => {
                    return Err(CallerStatementRefused::UnsupportedType {
                        statement: statement.name(),
                        position,
                        declared: declared.sql_name(),
                    })
                }
                Some(expected) if expected != value.caller_type() => {
                    return Err(CallerStatementRefused::TypeMismatch {
                        statement: statement.name(),
                        position,
                        declared: declared.sql_name(),
                        given: value.caller_type(),
                    })
                }
                Some(_) => {}
            }
            if let Some(given) = value.array_elements() {
                if given > CALLER_ARRAY_ELEMENTS_MAXIMUM {
                    return Err(CallerStatementRefused::ArrayTooLong {
                        statement: statement.name(),
                        position,
                        given,
                    });
                }
            }
        }
        let sql = positional_sql(statement)?;
        let named_sql = named_bind_sql(statement)?;
        Ok(Self {
            name: statement.name(),
            statement: statement.clone(),
            sql,
            named_sql,
            parameters,
            columns,
            shape,
        })
    }

    /// The statement's name, for errors and logs.
    pub fn name(&self) -> &'static str {
        self.name
    }

    /// The positional SQL text, with a cast on each parameter.
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// The SQL text for a driver with named binds (SQLAlchemy `text()`):
    /// each `$n` is `CAST(:p<n> AS <type>)` ([`named_bind_sql`]); the value of
    /// `:p<n>` is `parameters()[n - 1]` ([`named_bind`]).
    pub fn named_sql(&self) -> &str {
        &self.named_sql
    }

    /// One value per parameter: `$1` is the first.
    pub fn parameters(&self) -> &[StatementValue] {
        &self.parameters
    }

    /// The result columns, in the order of the row.
    pub fn columns(&self) -> &'static [CallerColumn] {
        self.columns
    }

    /// How many rows the statement gives.
    pub fn shape(&self) -> RowShape {
        self.shape
    }
}

/// The text of `statement` with a cast on each `$n` that has none, outside
/// quoted literals and quoted identifiers: `$1` becomes `$1::uuid`. Pure.
///
/// Errors: [`CallerStatementRefused::UndeclaredParameter`] for a `$n` past
/// the declared parameters, or `$0`.
pub fn positional_sql(statement: &TypedStatement) -> Result<String, CallerStatementRefused> {
    render_parameters(
        statement,
        |position, parameter, cast_follows| match cast_follows {
            true => format!("${position}"),
            false => format!("${position}::{}", parameter.sql_name()),
        },
    )
}

/// The name of the bind of parameter `$position` in [`named_bind_sql`]:
/// `p1` for `$1`.
pub fn named_bind(position: usize) -> String {
    format!("p{position}")
}

/// The text of `statement` for a driver with named binds (SQLAlchemy
/// `text()`): each `$n` outside quoted literals and quoted identifiers becomes
/// `CAST(:p<n> AS <type>)`, so the driver infers no type. A cast that the
/// text writes after `$n` stays and applies to the cast value. Pure.
///
/// Errors: as [`positional_sql`].
pub fn named_bind_sql(statement: &TypedStatement) -> Result<String, CallerStatementRefused> {
    render_parameters(statement, |position, parameter, _cast_follows| {
        format!(
            "CAST(:{} AS {})",
            named_bind(position),
            parameter.sql_name()
        )
    })
}

/// Where a character of a statement text stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TextPart {
    /// SQL code: a `$n` here is a parameter.
    Code,
    /// Inside a quoted literal (`'...'`).
    Literal,
    /// Inside a quoted identifier (`"..."`), such as a schema name that a
    /// configuration chose.
    QuotedIdentifier,
}

impl TextPart {
    /// The part after `character`: a quote opens or closes its own part. A
    /// doubled quote closes and opens again, so it stays inside. Pure.
    fn after(self, character: char) -> TextPart {
        match (self, character) {
            (TextPart::Code, '\'') => TextPart::Literal,
            (TextPart::Code, '"') => TextPart::QuotedIdentifier,
            (TextPart::Literal, '\'') | (TextPart::QuotedIdentifier, '"') => TextPart::Code,
            (part, _) => part,
        }
    }
}

/// The text of `statement` with each `$n` in its code (outside quoted
/// literals and quoted identifiers) replaced by `placeholder(n, declared
/// type, whether "::" follows)`. Pure.
///
/// Errors: [`CallerStatementRefused::UndeclaredParameter`] for a `$n` past
/// the declared parameters, or `$0`.
fn render_parameters(
    statement: &TypedStatement,
    placeholder: impl Fn(usize, ParameterType, bool) -> String,
) -> Result<String, CallerStatementRefused> {
    let sql = statement.sql();
    let declared = statement.parameter_types();
    let mut text = String::with_capacity(sql.len() + declared.len() * 24);
    let mut part = TextPart::Code;
    let mut chars = sql.char_indices().peekable();
    while let Some((index, character)) = chars.next() {
        if part != TextPart::Code || character != '$' {
            part = part.after(character);
            text.push(character);
            continue;
        }
        let start = index + 1;
        let mut end = start;
        while let Some((at, digit)) = chars.peek().copied() {
            if !digit.is_ascii_digit() {
                break;
            }
            end = at + 1;
            let _digit = chars.next();
        }
        if end == start {
            text.push(character);
            continue;
        }
        let position: usize = sql[start..end]
            .parse()
            .expect("a run of ASCII digits reads as a parameter number");
        let parameter = position
            .checked_sub(1)
            .and_then(|slot| declared.get(slot))
            .ok_or(CallerStatementRefused::UndeclaredParameter {
                statement: statement.name(),
                position,
            })?;
        text.push_str(&placeholder(
            position,
            *parameter,
            sql[end..].starts_with("::"),
        ));
    }
    Ok(text)
}

/// The row that a caller's transaction gives for a caller statement: one
/// value per result column, in column order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallerRow {
    values: Vec<StatementValue>,
}

/// Why a row does not fit the columns of its statement: a defect of the
/// adapter that read it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum CallerRowRefused {
    #[error("statement `{statement}` has no result column `{column}`")]
    NoSuchColumn {
        statement: &'static str,
        column: &'static str,
    },
    #[error("statement `{statement}` declares {declared} result columns; the row has {given}")]
    CountMismatch {
        statement: &'static str,
        declared: usize,
        given: usize,
    },
    #[error("statement `{statement}` column `{column}` is {declared:?}; the row holds {given:?}")]
    TypeMismatch {
        statement: &'static str,
        column: &'static str,
        declared: CallerType,
        given: CallerType,
    },
    #[error("statement `{statement}` declares the shape {declared:?}; the driver gave another")]
    ResultOfAnotherShape {
        statement: &'static str,
        declared: RowShape,
    },
    #[error("statement `{statement}` gives at most {bound} rows; the driver gave {given}")]
    MoreRowsThanBound {
        statement: &'static str,
        bound: usize,
        given: usize,
    },
}

impl CallerRow {
    /// A row of `values`, in column order.
    pub fn new(values: Vec<StatementValue>) -> Self {
        Self { values }
    }

    /// The values, in column order.
    pub fn values(&self) -> &[StatementValue] {
        &self.values
    }

    /// The value of `column`, checked against the columns of `statement`.
    ///
    /// Errors: [`CallerRowRefused`] for a column the statement does not
    /// declare, a row with another count of values, or a value of another
    /// type.
    pub fn value(
        &self,
        statement: &CallerStatement,
        column: &'static str,
    ) -> Result<&StatementValue, CallerRowRefused> {
        let columns = statement.columns();
        if columns.len() != self.values.len() {
            return Err(CallerRowRefused::CountMismatch {
                statement: statement.name(),
                declared: columns.len(),
                given: self.values.len(),
            });
        }
        let (index, declared) = columns
            .iter()
            .enumerate()
            .find(|(_, declared)| declared.name == column)
            .ok_or(CallerRowRefused::NoSuchColumn {
                statement: statement.name(),
                column,
            })?;
        let value = &self.values[index];
        match value.caller_type() == declared.value_type {
            true => Ok(value),
            false => Err(CallerRowRefused::TypeMismatch {
                statement: statement.name(),
                column,
                declared: declared.value_type,
                given: value.caller_type(),
            }),
        }
    }
}

/// A transaction that the caller owns. It runs one caller statement and
/// gives its result in the declared shape; it does not commit.
pub trait CallerTransaction: Send {
    /// The error of the caller's driver: the statement failed.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Runs `statement` (its [`CallerStatement::sql`] with its
    /// [`CallerStatement::parameters`]) in this transaction and gives its
    /// result in the shape that [`CallerStatement::shape`] declares, decoded
    /// as the declared column types (SQL `NULL` as [`StatementValue::Null`]).
    /// The core checks the shape of the answer
    /// ([`CallerResult::in_shape_of`]): a driver answer of another shape is
    /// refused there.
    fn run(
        &mut self,
        statement: &CallerStatement,
    ) -> impl Future<Output = Result<CallerResult, Self::Error>> + Send;

    /// The SQLSTATE of a driver error that this transaction gave. Pure: it
    /// reads `error` and runs nothing.
    fn sql_state(error: &Self::Error) -> SqlStateOf;
}

/// Why a text is not a SQLSTATE.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum SqlStateCodeRefused {
    /// The text is not five bytes long.
    #[error("a SQLSTATE has {SQL_STATE_LENGTH} bytes; the text has {given_bytes}")]
    WrongLength { given_bytes: usize },
    /// The byte at `position` (from 0) is not an ASCII digit or an
    /// uppercase letter.
    #[error("byte {position} of a SQLSTATE must be an ASCII digit or an uppercase letter")]
    InvalidByte { position: usize },
}

/// The length of a SQLSTATE.
const SQL_STATE_LENGTH: usize = 5;

/// The length of a SQLSTATE class (its first characters).
const SQL_STATE_CLASS_LENGTH: usize = 2;

/// A five-character PostgreSQL SQLSTATE, such as `42P01`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SqlStateCode([u8; SQL_STATE_LENGTH]);

impl SqlStateCode {
    /// Parse `text`.
    ///
    /// Errors: [`SqlStateCodeRefused`] when `text` is not five ASCII digits
    /// or uppercase letters.
    pub fn parse(text: &str) -> Result<Self, SqlStateCodeRefused> {
        let bytes: [u8; SQL_STATE_LENGTH] =
            text.as_bytes()
                .try_into()
                .map_err(|_| SqlStateCodeRefused::WrongLength {
                    given_bytes: text.len(),
                })?;
        match bytes
            .iter()
            .position(|byte| !(byte.is_ascii_digit() || byte.is_ascii_uppercase()))
        {
            None => Ok(Self(bytes)),
            Some(position) => Err(SqlStateCodeRefused::InvalidByte { position }),
        }
    }

    /// The five characters.
    pub fn as_str(&self) -> &str {
        // Every byte is ASCII, checked by `parse`, the only constructor.
        std::str::from_utf8(&self.0).expect("a SqlStateCode holds ASCII bytes only")
    }

    /// The class: the first two characters (`40` is a serialization failure
    /// or a deadlock, `08` a connection failure).
    pub fn class(&self) -> &str {
        &self.as_str()[..SQL_STATE_CLASS_LENGTH]
    }
}

impl std::fmt::Display for SqlStateCode {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// The stored form is the five characters.
impl serde::Serialize for SqlStateCode {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> serde::Deserialize<'de> for SqlStateCode {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = <String as serde::Deserialize>::deserialize(deserializer)?;
        Self::parse(&text).map_err(serde::de::Error::custom)
    }
}

/// What a driver error says about SQLSTATE.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SqlStateOf {
    /// The server refused the statement with this SQLSTATE.
    Database(SqlStateCode),
    /// The server refused the statement, and the driver gave no SQLSTATE.
    DatabaseCodeAbsent,
    /// The server refused the statement, and the driver's code is not five
    /// ASCII digits or uppercase letters. The caller still holds the driver
    /// error with the text.
    DatabaseCodeMalformed,
    /// The connection of the transaction is gone, and the driver gave no
    /// SQLSTATE: the driver reports its connection closed or broken after
    /// the error. The server rolls back the transaction of a lost
    /// connection.
    ConnectionLost,
    /// The error did not come from a server reply, and the connection is
    /// not known to be gone (encoding, decoding, another driver failure).
    NotADatabaseError,
}

impl SqlStateOf {
    /// The classification of a server error whose driver code text is
    /// `code`. Pure.
    pub fn of_database_error_code(code: Option<&str>) -> Self {
        match code.map(SqlStateCode::parse) {
            Some(Ok(state)) => Self::Database(state),
            Some(Err(_)) => Self::DatabaseCodeMalformed,
            None => Self::DatabaseCodeAbsent,
        }
    }
}

/// Why a caller statement failed on the core's own transaction.
#[derive(Debug, thiserror::Error)]
pub enum OwnTransactionError {
    #[error(transparent)]
    Statement(#[from] StatementFailure),
    #[error(transparent)]
    RowDecode(#[from] RowDecodeError),
}

/// The core's own transaction with the deadline of its unit of work: every
/// statement of the rerun runs within that one deadline.
pub(crate) struct OwnTransaction<'t, 'c> {
    transaction: &'t mut Transaction<'c>,
    deadline: WorkDeadline,
}

impl<'t, 'c> OwnTransaction<'t, 'c> {
    /// `transaction`, whose statements run within `deadline`, the deadline
    /// that its unit built before its checkout.
    pub(crate) fn new(
        transaction: &'t mut Transaction<'c>,
        deadline: WorkDeadline,
    ) -> OwnTransaction<'t, 'c> {
        OwnTransaction {
            transaction,
            deadline,
        }
    }
}

/// The core's own path: its transaction runs the statement with the core's
/// typed parameters (the frozen text, not the cast text: the core's driver
/// sends the types), within the deadline of its unit.
impl CallerTransaction for OwnTransaction<'_, '_> {
    type Error = OwnTransactionError;

    async fn run(
        &mut self,
        statement: &CallerStatement,
    ) -> Result<CallerResult, OwnTransactionError> {
        let mut binder = statement.statement.bind();
        for value in statement.parameters() {
            binder = bind_value(binder, value);
        }
        let bound = binder.finish();
        match statement.shape() {
            RowShape::NoRows => {
                let affected = self.transaction.execute(&bound, self.deadline).await?;
                Ok(CallerResult::Affected(affected))
            }
            RowShape::One => {
                let rows = self.transaction.query(&bound, self.deadline).await?;
                let row = one_row(rows, &statement.statement)?;
                Ok(CallerResult::One(decode_row(&row, statement)?))
            }
            RowShape::AtMost(bound_rows) => {
                let rows = self.transaction.query(&bound, self.deadline).await?;
                let mut decoded = Vec::with_capacity(rows.len().min(bound_rows.get()));
                for row in &rows {
                    decoded.push(decode_row(row, statement)?);
                }
                let bounded =
                    BoundedRows::new(statement.name(), bound_rows, decoded).map_err(|refused| {
                        RowDecodeError::Shape {
                            statement: statement.name(),
                            reason: refused.to_string(),
                        }
                    })?;
                Ok(CallerResult::Rows(bounded))
            }
        }
    }

    fn sql_state(error: &OwnTransactionError) -> SqlStateOf {
        match error {
            OwnTransactionError::Statement(failure) => failure_sql_state(failure),
            OwnTransactionError::RowDecode(_) => SqlStateOf::NotADatabaseError,
        }
    }
}

/// The SQLSTATE of a statement failure that carries a server error; a lost,
/// closed or discarded connection is `ConnectionLost`. A statement that the
/// core did not send because the transaction is aborted has the SQLSTATE that
/// the server gives such a statement: the body of a database step can go on
/// after a failed statement or a refused call. The `NotSentCause::Checkout`
/// arm is `NotADatabaseError` by design: a transaction that runs this
/// statement has passed its checkout.
fn failure_sql_state(failure: &StatementFailure) -> SqlStateOf {
    let database = |code: &str| SqlStateOf::of_database_error_code(Some(code));
    match failure {
        StatementFailure::StatementRefused { cause, .. } => {
            database(cause.server_error().code().code())
        }
        StatementFailure::OutcomeUnknown {
            cause: UnknownOutcomeCause::SessionTerminated(error),
            ..
        } => database(error.code().code()),
        StatementFailure::NotSent {
            cause: NotSentCause::PrepareFailed(error),
            ..
        } => match error.code() {
            Some(code) => database(code.code()),
            None => SqlStateOf::NotADatabaseError,
        },
        StatementFailure::OutcomeUnknown {
            cause: UnknownOutcomeCause::ConnectionLost(_),
            ..
        }
        | StatementFailure::NotSent {
            cause: NotSentCause::ConnectionClosed | NotSentCause::ConnectionDiscarded,
            ..
        } => SqlStateOf::ConnectionLost,
        StatementFailure::NotSent {
            cause: NotSentCause::TransactionAborted { .. },
            ..
        } => database(IN_FAILED_SQL_TRANSACTION),
        StatementFailure::OutcomeUnknown {
            cause:
                UnknownOutcomeCause::DriverFailed(_)
                | UnknownOutcomeCause::NoReplyWithinBound { .. }
                | UnknownOutcomeCause::ReplicationWaitCancelled,
            ..
        }
        | StatementFailure::NotSent {
            cause: NotSentCause::Checkout(_),
            ..
        } => SqlStateOf::NotADatabaseError,
    }
}

static NULL_BOOL: Option<bool> = None;
static NULL_INT2: Option<i16> = None;
static NULL_INT4: Option<i32> = None;
static NULL_INT8: Option<i64> = None;
static NULL_TEXT: Option<String> = None;
static NULL_BYTEA: Option<Vec<u8>> = None;
static NULL_UUID: Option<Uuid> = None;
static NULL_TIMESTAMPTZ: Option<DateTime<Utc>> = None;
static NULL_INT2_ARRAY: Option<Vec<i16>> = None;
static NULL_INT4_ARRAY: Option<Vec<i32>> = None;
static NULL_INT8_ARRAY: Option<Vec<i64>> = None;
static NULL_TEXT_ARRAY: Option<Vec<String>> = None;
static NULL_BYTEA_ARRAY: Option<Vec<Vec<u8>>> = None;
static NULL_UUID_ARRAY: Option<Vec<Uuid>> = None;
static NULL_TIMESTAMPTZ_ARRAY: Option<Vec<DateTime<Utc>>> = None;

/// Bind one value with the Rust type of its caller type.
fn bind_value<'a>(binder: ParameterBinder<'a>, value: &'a StatementValue) -> ParameterBinder<'a> {
    match value {
        StatementValue::Bool(value) => binder.value(value),
        StatementValue::Int2(value) => binder.value(value),
        StatementValue::Int4(value) => binder.value(value),
        StatementValue::Int8(value) => binder.value(value),
        StatementValue::Text(value) => binder.value(value),
        StatementValue::Bytea(value) => binder.value(value),
        StatementValue::Uuid(value) => binder.value(value),
        StatementValue::Timestamptz(value) => binder.value(value),
        StatementValue::Int2Array(value) => binder.value(value),
        StatementValue::Int4Array(value) => binder.value(value),
        StatementValue::Int8Array(value) => binder.value(value),
        StatementValue::TextArray(value) => binder.value(value),
        StatementValue::ByteaArray(value) => binder.value(value),
        StatementValue::UuidArray(value) => binder.value(value),
        StatementValue::TimestamptzArray(value) => binder.value(value),
        StatementValue::Null(CallerType::Bool) => binder.value(&NULL_BOOL),
        StatementValue::Null(CallerType::Int2) => binder.value(&NULL_INT2),
        StatementValue::Null(CallerType::Int4) => binder.value(&NULL_INT4),
        StatementValue::Null(CallerType::Int8) => binder.value(&NULL_INT8),
        StatementValue::Null(CallerType::Text) => binder.value(&NULL_TEXT),
        StatementValue::Null(CallerType::Bytea) => binder.value(&NULL_BYTEA),
        StatementValue::Null(CallerType::Uuid) => binder.value(&NULL_UUID),
        StatementValue::Null(CallerType::Timestamptz) => binder.value(&NULL_TIMESTAMPTZ),
        StatementValue::Null(CallerType::Int2Array) => binder.value(&NULL_INT2_ARRAY),
        StatementValue::Null(CallerType::Int4Array) => binder.value(&NULL_INT4_ARRAY),
        StatementValue::Null(CallerType::Int8Array) => binder.value(&NULL_INT8_ARRAY),
        StatementValue::Null(CallerType::TextArray) => binder.value(&NULL_TEXT_ARRAY),
        StatementValue::Null(CallerType::ByteaArray) => binder.value(&NULL_BYTEA_ARRAY),
        StatementValue::Null(CallerType::UuidArray) => binder.value(&NULL_UUID_ARRAY),
        StatementValue::Null(CallerType::TimestamptzArray) => binder.value(&NULL_TIMESTAMPTZ_ARRAY),
    }
}

/// Decode a row of the core's driver as the declared columns.
///
/// Errors: [`RowDecodeError::Column`] for a column that is missing or of
/// another type.
fn decode_row(row: &Row, statement: &CallerStatement) -> Result<CallerRow, RowDecodeError> {
    let mut values = Vec::with_capacity(statement.columns().len());
    for column in statement.columns() {
        values.push(decode_column(row, statement, column)?);
    }
    Ok(CallerRow::new(values))
}

fn decode_column(
    row: &Row,
    statement: &CallerStatement,
    column: &CallerColumn,
) -> Result<StatementValue, RowDecodeError> {
    let refused = |cause| RowDecodeError::Column {
        statement: statement.name(),
        column: column.name,
        cause,
    };
    let null = StatementValue::Null(column.value_type);
    let value = match column.value_type {
        CallerType::Bool => row
            .try_get::<_, Option<bool>>(column.name)
            .map_err(refused)?
            .map(StatementValue::Bool),
        CallerType::Int2 => row
            .try_get::<_, Option<i16>>(column.name)
            .map_err(refused)?
            .map(StatementValue::Int2),
        CallerType::Int4 => row
            .try_get::<_, Option<i32>>(column.name)
            .map_err(refused)?
            .map(StatementValue::Int4),
        CallerType::Int8 => row
            .try_get::<_, Option<i64>>(column.name)
            .map_err(refused)?
            .map(StatementValue::Int8),
        CallerType::Text => row
            .try_get::<_, Option<String>>(column.name)
            .map_err(refused)?
            .map(StatementValue::Text),
        CallerType::Bytea => row
            .try_get::<_, Option<Vec<u8>>>(column.name)
            .map_err(refused)?
            .map(StatementValue::Bytea),
        CallerType::Uuid => row
            .try_get::<_, Option<Uuid>>(column.name)
            .map_err(refused)?
            .map(StatementValue::Uuid),
        CallerType::Timestamptz => row
            .try_get::<_, Option<DateTime<Utc>>>(column.name)
            .map_err(refused)?
            .map(StatementValue::Timestamptz),
        CallerType::Int2Array => row
            .try_get::<_, Option<Vec<i16>>>(column.name)
            .map_err(refused)?
            .map(StatementValue::Int2Array),
        CallerType::Int4Array => row
            .try_get::<_, Option<Vec<i32>>>(column.name)
            .map_err(refused)?
            .map(StatementValue::Int4Array),
        CallerType::Int8Array => row
            .try_get::<_, Option<Vec<i64>>>(column.name)
            .map_err(refused)?
            .map(StatementValue::Int8Array),
        CallerType::TextArray => row
            .try_get::<_, Option<Vec<String>>>(column.name)
            .map_err(refused)?
            .map(StatementValue::TextArray),
        CallerType::ByteaArray => row
            .try_get::<_, Option<Vec<Vec<u8>>>>(column.name)
            .map_err(refused)?
            .map(StatementValue::ByteaArray),
        CallerType::UuidArray => row
            .try_get::<_, Option<Vec<Uuid>>>(column.name)
            .map_err(refused)?
            .map(StatementValue::UuidArray),
        CallerType::TimestamptzArray => row
            .try_get::<_, Option<Vec<DateTime<Utc>>>>(column.name)
            .map_err(refused)?
            .map(StatementValue::TimestamptzArray),
    };
    Ok(value.unwrap_or(null))
}

/// The result column of a caller statement that may write a task: the id of
/// the caller's transaction, `pg_current_xact_id_if_assigned()` read as
/// `bigint`, NULL when the transaction has none. The function in the FROM
/// clause runs before the select list, so a statement that wrote has an id.
pub(crate) const CALLER_TRANSACTION_COLUMN: &str = "caller_transaction_id";

/// The id of a transaction that the caller owns: its `xid8`, read as
/// `bigint`. Frozen.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct CallerTransactionId(i64);

impl CallerTransactionId {
    /// Constructs a caller transaction id from PostgreSQL's `pg_current_xact_id()::text::bigint`.
    pub(crate) const fn from_i64(id: i64) -> Self {
        Self(id)
    }

    /// The id as the statement of the commit watch binds it.
    pub(crate) fn as_i64(self) -> i64 {
        self.0
    }

    /// The id `id`, for a test that builds a row or a watch by hand.
    #[cfg(test)]
    pub(crate) fn for_test(id: i64) -> Self {
        Self(id)
    }
}

/// The id in the column [`CALLER_TRANSACTION_COLUMN`] of `row`:
/// `Some` for a transaction with an id, `None` for one without.
///
/// Errors: [`CallerRowRefused`] when `statement` has no such column, or the
/// row does not fit the columns of `statement`.
pub(crate) fn caller_transaction(
    statement: &CallerStatement,
    row: &CallerRow,
) -> Result<Option<CallerTransactionId>, CallerRowRefused> {
    match row.value(statement, CALLER_TRANSACTION_COLUMN)? {
        StatementValue::Int8(id) => Ok(Some(CallerTransactionId(*id))),
        StatementValue::Null(_) => Ok(None),
        other @ (StatementValue::Bool(_)
        | StatementValue::Int2(_)
        | StatementValue::Int4(_)
        | StatementValue::Text(_)
        | StatementValue::Bytea(_)
        | StatementValue::Uuid(_)
        | StatementValue::Timestamptz(_)
        | StatementValue::Int2Array(_)
        | StatementValue::Int4Array(_)
        | StatementValue::Int8Array(_)
        | StatementValue::TextArray(_)
        | StatementValue::ByteaArray(_)
        | StatementValue::UuidArray(_)
        | StatementValue::TimestamptzArray(_)) => Err(CallerRowRefused::TypeMismatch {
            statement: statement.name(),
            column: CALLER_TRANSACTION_COLUMN,
            declared: CallerType::Int8,
            given: other.caller_type(),
        }),
    }
}

/// What the caller's transaction owes at its commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OwedAtCommit {
    /// The statements owe notices (`perennial_owe_notice`) in the caller's
    /// transaction `0`: the doorbells of the runs that they wrote, the
    /// arrival of a limited run ([`RunsToArrive`]), or the
    /// relay notice of the command that they held. A drain sends them after
    /// its commit.
    Notices(CallerTransactionId),
    /// The statements owe no notice in `perennial_notice_outbox`: they wrote
    /// no run that a notice announces and held no command, or they wrote an
    /// outbox row of a separate app database, whose relay wakes by its own
    /// notice or poll.
    Nothing,
}

/// Whether the statements wrote a limited run that a worker arrives at its run
/// limit (state 7): a run of a caller's transaction, which takes no place of
/// its limit before the commit, or a delayed run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RunsToArrive {
    /// They did. The transaction owes the notice of an arrival: a worker reads
    /// the due time of the run at it, and arrives the run when it is due.
    SomeWait,
    /// They did not.
    NoneWaits,
}

impl RunsToArrive {
    /// Of `runs_in_state_7`, the written runs that wait for their arrival. Pure.
    pub(crate) fn among<R>(mut runs_in_state_7: impl Iterator<Item = R>) -> Self {
        match runs_in_state_7.next() {
            Some(_first) => Self::SomeWait,
            None => Self::NoneWaits,
        }
    }
}

/// The answer of a call in a transaction that the caller owns, with what
/// that transaction owes at its commit. Only the dispatch of a call in the
/// caller's transaction (`operations::caller::dispatch_caller`) gives the
/// answer out: it starts the watch that sends the owed notices once the
/// caller's transaction commits. A call on a transaction that the core
/// commits itself (a database step) gives the answer out with
/// [`CallerCommit::committed_by_the_core`]. Frozen.
#[must_use = "dispatch_caller gives the answer and watches the caller's commit"]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallerCommit<T> {
    answer: T,
    owed: OwedAtCommit,
}

impl<T> CallerCommit<T> {
    /// `answer`, whose transaction owes `owed` at its commit.
    pub(crate) fn new(answer: T, owed: OwedAtCommit) -> Self {
        Self { answer, owed }
    }

    /// The answer and what the transaction owes.
    pub(crate) fn into_parts(self) -> (T, OwedAtCommit) {
        (self.answer, self.owed)
    }

    /// The answer of a call on a transaction that the core commits itself
    /// (the transaction of a database step). No caller's commit is watched;
    /// the commit of the database step pokes the notice pump at once.
    pub(crate) fn committed_by_the_core(self) -> T {
        self.answer
    }

    /// The answer converted by `convert`, with what the transaction owes
    /// kept.
    pub(crate) fn map<U>(self, convert: impl FnOnce(T) -> U) -> CallerCommit<U> {
        CallerCommit {
            answer: convert(self.answer),
            owed: self.owed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::AbortedBy;

    /// A SQLSTATE is five digits or uppercase letters; anything else is
    /// refused, and the class is the first two characters.
    #[test]
    fn sql_state_parses_five_valid_characters_only() {
        let state = SqlStateCode::parse("40001").unwrap();
        assert_eq!((state.as_str(), state.class()), ("40001", "40"));
        for text in ["", "4000", "400011", "4000a", "40 01", "abcde", "400\u{e9}"] {
            assert!(SqlStateCode::parse(text).is_err(), "{text:?}");
        }
        // Four characters, five bytes: the length check passes, the byte check
        // refuses the first byte of the two-byte character.
        assert_eq!(
            SqlStateCode::parse("400\u{e9}"),
            Err(SqlStateCodeRefused::InvalidByte { position: 3 })
        );
        assert_eq!(
            SqlStateCode::parse("abcde"),
            Err(SqlStateCodeRefused::InvalidByte { position: 0 })
        );
        assert_eq!(
            SqlStateCode::parse("4000a"),
            Err(SqlStateCodeRefused::InvalidByte { position: 4 })
        );
    }

    /// Each outcome of the code text has its own variant.
    #[test]
    fn database_error_code_text_maps_to_its_variant() {
        assert_eq!(
            SqlStateOf::of_database_error_code(Some("42883")),
            SqlStateOf::Database(SqlStateCode::parse("42883").unwrap())
        );
        assert_eq!(
            SqlStateOf::of_database_error_code(Some("bad")),
            SqlStateOf::DatabaseCodeMalformed
        );
        assert_eq!(
            SqlStateOf::of_database_error_code(None),
            SqlStateOf::DatabaseCodeAbsent
        );
    }

    /// The core's own transaction: a row decode failure is no server reply.
    #[test]
    fn own_transaction_row_decode_failure_is_not_a_database_error() {
        let error = OwnTransactionError::RowDecode(RowDecodeError::NoRow { statement: "s" });
        assert_eq!(
            <OwnTransaction<'_, '_> as CallerTransaction>::sql_state(&error),
            SqlStateOf::NotADatabaseError
        );
    }

    /// The core's own transaction: a closed or discarded connection is a
    /// lost connection, the one variant after which every client retries the
    /// whole transaction.
    #[test]
    fn own_transaction_closed_connection_is_a_lost_connection() {
        for cause in [
            NotSentCause::ConnectionClosed,
            NotSentCause::ConnectionDiscarded,
        ] {
            let error = OwnTransactionError::Statement(StatementFailure::NotSent {
                statement: "s",
                cause,
            });
            assert_eq!(
                <OwnTransaction<'_, '_> as CallerTransaction>::sql_state(&error),
                SqlStateOf::ConnectionLost
            );
        }
    }

    /// The transaction of a database step: a statement that the core does not
    /// send because the transaction is aborted answers as PostgreSQL answers a
    /// statement of an aborted transaction.
    #[test]
    fn own_transaction_aborted_before_has_the_sqlstate_of_the_server() {
        let refused_statement = AbortedBy::Statement {
            name: "earlier",
            state: SqlStateOf::of_database_error_code(Some("23505")),
        };
        for by in [refused_statement, AbortedBy::RefusedCall] {
            let error = OwnTransactionError::Statement(StatementFailure::NotSent {
                statement: "s",
                cause: NotSentCause::TransactionAborted { by },
            });
            assert_eq!(
                <OwnTransaction<'_, '_> as CallerTransaction>::sql_state(&error),
                SqlStateOf::of_database_error_code(Some("25P02"))
            );
        }
    }

    static READ: TypedStatement = TypedStatement::new(
        "caller_read",
        "SELECT outcome, task_id FROM some_function($1, $2, 'a $3 in a literal', $3::bigint)",
        &[
            ParameterType::Uuid,
            ParameterType::Text,
            ParameterType::Int8,
        ],
    );

    static COLUMNS: [CallerColumn; 2] = [
        CallerColumn {
            name: "outcome",
            value_type: CallerType::Text,
        },
        CallerColumn {
            name: "task_id",
            value_type: CallerType::Uuid,
        },
    ];

    fn read_values() -> Vec<StatementValue> {
        vec![
            StatementValue::Uuid(Uuid::nil()),
            StatementValue::Null(CallerType::Text),
            StatementValue::Int8(7),
        ]
    }

    /// Each parameter gets its cast; a cast already written and a `$n` in a
    /// quoted literal stay as they are.
    #[test]
    fn the_positional_text_casts_each_parameter_once() {
        assert_eq!(
            positional_sql(&READ),
            Ok(
                "SELECT outcome, task_id FROM some_function($1::uuid, $2::text, \
                 'a $3 in a literal', $3::bigint)"
                    .to_owned()
            )
        );
    }

    /// The named-bind text casts each bind; a cast already written stays
    /// after it, and a `$n` in a quoted literal stays as it is.
    #[test]
    fn the_named_text_binds_and_casts_each_parameter() {
        assert_eq!(
            named_bind_sql(&READ),
            Ok(
                "SELECT outcome, task_id FROM some_function(CAST(:p1 AS uuid), \
                 CAST(:p2 AS text), 'a $3 in a literal', CAST(:p3 AS int8)::bigint)"
                    .to_owned()
            )
        );
        assert_eq!(named_bind(3), "p3");
        let built = CallerStatement::new(&READ, read_values(), &COLUMNS).expect("the values fit");
        assert!(built.named_sql().contains("CAST(:p1 AS uuid)"));
    }

    // Deferred to task-path phase (reads rerun_first_statement from operations).
    #[cfg(any())]
    #[test]
    fn the_rerun_source_read_renders_positionally() {
        let read = super::super::operations::rerun_first_statement();
        let text = positional_sql(read).expect("the statement declares its parameters");
        assert!(
            text.ends_with("FROM perennial_rerun_source_read($1::uuid, $2::text)"),
            "{text}"
        );
    }

    #[test]
    fn a_statement_with_values_that_fit_is_built() {
        let built = CallerStatement::new(&READ, read_values(), &COLUMNS).expect("the values fit");
        assert_eq!(built.name(), "caller_read");
        assert_eq!(built.parameters(), read_values().as_slice());
        assert_eq!(built.columns(), &COLUMNS);
        assert!(built.sql().contains("$1::uuid"));
    }

    #[test]
    fn values_that_do_not_fit_are_refused_with_the_statement() {
        assert_eq!(
            CallerStatement::new(&READ, vec![StatementValue::Uuid(Uuid::nil())], &COLUMNS),
            Err(CallerStatementRefused::CountMismatch {
                statement: "caller_read",
                declared: 3,
                given: 1,
            })
        );
        let mut wrong = read_values();
        wrong[1] = StatementValue::Int4(1);
        assert_eq!(
            CallerStatement::new(&READ, wrong, &COLUMNS),
            Err(CallerStatementRefused::TypeMismatch {
                statement: "caller_read",
                position: 2,
                declared: "text",
                given: CallerType::Int4,
            })
        );
    }

    #[test]
    fn a_json_parameter_is_not_a_caller_type() {
        static JSON: TypedStatement =
            TypedStatement::new("json", "SELECT $1", &[ParameterType::Jsonb]);
        assert_eq!(
            CallerStatement::new(&JSON, vec![StatementValue::Null(CallerType::Text)], &[]),
            Err(CallerStatementRefused::UnsupportedType {
                statement: "json",
                position: 1,
                declared: "jsonb",
            })
        );
    }

    /// A `$n` inside a quoted identifier (a schema name that a configuration
    /// chose, quotes doubled) is a part of the name, not a parameter; a quote
    /// of one kind inside a part of the other kind does not end that part.
    #[test]
    fn a_dollar_number_in_a_quoted_identifier_stays_as_it_is() {
        let statement = TypedStatement::with_text(
            "quoted_schema",
            "INSERT INTO \"app$1 \"\"x'$2\".outbox (id, note) VALUES ($1, 'say \"$2\"')".to_owned(),
            &[ParameterType::Uuid],
        );
        assert_eq!(
            positional_sql(&statement),
            Ok(
                "INSERT INTO \"app$1 \"\"x'$2\".outbox (id, note) VALUES ($1::uuid, 'say \"$2\"')"
                    .to_owned()
            )
        );
        assert_eq!(
            named_bind_sql(&statement),
            Ok("INSERT INTO \"app$1 \"\"x'$2\".outbox (id, note) \
                 VALUES (CAST(:p1 AS uuid), 'say \"$2\"')"
                .to_owned())
        );
    }

    #[test]
    fn a_parameter_the_statement_does_not_declare_is_refused() {
        static PAST: TypedStatement =
            TypedStatement::new("past", "SELECT $1, $2", &[ParameterType::Bool]);
        assert_eq!(
            positional_sql(&PAST),
            Err(CallerStatementRefused::UndeclaredParameter {
                statement: "past",
                position: 2,
            })
        );
    }

    #[test]
    fn a_row_value_is_read_by_column_and_checked() {
        let built = CallerStatement::new(&READ, read_values(), &COLUMNS).expect("the values fit");
        let row = CallerRow::new(vec![
            StatementValue::Text("INSERTED".to_owned()),
            StatementValue::Uuid(Uuid::nil()),
        ]);
        assert_eq!(
            row.value(&built, "outcome"),
            Ok(&StatementValue::Text("INSERTED".to_owned()))
        );
        assert_eq!(
            row.value(&built, "missing"),
            Err(CallerRowRefused::NoSuchColumn {
                statement: "caller_read",
                column: "missing",
            })
        );
        let wrong = CallerRow::new(vec![
            StatementValue::Int4(1),
            StatementValue::Uuid(Uuid::nil()),
        ]);
        assert_eq!(
            wrong.value(&built, "outcome"),
            Err(CallerRowRefused::TypeMismatch {
                statement: "caller_read",
                column: "outcome",
                declared: CallerType::Text,
                given: CallerType::Int4,
            })
        );
        let short = CallerRow::new(vec![StatementValue::Null(CallerType::Text)]);
        assert_eq!(
            short.value(&built, "outcome"),
            Err(CallerRowRefused::CountMismatch {
                statement: "caller_read",
                declared: 2,
                given: 1,
            })
        );
    }
}

#[cfg(test)]
mod contract_tests;

/// Builds `statement` with a `NULL` of each declared parameter type,
/// `columns` and `shape`, for the tests that check the declared columns of
/// every caller statement against its prepared row. Test only.
#[cfg(test)]
pub(crate) fn with_ignored_parameters(
    statement: &TypedStatement,
    columns: &'static [CallerColumn],
    shape: RowShape,
) -> Result<CallerStatement, CallerStatementRefused> {
    let parameters = statement
        .parameter_types()
        .iter()
        .map(|parameter| {
            let value_type = CallerType::of_parameter(*parameter)
                .expect("a caller statement uses only caller parameter types");
            StatementValue::Null(value_type)
        })
        .collect();
    CallerStatement::with_shape(statement, parameters, columns, shape)
}

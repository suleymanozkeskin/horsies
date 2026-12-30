//! Reads that a transaction sends before their calls come
//! ([`super::Transaction::read_ahead`]).
//!
//! A unit of work that knows its next reads gives them to its transaction. They go to the
//! server in one write, in their order, so together they cost one round trip. The server
//! runs them one after the other, each as a statement of its own: at READ COMMITTED each
//! has its own snapshot, so a read behind a statement that waited for a lock sees what
//! committed before the lock came.
//!
//! The calls stay as they are. The next call with the same text and the same values takes
//! the answer that is here ([`AheadAnswers::next`]). Every other statement of the
//! transaction drops the answers that are left, before it is sent. So no answer is older
//! than a statement of its own transaction that was sent after it, a write above all.
//!
//! The first read that the server refuses ends the transaction on the server, and the reads
//! behind it did not run. The answers before it stand. The next statement that has no
//! answer here gives that refusal, as if it was sent now.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::borrow::Cow;

use bytes::{BufMut, BytesMut};
use tokio_postgres::types::IsNull;

use super::failure::StatementFailure;
use super::sized_value::SizedValue;
use super::statement::{BoundStatement, CountedRows, ParameterType};

/// The length that stands for a null among the encoded values. Source: the Bind message of the
/// PostgreSQL frontend/backend protocol 3.0, which gives each parameter value an Int32 length
/// and defines -1 as the null, with no value bytes behind it.
const NULL_LENGTH: i32 = -1;

/// Where a connection holds the prepared form of a read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PreparedForm {
    /// With the statements of fixed text.
    OfAFixedText,
    /// With the statements whose text names a leaf
    /// ([`super::leaf_statements::LeafStatements`]).
    OfALeaf,
}

/// One read that a transaction sends ahead.
pub(crate) struct AheadRead<'v> {
    pub(super) name: &'static str,
    pub(super) sql: Cow<'static, str>,
    pub(super) parameter_types: &'static [ParameterType],
    pub(super) values: Vec<&'v dyn SizedValue>,
    pub(super) form: PreparedForm,
}

impl<'v> AheadRead<'v> {
    /// The read of a statement of fixed text, as `query_in` runs it.
    pub(crate) fn of(bound: &BoundStatement<'v>) -> Self {
        let statement = bound.statement();
        Self {
            name: statement.name(),
            sql: statement.text(),
            parameter_types: statement.parameter_types(),
            values: bound.values().to_vec(),
            form: PreparedForm::OfAFixedText,
        }
    }

    /// The read of a statement whose text names a leaf, as `query_leaf_in` runs it.
    pub(crate) fn of_leaf(
        name: &'static str,
        sql: String,
        parameter_types: &'static [ParameterType],
        values: Vec<&'v dyn SizedValue>,
    ) -> Self {
        Self {
            name,
            sql: Cow::Owned(sql),
            parameter_types,
            values,
            form: PreparedForm::OfALeaf,
        }
    }
}

/// The values of a statement in the binary format, each after its length. `None`: a value
/// does not encode, so its statement is not sent ahead, and its own call says why. Pure.
fn encoded(parameter_types: &[ParameterType], values: &[&dyn SizedValue]) -> Option<BytesMut> {
    let mut out = BytesMut::new();
    for (parameter_type, value) in parameter_types.iter().zip(values) {
        let length_at = out.len();
        out.put_i32(NULL_LENGTH);
        let begins_at = out.len();
        match value.to_sql_checked(&parameter_type.postgres_type(), &mut out) {
            Ok(IsNull::Yes) => {}
            Ok(IsNull::No) => {
                let length = i32::try_from(out.len() - begins_at).ok()?;
                out[length_at..begins_at].copy_from_slice(&length.to_be_bytes());
            }
            Err(_does_not_encode) => return None,
        }
    }
    Some(out)
}

/// One answer that waits for its call.
struct AheadAnswer {
    sql: Cow<'static, str>,
    values: BytesMut,
    rows: CountedRows,
}

/// What the answers that a transaction read ahead have for its next statement.
pub(super) enum NextAhead {
    /// The answer of this statement. It is taken out.
    Answered(CountedRows),
    /// The server refused a read of the group, so the transaction runs nothing more.
    Failed(StatementFailure),
    /// Nothing: the statement goes to the server. No answer is left here.
    NotRead,
}

/// The answers that a transaction read ahead and that no call took yet.
#[derive(Default)]
pub(super) struct AheadAnswers {
    answers: Vec<AheadAnswer>,
    /// The failure of the read behind the last answer.
    failure: Option<StatementFailure>,
}

impl AheadAnswers {
    /// The answers `answers` of the reads `reads`, in the order of the reads: they end at
    /// the first failure. A read whose values do not encode has no answer here.
    pub(super) fn of(
        reads: Vec<AheadRead<'_>>,
        answers: Vec<Result<CountedRows, StatementFailure>>,
    ) -> Self {
        let mut kept = Self {
            answers: Vec::with_capacity(reads.len()),
            failure: None,
        };
        for (read, answer) in reads.into_iter().zip(answers) {
            match answer {
                Ok(rows) => {
                    if let Some(values) = encoded(read.parameter_types, &read.values) {
                        kept.answers.push(AheadAnswer {
                            sql: read.sql,
                            values,
                            rows,
                        });
                    }
                }
                Err(failure) => kept.failure = Some(failure),
            }
        }
        kept
    }

    fn is_empty(&self) -> bool {
        self.answers.is_empty() && self.failure.is_none()
    }

    /// What is here for the statement `sql` with `values`.
    pub(super) fn next(
        &mut self,
        sql: &str,
        parameter_types: &[ParameterType],
        values: &[&dyn SizedValue],
    ) -> NextAhead {
        if self.is_empty() {
            return NextAhead::NotRead;
        }
        let taken = encoded(parameter_types, values).and_then(|values| {
            self.answers
                .iter()
                .position(|answer| answer.sql == sql && answer.values == values)
        });
        match taken {
            Some(at) => NextAhead::Answered(self.answers.remove(at).rows),
            None => match self.drop_all() {
                Some(failure) => NextAhead::Failed(failure),
                None => NextAhead::NotRead,
            },
        }
    }

    /// Drops every answer, and gives the failure of the group, when a read of it failed.
    pub(super) fn drop_all(&mut self) -> Option<StatementFailure> {
        self.answers.clear();
        self.failure.take()
    }
}

#[cfg(test)]
mod tests {
    use uuid::Uuid;

    use super::*;
    use crate::db::statement::CommandCount;

    const TYPES: [ParameterType; 2] = [ParameterType::Uuid, ParameterType::Int4];

    fn no_rows() -> CountedRows {
        CountedRows {
            rows: Vec::new(),
            count: CommandCount::NoCount,
        }
    }

    fn read<'v>(sql: &str, values: Vec<&'v dyn SizedValue>) -> AheadRead<'v> {
        AheadRead::of_leaf("test_read", sql.to_owned(), &TYPES, values)
    }

    /// A call takes an answer only with the same text and the same values, in any order. A
    /// null and a zero are two values.
    #[test]
    fn an_answer_is_taken_by_the_same_text_and_the_same_values_once() {
        let (id, other, seq) = (Uuid::from_u128(1), Uuid::from_u128(2), 0_i32);
        let null: Option<i32> = None;
        let reads = vec![read("a", vec![&id, &seq]), read("b", vec![&id, &null])];
        let mut ahead = AheadAnswers::of(reads, vec![Ok(no_rows()), Ok(no_rows())]);

        assert!(matches!(
            ahead.next("b", &TYPES, &[&id, &null]),
            NextAhead::Answered(_)
        ));
        assert!(matches!(
            ahead.next("a", &TYPES, &[&id, &seq]),
            NextAhead::Answered(_)
        ));
        assert!(matches!(
            ahead.next("a", &TYPES, &[&id, &seq]),
            NextAhead::NotRead
        ));
        for (sql, values) in [
            ("a", [&other as &dyn SizedValue, &seq as &dyn SizedValue]),
            ("a", [&id, &null]),
            ("c", [&id, &seq]),
        ] {
            let mut ahead = AheadAnswers::of(vec![read("a", vec![&id, &seq])], vec![Ok(no_rows())]);
            assert!(matches!(
                ahead.next(sql, &TYPES, &values),
                NextAhead::NotRead
            ));
            assert!(ahead.is_empty(), "another statement drops the answers");
        }
    }
}

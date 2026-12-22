//! The stored answers of the other-run members of an open wait for all
//! (`horsies_workflow_run_wait_answers`).
//!
//! - Writers: the transaction that answers a member inserts its row (the
//!   frontier that records the wait, when the fact is past the member's token
//!   at the registration; the wake-up that consumes the member's change
//!   notice). The transaction that ends the wait step deletes the rows of the
//!   step, with the open wait row. The end of the run deletes the rows of the
//!   run (in the end function).
//! - Reader: phase 1 reads the positions of the answered members of the run's
//!   one open wait, with the sizes of their answers, by the primary key prefix;
//!   a member with a row is never read again. It loads the answers once: when
//!   every member has one, and their sum fits in the one record of the wait.
//!
//! These functions do not commit; the caller owns the transaction.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::broker::core_rows::{
    column, execute_in, query_in, query_on, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::core::defaults::WAIT_MEMBER_MAXIMUM;
use crate::core::value_codec::STORED_WRAPPER_MAXIMUM;
use crate::db::{ParameterType, PooledConnection, Row, Transaction, TypedStatement, WorkDeadline};
use crate::workflow_engine::durable::journal_state::{StoredChangeAnswer, FRAME_HEADER_BYTES};

static INSERT_WAIT_ANSWER: TypedStatement = TypedStatement::new(
    "durable_waits_insert_member_answer",
    "INSERT INTO horsies.horsies_workflow_run_wait_answers \
         (workflow_run_id, answered_at, step_seq, member, answer) \
     VALUES ($1, $2, $3, $4, $5)",
    &[
        ParameterType::Uuid,
        ParameterType::Timestamptz,
        ParameterType::Int4,
        ParameterType::Int2,
        ParameterType::Bytea,
    ],
);

static LOAD_WAIT_ANSWERS: TypedStatement = TypedStatement::new(
    "durable_waits_load_member_answers",
    "SELECT member, answer FROM horsies.horsies_workflow_run_wait_answers \
     WHERE workflow_run_id = $1 AND step_seq = $2 ORDER BY member",
    &[ParameterType::Uuid, ParameterType::Int4],
);

static LOAD_WAIT_ANSWER_SIZES: TypedStatement = TypedStatement::new(
    "durable_waits_load_member_answer_sizes",
    "SELECT member, octet_length(answer) AS stored_bytes \
     FROM horsies.horsies_workflow_run_wait_answers \
     WHERE workflow_run_id = $1 AND step_seq = $2",
    &[ParameterType::Uuid, ParameterType::Int4],
);

static DELETE_WAIT_ANSWERS_OF_STEPS: TypedStatement = TypedStatement::new(
    "durable_waits_delete_member_answers",
    "DELETE FROM horsies.horsies_workflow_run_wait_answers \
     WHERE workflow_run_id = $1 AND step_seq = ANY($2::int4[])",
    &[ParameterType::Uuid, ParameterType::Int4Array],
);

/// The position of a member in its wait call: `0..WAIT_MEMBER_MAXIMUM`, the
/// range of the `member` column. Only [`MemberPosition::of_index`] makes one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::workflow_engine::durable) struct MemberPosition(i16);

impl MemberPosition {
    /// The position of member `index`; a wait call holds at most
    /// `WAIT_MEMBER_MAXIMUM` members, so a larger index is a defect.
    pub(in crate::workflow_engine::durable) fn of_index(index: usize) -> Result<Self, BrokerError> {
        let in_range = index < WAIT_MEMBER_MAXIMUM;
        match (in_range, i16::try_from(index)) {
            (true, Ok(position)) => Ok(Self(position)),
            (true | false, Ok(_) | Err(_)) => Err(BrokerError::HistoryReadContract(format!(
                "wait member index {index} is outside 0..{WAIT_MEMBER_MAXIMUM}"
            ))),
        }
    }

    pub(in crate::workflow_engine::durable) fn index(self) -> usize {
        usize::from(self.0.unsigned_abs())
    }
}

/// The answered members of one open wait, by position (codec-free stored form).
pub(in crate::workflow_engine::durable) type AnsweredMembers = BTreeMap<usize, StoredChangeAnswer>;

/// The answered members of one open wait, by position, each with the size of
/// its stored answer.
#[derive(Debug, Default, PartialEq, Eq)]
pub(in crate::workflow_engine::durable) struct AnswerSizes(BTreeMap<usize, usize>);

impl AnswerSizes {
    pub(in crate::workflow_engine::durable) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(in crate::workflow_engine::durable) fn contains(&self, member: usize) -> bool {
        self.0.contains_key(&member)
    }

    pub(in crate::workflow_engine::durable) fn insert(
        &mut self,
        member: usize,
        stored_bytes: usize,
    ) {
        let _first = self.0.insert(member, stored_bytes);
    }

    /// Whether the answers can fit in the one record of the wait: the record
    /// holds all that the stored answers hold but the header of each. A caller
    /// asks this before it loads the answers, so it never holds more of them
    /// than one record. Pure.
    ///
    /// Errors: the text that names the size and the bound.
    pub(in crate::workflow_engine::durable) fn fit_in_one_record(&self) -> Result<(), String> {
        let bytes = self.0.values().fold(0_usize, |sum, stored| {
            sum.saturating_add(stored.saturating_sub(FRAME_HEADER_BYTES))
        });
        if bytes > STORED_WRAPPER_MAXIMUM {
            return Err(format!(
                "the answers of its {} members have {bytes} bytes, above STORED_WRAPPER_MAXIMUM \
                 ({STORED_WRAPPER_MAXIMUM})",
                self.0.len()
            ));
        }
        Ok(())
    }
}

/// One answer row to insert.
pub(in crate::workflow_engine::durable) struct MemberAnswerRow<'a> {
    pub workflow_run_id: Uuid,
    pub step_seq: i32,
    pub member: MemberPosition,
    pub answered_at: DateTime<Utc>,
    pub answer: &'a StoredChangeAnswer,
}

fn encode_answer(answer: &StoredChangeAnswer) -> Result<Vec<u8>, BrokerError> {
    answer.encode_member_answer().map_err(|cause| {
        BrokerError::HistoryReadContract(format!("a wait member answer did not encode: {cause}"))
    })
}

fn decode_answer(
    step_seq: i32,
    member: i16,
    bytes: &[u8],
) -> Result<StoredChangeAnswer, BrokerError> {
    StoredChangeAnswer::decode_member_answer(bytes).map_err(|cause| {
        BrokerError::HistoryReadContract(format!(
            "the stored answer of member {member} of wait step {step_seq} is unreadable: {cause}"
        ))
    })
}

/// Inserts the answer row of one member and gives the size of its stored
/// answer. A second answer of one member is a defect (the primary key refuses
/// it).
pub(in crate::workflow_engine::durable) async fn insert_member_answer_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    row: &MemberAnswerRow<'_>,
    deadline: WorkDeadline,
) -> Result<usize, BrokerError> {
    let answer = encode_answer(row.answer)?;
    let statement = INSERT_WAIT_ANSWER
        .bind()
        .value(&row.workflow_run_id)
        .value(&row.answered_at)
        .value(&row.step_seq)
        .value(&row.member.0)
        .value(&answer)
        .finish();
    let _inserted = execute_in(tx, log, &statement, deadline).await?;
    Ok(answer.len())
}

/// Loads the positions of the answered members of one open wait and the sizes
/// of their answers. It reads no value.
pub(in crate::workflow_engine::durable) async fn load_answer_sizes_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    step_seq: i32,
    deadline: WorkDeadline,
) -> Result<AnswerSizes, BrokerError> {
    let statement = LOAD_WAIT_ANSWER_SIZES
        .bind()
        .value(&workflow_run_id)
        .value(&step_seq)
        .finish();
    Ok(answer_sizes_of(
        &query_in(tx, log, &statement, deadline).await?,
    )?)
}

/// As [`load_answer_sizes_in_tx`], in autocommit on `conn`.
pub(super) async fn load_answer_sizes_on(
    conn: &mut PooledConnection,
    log: StatementLog,
    workflow_run_id: Uuid,
    step_seq: i32,
    deadline: WorkDeadline,
) -> Result<AnswerSizes, BrokerError> {
    let statement = LOAD_WAIT_ANSWER_SIZES
        .bind()
        .value(&workflow_run_id)
        .value(&step_seq)
        .finish();
    Ok(answer_sizes_of(
        &query_on(conn, log, &statement, deadline).await?,
    )?)
}

fn answer_sizes_of(rows: &[Row]) -> Result<AnswerSizes, RowDecodeError> {
    let mut sizes = AnswerSizes::default();
    for row in rows {
        let member: i16 = column(row, &LOAD_WAIT_ANSWER_SIZES, "member")?;
        let stored_bytes: i32 = column(row, &LOAD_WAIT_ANSWER_SIZES, "stored_bytes")?;
        sizes.insert(
            usize::from(member.unsigned_abs()),
            usize::try_from(stored_bytes.unsigned_abs()).unwrap_or(usize::MAX),
        );
    }
    Ok(sizes)
}

/// Loads the answered members of one open wait (the primary key prefix).
pub(in crate::workflow_engine::durable) async fn load_member_answers_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    step_seq: i32,
    deadline: WorkDeadline,
) -> Result<AnsweredMembers, BrokerError> {
    let statement = LOAD_WAIT_ANSWERS
        .bind()
        .value(&workflow_run_id)
        .value(&step_seq)
        .finish();
    let rows = query_in(tx, log, &statement, deadline).await?;
    let mut answered = AnsweredMembers::new();
    for row in &rows {
        let member: i16 = column(row, &LOAD_WAIT_ANSWERS, "member")?;
        let bytes: Vec<u8> = column(row, &LOAD_WAIT_ANSWERS, "answer")?;
        let answer = decode_answer(step_seq, member, &bytes)?;
        let _first = answered.insert(usize::from(member.unsigned_abs()), answer);
    }
    Ok(answered)
}

/// Deletes the answer rows of the given wait steps of one run (their steps end).
pub(in crate::workflow_engine::durable) async fn delete_member_answers_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    workflow_run_id: Uuid,
    step_seqs: &[i32],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if step_seqs.is_empty() {
        return Ok(());
    }
    let statement = DELETE_WAIT_ANSWERS_OF_STEPS
        .bind()
        .value(&workflow_run_id)
        .value(&step_seqs)
        .finish();
    let _deleted = execute_in(tx, log, &statement, deadline).await?;
    Ok(())
}

#[cfg(test)]
mod pure_tests {
    use super::*;
    use crate::catalog::{CancelCause, WorkflowRunState};
    use crate::workflow_engine::durable::journal_state::StoredObservedFact;

    #[test]
    fn a_member_position_covers_zero_to_the_member_maximum_minus_one() {
        assert_eq!(MemberPosition::of_index(0).expect("first").index(), 0);
        let last = WAIT_MEMBER_MAXIMUM - 1;
        assert_eq!(MemberPosition::of_index(last).expect("last").index(), last);
        assert!(MemberPosition::of_index(WAIT_MEMBER_MAXIMUM).is_err());
    }

    #[test]
    fn answers_fit_in_one_record_up_to_its_bound_without_their_own_headers() {
        let mut sizes = AnswerSizes::default();
        sizes.insert(0, STORED_WRAPPER_MAXIMUM);
        sizes.insert(1, 2 * FRAME_HEADER_BYTES);
        assert_eq!(sizes.fit_in_one_record(), Ok(()));
        sizes.insert(2, FRAME_HEADER_BYTES + 1);
        let cause = sizes
            .fit_in_one_record()
            .expect_err("one byte above the bound");
        assert!(cause.contains("3 members"), "{cause}");
        assert!(sizes.contains(2) && !sizes.contains(3) && !sizes.is_empty());
    }

    #[test]
    fn a_stored_member_answer_round_trips_and_a_foreign_header_is_unreadable() {
        let answer = StoredChangeAnswer::Observed(StoredObservedFact::WorkflowEnded {
            state: WorkflowRunState::Cancelled,
            ended_at: DateTime::<Utc>::from_timestamp_micros(2_000_000).expect("ts"),
            cancel_cause: Some(CancelCause::CancelledByOperator),
            deadline_cause: None,
            failure: None,
            stored_result: None,
            codec_root: Uuid::from_u128(1),
        });
        let bytes = encode_answer(&answer).expect("encode");
        assert_eq!(decode_answer(4, 1, &bytes).expect("decode"), answer);
        assert!(decode_answer(4, 1, b"HWR1{}").is_err());
        assert!(decode_answer(4, 1, b"HWA1{}").is_err());
    }
}

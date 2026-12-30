//! The stored answers of the other-run members of an open wait for all
//! (`perennial_workflow_run_wait_answers`).
//!
//! - Writers: the transaction that answers a member inserts its row (the
//!   frontier that records the wait, when the fact is past the member's token
//!   at the registration; the wake-up that consumes the member's change
//!   notice). One statement inserts the answers of many members
//!   ([`AnswerInserts`], and [`insert_reply_answers_in_tx`] for replies). The
//!   transaction that ends the wait step deletes the rows of the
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

use crate::broker::contract_breach::ContractBreach;
use crate::broker::core_rows::{
    column, execute_in, query_in, query_on, query_unnamed_in, RowDecodeError, StatementLog,
};
use crate::broker::error::BrokerError;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::core::defaults::{DEFAULT_STORED_VALUE_LIMIT_BYTES, WAIT_MEMBER_MAXIMUM};
use crate::core::value_codec::STORED_WRAPPER_MAXIMUM;
use crate::db::{ParameterType, PooledConnection, Row, Transaction, TypedStatement, WorkDeadline};
use crate::workflow_engine::durable::journal_state::{StoredChangeAnswer, FRAME_HEADER_BYTES};
use crate::workflow_engine::signals::LeftInDatabase;

static INSERT_WAIT_ANSWERS: TypedStatement = TypedStatement::new(
    "durable_waits_insert_member_answers",
    "INSERT INTO perennial.perennial_workflow_run_wait_answers \
         (workflow_run_id, answered_at, step_seq, member, answer) \
     SELECT $1, $2, $3, u.member, u.answer \
     FROM unnest($4::int2[], $5::bytea[]) AS u(member, answer)",
    &[
        ParameterType::Uuid,
        ParameterType::Timestamptz,
        ParameterType::Int4,
        ParameterType::Int2Array,
        ParameterType::ByteaArray,
    ],
);

/// The name of the statement of [`insert_reply_answers_in_tx`].
const INSERT_REPLY_ANSWERS: &str = "durable_waits_insert_reply_answers";

/// The most bytes of answers that one insert sends, but for a single larger answer: one
/// value of the default limit. Engine tuning: a larger bound sends fewer statements and
/// holds more answers in the memory of the worker. No result depends on it.
const INSERT_BYTES_MAXIMUM: usize = DEFAULT_STORED_VALUE_LIMIT_BYTES as usize;

static LOAD_WAIT_ANSWERS: TypedStatement = TypedStatement::new(
    "durable_waits_load_member_answers",
    "SELECT member, answer FROM perennial.perennial_workflow_run_wait_answers \
     WHERE workflow_run_id = $1 AND step_seq = $2 ORDER BY member",
    &[ParameterType::Uuid, ParameterType::Int4],
);

static LOAD_WAIT_ANSWER_SIZES: TypedStatement = TypedStatement::new(
    "durable_waits_load_member_answer_sizes",
    "SELECT member, octet_length(answer) AS stored_bytes \
     FROM perennial.perennial_workflow_run_wait_answers \
     WHERE workflow_run_id = $1 AND step_seq = $2",
    &[ParameterType::Uuid, ParameterType::Int4],
);

static DELETE_WAIT_ANSWERS_OF_STEPS: TypedStatement = TypedStatement::new(
    "durable_waits_delete_member_answers",
    "DELETE FROM perennial.perennial_workflow_run_wait_answers \
     WHERE workflow_run_id = $1 AND step_seq = ANY($2::int4[])",
    &[ParameterType::Uuid, ParameterType::Int4Array],
);

/// The position of a member in its wait call: `0..WAIT_MEMBER_MAXIMUM`, the
/// range of the `member` column. Only [`MemberPosition::of_index`] makes one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::workflow_engine::durable) struct MemberPosition(i16);

impl MemberPosition {
    /// The position of member `index`. Pure.
    ///
    /// Errors: `index` is not below `WAIT_MEMBER_MAXIMUM`, the most members that
    /// a wait call holds.
    pub(in crate::workflow_engine::durable) fn of_index(
        index: usize,
    ) -> Result<Self, ContractBreach> {
        let in_range = index < WAIT_MEMBER_MAXIMUM;
        match (in_range, i16::try_from(index)) {
            (true, Ok(position)) => Ok(Self(position)),
            (true | false, Ok(_) | Err(_)) => Err(ContractBreach::impossible(
                format!("the wait member {index}"),
                format!("a wait call holds the members 0..{WAIT_MEMBER_MAXIMUM}"),
            )),
        }
    }

    pub(in crate::workflow_engine::durable) fn index(self) -> usize {
        usize::from(self.0.unsigned_abs())
    }
}

/// The answered members of one open wait, by position (codec-free stored form).
pub(in crate::workflow_engine::durable) type AnsweredMembers = BTreeMap<usize, StoredChangeAnswer>;

/// The room that the record of a wait for all keeps for each other-run member:
/// the end of its run with no value, its position, and the longer slot numbers
/// of a large record. All three together have less than 100 bytes.
const ROOM_OF_EACH_MEMBER: usize = 128;

/// The most bytes of stored answers that the one record of a wait takes with
/// their values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::workflow_engine::durable) struct RecordRoom(usize);

impl RecordRoom {
    /// The room of a wait on `other_runs` other-run members whose record has at
    /// most `record_maximum` bytes. Each member, and the header of the record,
    /// keeps [`ROOM_OF_EACH_MEMBER`], so the answers of a wait on ends always
    /// fit. Pure.
    pub(in crate::workflow_engine::durable) const fn of(
        other_runs: usize,
        record_maximum: usize,
    ) -> Self {
        let kept = other_runs
            .saturating_add(1)
            .saturating_mul(ROOM_OF_EACH_MEMBER);
        Self(record_maximum.saturating_sub(kept))
    }
}

/// The answered members of one open wait, by position, each with the size of
/// its stored answer, and the running totals of stored bytes and record bytes.
#[derive(Debug, Default, PartialEq, Eq)]
pub(in crate::workflow_engine::durable) struct AnswerSizes {
    by_member: BTreeMap<usize, usize>,
    total_bytes: usize,
    payload_bytes: usize,
}

impl AnswerSizes {
    pub(in crate::workflow_engine::durable) fn is_empty(&self) -> bool {
        self.by_member.is_empty()
    }

    pub(in crate::workflow_engine::durable) fn contains(&self, member: usize) -> bool {
        self.by_member.contains_key(&member)
    }

    pub(in crate::workflow_engine::durable) fn insert(
        &mut self,
        member: usize,
        stored_bytes: usize,
    ) {
        if let Some(previous) = self.by_member.insert(member, stored_bytes) {
            self.total_bytes = self.total_bytes.saturating_sub(previous);
            self.payload_bytes = self
                .payload_bytes
                .saturating_sub(previous.saturating_sub(FRAME_HEADER_BYTES));
        }
        self.total_bytes = self.total_bytes.saturating_add(stored_bytes);
        self.payload_bytes = self
            .payload_bytes
            .saturating_add(stored_bytes.saturating_sub(FRAME_HEADER_BYTES));
    }

    /// `answer` of the member at `member` as the record of the wait holds it
    /// beside the answers that are here, together with its already-encoded
    /// stored bytes. The end of a run whose value has no room gives
    /// [`StoredChangeAnswer::EndedValueTooLarge`]. So the values are taken in
    /// the order in which the ends are read, and the stored copies of one wait
    /// never pass its record. Another answer has no form without its value: it
    /// stays, and [`Self::fit_in_one_record`] finds a sum over the bound.
    ///
    /// Errors: an answer that cannot encode.
    pub(in crate::workflow_engine::durable) fn take_encoded(
        &mut self,
        member: usize,
        answer: StoredChangeAnswer,
        room: RecordRoom,
    ) -> Result<(StoredChangeAnswer, Vec<u8>), ContractBreach> {
        let encoded = encode_answer(&answer)?;
        let (answer, encoded) = match answer.end_without_value() {
            Some(end) if self.total_bytes.saturating_add(encoded.len()) > room.0 => {
                let smaller = encode_answer(&end)?;
                (end, smaller)
            }
            Some(_) | None => (answer, encoded),
        };
        self.insert(member, encoded.len());
        Ok((answer, encoded))
    }

    /// As [`Self::take_encoded`], returning only the accepted answer.
    #[cfg(test)]
    pub(in crate::workflow_engine::durable) fn take(
        &mut self,
        member: usize,
        answer: StoredChangeAnswer,
        room: RecordRoom,
    ) -> Result<StoredChangeAnswer, ContractBreach> {
        self.take_encoded(member, answer, room)
            .map(|(answer, _encoded)| answer)
    }

    /// Whether the answers can fit in the one record of the wait: the record
    /// holds all that the stored answers hold but the header of each. A caller
    /// asks this before it loads the answers, so it never holds more of them
    /// than one record. Pure.
    ///
    /// Errors: the text that names the size and the bound.
    pub(in crate::workflow_engine::durable) fn fit_in_one_record(&self) -> Result<(), String> {
        let bytes = self.payload_bytes;
        if bytes > STORED_WRAPPER_MAXIMUM {
            return Err(format!(
                "the answers of its {} members have {bytes} bytes, above STORED_WRAPPER_MAXIMUM \
                 ({STORED_WRAPPER_MAXIMUM})",
                self.by_member.len()
            ));
        }
        Ok(())
    }
}

/// The open wait step whose members answered, and when.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::workflow_engine::durable) struct AnsweredWait {
    pub workflow_run_id: Uuid,
    pub step_seq: i32,
    pub answered_at: DateTime<Utc>,
}

#[cfg(test)]
thread_local! {
    static ENCODE_ANSWER_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn encode_answer(answer: &StoredChangeAnswer) -> Result<Vec<u8>, ContractBreach> {
    #[cfg(test)]
    ENCODE_ANSWER_CALLS.with(|calls| calls.set(calls.get() + 1));
    answer.encode_member_answer().map_err(answer_did_not_encode)
}

/// The breach of an answer with no stored form: `cause` says why. Pure.
fn answer_did_not_encode(cause: String) -> ContractBreach {
    ContractBreach::does_not_encode("the answer of a wait member", cause)
}

fn decode_answer(
    step_seq: i32,
    member: i16,
    bytes: &[u8],
) -> Result<StoredChangeAnswer, ContractBreach> {
    StoredChangeAnswer::decode_member_answer(bytes).map_err(|cause| {
        ContractBreach::does_not_decode(
            format!("the stored answer of member {member} of wait step {step_seq}"),
            cause,
        )
    })
}

/// Answers of members of one open wait on their way to the database. One statement
/// writes as many as [`INSERT_BYTES_MAXIMUM`] holds. A second answer of one member is a
/// defect (the primary key refuses it).
#[derive(Debug)]
#[must_use = "`finish_in` writes the last answers"]
pub(in crate::workflow_engine::durable) struct AnswerInserts {
    wait: AnsweredWait,
    /// The answers that are not written yet: the member and the stored form of each, at
    /// the same place.
    members: Vec<i16>,
    answers: Vec<Vec<u8>>,
    bytes: usize,
}

impl AnswerInserts {
    /// No answer yet for the members of `wait`. Pure.
    pub(in crate::workflow_engine::durable) const fn of(wait: AnsweredWait) -> Self {
        Self {
            wait,
            members: Vec::new(),
            answers: Vec::new(),
            bytes: 0,
        }
    }

    /// Adds the answer of `member`, and gives the bytes of its stored form. It first
    /// writes the answers that leave no room for this one.
    ///
    /// Errors: the answer does not encode, or a statement failed.
    #[cfg(test)]
    pub(in crate::workflow_engine::durable) async fn add_in(
        &mut self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        member: MemberPosition,
        answer: &StoredChangeAnswer,
        deadline: WorkDeadline,
    ) -> Result<usize, BrokerError> {
        let encoded = encode_answer(answer)?;
        self.add_encoded_in(tx, log, member, encoded, deadline)
            .await
    }

    /// Adds the already-encoded stored answer of `member` without encoding it
    /// again, flushing earlier answers first when adding it would exceed
    /// [`INSERT_BYTES_MAXIMUM`].
    pub(in crate::workflow_engine::durable) async fn add_encoded_in(
        &mut self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        member: MemberPosition,
        encoded: Vec<u8>,
        deadline: WorkDeadline,
    ) -> Result<usize, BrokerError> {
        let stored_bytes = encoded.len();
        if self.bytes.saturating_add(stored_bytes) > INSERT_BYTES_MAXIMUM {
            self.write_in(tx, log, deadline).await?;
        }
        self.bytes = self.bytes.saturating_add(stored_bytes);
        self.members.push(member.0);
        self.answers.push(encoded);
        Ok(stored_bytes)
    }

    /// Writes the answers that are not written yet.
    ///
    /// Errors: the statement failed.
    pub(in crate::workflow_engine::durable) async fn finish_in(
        mut self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        deadline: WorkDeadline,
    ) -> Result<(), BrokerError> {
        self.write_in(tx, log, deadline).await
    }

    async fn write_in(
        &mut self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        deadline: WorkDeadline,
    ) -> Result<(), BrokerError> {
        if self.members.is_empty() {
            return Ok(());
        }
        let statement = INSERT_WAIT_ANSWERS
            .bind()
            .value(&self.wait.workflow_run_id)
            .value(&self.wait.answered_at)
            .value(&self.wait.step_seq)
            .value(&self.members)
            .value(&self.answers)
            .finish();
        let _inserted: u64 = execute_in(tx, log, &statement, deadline).await?;
        self.members.clear();
        self.answers.clear();
        self.bytes = 0;
        Ok(())
    }
}

/// A reply that answers one member. The database writes the stored answer: the bytes
/// `up_to_its_value`, and then the outcome of the step `reply_step_seq` of the receiver.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::workflow_engine::durable) struct ReplyAnswer {
    member: MemberPosition,
    reply_step_seq: i32,
    up_to_its_value: Vec<u8>,
    value: LeftInDatabase,
}

impl ReplyAnswer {
    /// The answer of `member` from the reply step `reply_step_seq`, whose outcome is
    /// `value` in the codec context of the root `codec_root`. Pure.
    ///
    /// Errors: the stored answer is above its bound.
    pub(in crate::workflow_engine::durable) fn of(
        member: MemberPosition,
        reply_step_seq: i32,
        codec_root: Uuid,
        value: LeftInDatabase,
    ) -> Result<Self, BrokerError> {
        let up_to_its_value = StoredChangeAnswer::reply_up_to_its_value(codec_root, value.bytes)
            .map_err(answer_did_not_encode)?;
        Ok(Self {
            member,
            reply_step_seq,
            up_to_its_value,
            value,
        })
    }

    /// The bytes of the stored answer. Pure.
    pub(in crate::workflow_engine::durable) fn stored_bytes(&self) -> usize {
        self.up_to_its_value.len().saturating_add(self.value.bytes)
    }
}

/// Inserts the answers of the members of `wait` whose receiver replied, in one
/// statement; nothing for no reply. `source` is the receiver and the table of its
/// outcomes: the values do not leave the database.
///
/// Errors: the statement failed, or a reply step has no outcome.
pub(in crate::workflow_engine::durable) async fn insert_reply_answers_in_tx(
    tx: &mut Transaction<'_>,
    log: StatementLog,
    wait: AnsweredWait,
    source: (WorkflowRunLocation, &str),
    replies: &[ReplyAnswer],
    deadline: WorkDeadline,
) -> Result<(), BrokerError> {
    if replies.is_empty() {
        return Ok(());
    }
    let (receiver, outcomes_leaf) = source;
    let members: Vec<i16> = replies.iter().map(|reply| reply.member.0).collect();
    let steps: Vec<i32> = replies.iter().map(|reply| reply.reply_step_seq).collect();
    let starts: Vec<&[u8]> = replies
        .iter()
        .map(|reply| reply.up_to_its_value.as_slice())
        .collect();
    let sql = format!(
        "INSERT INTO perennial.perennial_workflow_run_wait_answers \
             (workflow_run_id, answered_at, step_seq, member, answer) \
         SELECT $1, $2, $3, u.member, u.up_to_its_value || o.envelope \
         FROM unnest($6::int2[], $7::int4[], $8::bytea[]) AS u(member, reply_step, up_to_its_value) \
         CROSS JOIN LATERAL ( \
             SELECT e.envelope FROM perennial.{outcomes_leaf} e \
             WHERE e.workflow_run_id = $4 AND e.step_seq = u.reply_step \
               AND e.retention_class_id = $5 \
             OFFSET 0 \
         ) AS o \
         RETURNING member"
    );
    let inserted = query_unnamed_in(
        tx,
        log,
        INSERT_REPLY_ANSWERS,
        &sql,
        &[
            ParameterType::Uuid,
            ParameterType::Timestamptz,
            ParameterType::Int4,
            ParameterType::Uuid,
            ParameterType::Int2,
            ParameterType::Int2Array,
            ParameterType::Int4Array,
            ParameterType::ByteaArray,
        ],
        &[
            &wait.workflow_run_id,
            &wait.answered_at,
            &wait.step_seq,
            &receiver.workflow_run_id,
            &receiver.retention_class_id,
            &members,
            &steps,
            &starts,
        ],
        deadline,
    )
    .await?;
    match inserted.len() == replies.len() {
        true => Ok(()),
        false => Err(ContractBreach::impossible(
            format!(
                "the set of the reply steps of workflow run {}",
                receiver.workflow_run_id
            ),
            format!(
                "{} of {} have an outcome, and a reply writes both in one transaction",
                inserted.len(),
                replies.len()
            ),
        )
        .into()),
    }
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
    use crate::catalog::{CancelCause, DeadlineCause, RunEndKind, WorkflowRunState};
    use crate::workflow_engine::change_waiters::TaskEndOutcome;
    use crate::workflow_engine::durable::journal_state::{
        StoredObservedFact, StoredRecordedWaitAnswer,
    };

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

    /// The end of a member whose task run completed with `bytes` bytes.
    fn completed_with(bytes: usize) -> StoredChangeAnswer {
        StoredChangeAnswer::Observed(StoredObservedFact::TaskEnded {
            outcome: TaskEndOutcome::Completed,
            ended_at: DateTime::<Utc>::from_timestamp_micros(2_000_000).expect("ts"),
            cancel_cause: None,
            deadline_cause: None,
            failure: None,
            stored_result: Some(vec![b'1'; bytes]),
            codec_root: crate::core::value_codec::CodecRoot::task_run(uuid::Uuid::nil()),
        })
    }

    #[test]
    fn a_value_with_no_room_beside_the_answers_before_it_is_left_out_and_the_record_is_in_its_bound(
    ) {
        const RECORD_MAXIMUM: usize = 8192;
        let values = [3000, 3000, 3000, 10];
        let room = RecordRoom::of(values.len(), RECORD_MAXIMUM);
        let mut sizes = AnswerSizes::default();
        let answers: Vec<(usize, StoredChangeAnswer)> = values
            .into_iter()
            .map(completed_with)
            .enumerate()
            .map(|(member, answer)| (member, sizes.take(member, answer, room).expect("a size")))
            .collect();
        let without_value = StoredChangeAnswer::EndedValueTooLarge {
            end: RunEndKind::Completed,
        };
        let expected = [
            completed_with(3000),
            completed_with(3000),
            without_value,
            completed_with(10),
        ];
        assert_eq!(
            answers,
            expected.into_iter().enumerate().collect::<Vec<_>>()
        );
        let record = StoredRecordedWaitAnswer::AllEnded { changes: answers };
        let encoded = record.encode().expect("the answer fits its record");
        assert!(encoded.len() <= RECORD_MAXIMUM, "{} bytes", encoded.len());
        let read = StoredRecordedWaitAnswer::decode(&encoded).expect("the record reads");
        assert_eq!(read, record);
    }

    #[test]
    fn the_ends_of_the_member_maximum_fit_in_a_record_with_room_for_no_value() {
        let members = WAIT_MEMBER_MAXIMUM;
        let record_maximum = (members + 1) * ROOM_OF_EACH_MEMBER;
        let room = RecordRoom::of(members, record_maximum);
        let mut sizes = AnswerSizes::default();
        let expired = StoredChangeAnswer::Observed(StoredObservedFact::WorkflowEnded {
            state: WorkflowRunState::Expired,
            ended_at: DateTime::<Utc>::from_timestamp_micros(2_000_000).expect("ts"),
            cancel_cause: None,
            deadline_cause: Some(DeadlineCause::WorkflowRunDeadlinePassed),
            failure: None,
            stored_result: None,
            codec_root: Uuid::from_u128(1),
        });
        let changes: Vec<(usize, StoredChangeAnswer)> = (0..members)
            .map(|member| {
                let answer = sizes.take(member, expired.clone(), room).expect("a size");
                (member, answer)
            })
            .collect();
        let end = RunEndKind::DeadlinePassed;
        assert_eq!(
            changes.last(),
            Some(&(members - 1, StoredChangeAnswer::EndedValueTooLarge { end }))
        );
        let encoded = StoredRecordedWaitAnswer::AllEnded { changes }
            .encode()
            .expect("the answer fits its record");
        assert!(encoded.len() <= record_maximum, "{} bytes", encoded.len());
    }

    #[test]
    fn a_reply_with_no_room_stays_and_the_sum_names_the_bound() {
        let reply = StoredChangeAnswer::Replied {
            stored_value: vec![b'1'; 100],
            codec_root: Uuid::from_u128(1),
        };
        let mut sizes = AnswerSizes::default();
        let taken = sizes
            .take(0, reply.clone(), RecordRoom::of(1, 0))
            .expect("a size");
        assert_eq!(taken, reply);
        sizes.insert(1, STORED_WRAPPER_MAXIMUM);
        assert!(sizes.fit_in_one_record().is_err());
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

    #[test]
    fn take_encoded_encodes_each_fitting_member_once_and_updates_totals_incrementally() {
        ENCODE_ANSWER_CALLS.with(|calls| calls.set(0));
        let members = 1_000;
        let room = RecordRoom::of(members, STORED_WRAPPER_MAXIMUM);
        let mut sizes = AnswerSizes::default();
        let mut expected_total = 0_usize;
        for member in 0..members {
            let (answer, encoded) = sizes
                .take_encoded(member, completed_with(16), room)
                .expect("fitting member encodes");
            assert_eq!(
                decode_answer(1, i16::try_from(member).expect("i16"), &encoded).expect("decode"),
                answer
            );
            expected_total += encoded.len();
        }
        assert_eq!(ENCODE_ANSWER_CALLS.with(std::cell::Cell::get), members);
        assert_eq!(sizes.total_bytes, expected_total);
        assert_eq!(sizes.fit_in_one_record(), Ok(()));

        // Replacing an existing member updates the running totals accurately.
        let prev = sizes.by_member[&0];
        sizes.insert(0, prev + 32);
        assert_eq!(sizes.total_bytes, expected_total + 32);
    }

    #[test]
    fn take_encoded_re_encodes_only_overflowing_members() {
        const RECORD_MAXIMUM: usize = 8192;
        ENCODE_ANSWER_CALLS.with(|calls| calls.set(0));
        let values = [3000, 3000, 3000, 10];
        let room = RecordRoom::of(values.len(), RECORD_MAXIMUM);
        let mut sizes = AnswerSizes::default();
        let mut encoded_lens = Vec::with_capacity(values.len());
        for (member, bytes) in values.into_iter().enumerate() {
            let (answer, encoded) = sizes
                .take_encoded(member, completed_with(bytes), room)
                .expect("member encodes");
            assert_eq!(
                decode_answer(1, i16::try_from(member).expect("i16"), &encoded).expect("decode"),
                answer
            );
            encoded_lens.push(encoded.len());
        }
        // 3 fitting members (1 encode each) + 1 overflowing member (2 encodes) = 5 total.
        assert_eq!(ENCODE_ANSWER_CALLS.with(std::cell::Cell::get), 5);
        assert_eq!(sizes.total_bytes, encoded_lens.into_iter().sum::<usize>());
    }
}

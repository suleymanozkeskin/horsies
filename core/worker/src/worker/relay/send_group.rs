//! A group of task sends of one outbox page, applied in one transaction.
//!
//! One command alone costs about 17 round trips, whatever its size. The list
//! apply of the sends has the same statements for one item and for many, so a
//! group of commands costs what one command costs.
//!
//! A group commits as a whole or not at all, and it never reports a failure of
//! its own. When it does not commit, its commands go the path of one command (the
//! `pass` module), whose one rule gives each of them its answer or its failure. So
//! a command has the same outcome in a group and alone.
//!
//! The promises of the relay hold as for one command:
//! - The command rows commit in state 2 with the runs, before an outbox row is
//!   deleted. So no command is lost.
//! - The command id is the primary key of the command row. A command that has a
//!   row in state 2 is not applied again, only its outbox row is deleted.
//! - The items of the list have the order of the queue, and a group ends at a
//!   command of another kind. So the calls of one caller's transaction keep their
//!   order.
//! - The list apply takes its locks once for all items, in the lock order of every
//!   send. Applies one after the other in one transaction would not.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::HashSet;
use std::time::Duration;

use uuid::Uuid;

use super::outbox_names::{resolve_task_item, ResolveError};
use super::pass::{end_without_commit, RelayInputs};
use super::registered_names::SendNames;
use super::{call_time, payload_form_of, AppOutboxRow, KnownPayload, PayloadForm};
use perennial_core_db::db::{
    CorePool, IsolationLevel, ParameterType, Transaction, TypedStatement, WorkDeadline,
};
use perennial_core_model::core::defaults::{
    BATCH_ITEM_MAXIMUM, LOCK_NS_APP_OUTBOX_RELAY, STORED_VALUE_MAXIMUM,
};
use perennial_core_model::core::length::postgres_millis_setting;
use perennial_core_store::broker::core_rows::{
    checkout_batch, column, execute_in, one_row, query_in,
};
use perennial_core_store::broker::enqueue_task::{
    apply_send_items_with_lineage_on_tx, AppliedSendBatch, CallLock, SendMode, SendTaskBatchAnswer,
    SendTaskError,
};
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::outbox::call_names::{
    decode_outbox_task_send, decode_outbox_task_send_batch, OutboxTaskItem,
};
use perennial_core_store::broker::outbox::{
    encode_applied_answer, AppOutbox, CallerCommandAnswerCode, CallerCommandKind, OutboxError,
};
use perennial_core_store::broker::owed_notices::NoticePump;
use perennial_core_store::history::enqueue::PreparedTaskSend;

/// The longest wait for one lock in the transaction of a group. Engine tuning:
/// with a longer wait one locked limit key holds up more commands of other callers,
/// and with a shorter one more groups go on one by one. Each command then has its
/// own wait of `RELAY_LOCK_WAIT`, so no value changes an answer.
const GROUP_LOCK_WAIT: Duration = Duration::from_millis(250);

/// As the claim of one slot (`relay_claim_outbox_command_slot`), for the commands
/// `$1` of the kinds `$2`: tries the relay lock of the app database `$4` (namespace
/// `$3`), then inserts the placeholder rows. One row: whether this transaction holds
/// the lock, and the commands whose placeholder it inserted. `$5`: `lock_timeout`.
static CLAIM_OUTBOX_COMMAND_SLOTS: TypedStatement = TypedStatement::new(
    "relay_claim_outbox_command_slots",
    "WITH relay_lock AS MATERIALIZED ( \
         SELECT pg_try_advisory_xact_lock($3, hashtext($4)) AS held \
     ), claimed AS ( \
         INSERT INTO perennial.perennial_caller_commands ( \
             command_id, queued_at, applied_at, kind, state, answer, payload, answer_detail \
         ) \
         SELECT c.command_id, perennial.perennial_now(), NULL, c.kind, 1::smallint, NULL, \
                '\\x00'::bytea, NULL \
         FROM relay_lock CROSS JOIN unnest($1::uuid[], $2::smallint[]) AS c(command_id, kind) \
         WHERE relay_lock.held \
         ON CONFLICT (command_id) DO NOTHING \
         RETURNING command_id \
     ) \
     SELECT relay_lock.held AS relay_lock_held, \
            ARRAY(SELECT command_id FROM claimed) AS claimed, \
            set_config('lock_timeout', $5, true) AS lock_wait \
     FROM relay_lock",
    &[
        ParameterType::UuidArray,
        ParameterType::Int2Array,
        ParameterType::Int4,
        ParameterType::Text,
        ParameterType::Text,
    ],
);

/// The commands of `$1` that an earlier relay applied.
static READ_APPLIED_COMMANDS: TypedStatement = TypedStatement::new(
    "relay_read_applied_commands",
    "SELECT command_id \
     FROM perennial.perennial_caller_commands \
     WHERE command_id = ANY($1) AND state = 2 \
     FOR SHARE",
    &[ParameterType::UuidArray],
);

/// Moves each command `$1[i]` to state 2 with the answer `$2[i]` and `$3[i]`.
static COMPLETE_CALLER_COMMANDS: TypedStatement = TypedStatement::new(
    "relay_complete_caller_commands",
    "UPDATE perennial.perennial_caller_commands c \
     SET state = 2::smallint, \
         applied_at = perennial.perennial_now(), \
         answer = a.answer, \
         answer_detail = a.answer_detail, \
         payload = NULL \
     FROM unnest($1::uuid[], $2::smallint[], $3::bytea[]) \
          AS a(command_id, answer, answer_detail) \
     WHERE c.command_id = a.command_id",
    &[
        ParameterType::UuidArray,
        ParameterType::Int2Array,
        ParameterType::ByteaArray,
    ],
);

/// The kind of a command that can be in a group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SendKind {
    One,
    Batch,
}

impl SendKind {
    /// Pure.
    const fn command_kind(self) -> CallerCommandKind {
        match self {
            Self::One => CallerCommandKind::TaskSend,
            Self::Batch => CallerCommandKind::TaskSendBatch,
        }
    }
}

/// One command of a group: `items` counts its sends in the list of the group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct GroupCommand {
    command_id: Uuid,
    kind: SendKind,
    items: usize,
}

/// Two or more neighbours of an outbox page that are task sends, and their items
/// in queue order.
#[derive(Debug)]
pub(super) struct SendGroup {
    commands: Vec<GroupCommand>,
    items: Vec<OutboxTaskItem>,
}

/// How the transaction of a group ended.
#[derive(Debug)]
pub(super) enum GroupEnd {
    /// Each command of the group has its answer in state 2: delete the outbox rows.
    Answered(GroupAnswer),
    /// Nothing committed: the command at this position needs its own transaction.
    StopsAt(usize),
    /// Another relay holds the relay lock of the app database. Nothing committed.
    RelayLockHeld,
}

/// Why a group did not commit when the failure names no command of it. The commands
/// are then tried one by one.
#[derive(Debug, thiserror::Error)]
pub(super) enum GroupFailure {
    #[error(transparent)]
    Database(#[from] BrokerError),
    /// The answer of a command has no stored form.
    #[error(transparent)]
    Answer(#[from] OutboxError),
    #[error("the sends of the group were not applied: {0}")]
    Apply(SendTaskError),
}

/// What the commands of an answered group came to.
#[derive(Debug)]
pub(super) enum GroupAnswer {
    /// This transaction applied them: the answer of each, in group order.
    Applied(Vec<CallerCommandAnswerCode>),
    /// An earlier relay applied all of them.
    AlreadyApplied,
}

/// The sends of an outbox row, or `None` for a row that a group does not take:
/// another kind, another payload version, or a payload that does not decode. Pure.
fn sends_of(row: &AppOutboxRow) -> Option<(SendKind, Vec<OutboxTaskItem>)> {
    match payload_form_of(&row.payload) {
        PayloadForm::Known(KnownPayload::Names) => {}
        PayloadForm::Known(KnownPayload::Prepared)
        | PayloadForm::OfNewerVersion { .. }
        | PayloadForm::Malformed => return None,
    }
    match CallerCommandKind::from_db_code(row.kind)? {
        CallerCommandKind::TaskSend => decode_outbox_task_send(&row.payload)
            .ok()
            .map(|item| (SendKind::One, vec![item])),
        CallerCommandKind::TaskSendBatch => decode_outbox_task_send_batch(&row.payload)
            .ok()
            .map(|items| (SendKind::Batch, items)),
        CallerCommandKind::WorkflowStart
        | CallerCommandKind::WorkflowStartBatch
        | CallerCommandKind::WorkflowRerun
        | CallerCommandKind::TaskRerun
        | CallerCommandKind::Signal
        | CallerCommandKind::SignalOrStart => None,
    }
}

impl SendGroup {
    /// The group at the start of `rows`: neighbours that are task sends, up to the
    /// bounds of one list ([`BATCH_ITEM_MAXIMUM`] items, [`STORED_VALUE_MAXIMUM`]
    /// bytes). It ends before a `once` key that it holds already: the second
    /// command answers with the run of the first, which must exist by then. `None`
    /// for fewer than two commands. Pure.
    pub(super) fn at_the_start_of(rows: &[AppOutboxRow]) -> Option<Self> {
        let mut group = Self {
            commands: Vec::with_capacity(rows.len()),
            items: Vec::with_capacity(rows.len()),
        };
        let mut keys: HashSet<Uuid> = HashSet::new();
        let mut bytes = 0_usize;
        for row in rows {
            bytes = bytes.saturating_add(row.payload.len());
            if bytes > STORED_VALUE_MAXIMUM {
                break;
            }
            let Some((kind, items)) = sends_of(row) else {
                break;
            };
            let key_is_repeated = items
                .iter()
                .filter_map(|item| item.once.as_ref()?.key_digest)
                .any(|key| !keys.insert(key));
            if key_is_repeated || group.items.len() + items.len() > BATCH_ITEM_MAXIMUM {
                break;
            }
            group.commands.push(GroupCommand {
                command_id: row.command_id,
                kind,
                items: items.len(),
            });
            group.items.extend(items);
        }
        (group.commands.len() > 1).then_some(group)
    }

    pub(super) fn len(&self) -> usize {
        self.commands.len()
    }

    pub(super) fn command_ids(&self) -> Vec<Uuid> {
        self.commands
            .iter()
            .map(|command| command.command_id)
            .collect()
    }

    /// The position of the command that holds the item `item`. Pure.
    ///
    /// Panics (a defect of the list apply): the item is not in the list.
    fn command_of_item(&self, item: usize) -> usize {
        let mut end = 0_usize;
        for (position, command) in self.commands.iter().enumerate() {
            end += command.items;
            if item < end {
                return position;
            }
        }
        panic!("the apply of a group of {end} sends names the item {item}")
    }

    /// Applies the group in one transaction on the Perennial database.
    ///
    /// Errors: a failure that names no command: a statement, a lock wait, the
    /// deadline, the commit. Nothing committed, except after a commit whose outcome
    /// is unknown: then the group is applied as a whole or not at all.
    pub(super) async fn apply(
        mut self,
        perennial_pool: &CorePool,
        outbox: &AppOutbox,
        inputs: RelayInputs<'_>,
    ) -> Result<GroupEnd, GroupFailure> {
        let deadline = perennial_pool.worker_parent_work_deadline();
        let statement = &CLAIM_OUTBOX_COMMAND_SLOTS;
        let mut conn = checkout_batch(perennial_pool, statement, deadline).await?;
        let mut tx = conn
            .begin_owing_permit_returns(IsolationLevel::ReadCommitted, deadline)
            .await
            .map_err(BrokerError::from)?;
        let written = Box::pin(self.write_in(&mut tx, outbox, inputs, deadline)).await;
        let (answers, owes_notices) = match written {
            Ok(Written::Answers {
                codes,
                owes_notices,
            }) => (codes, owes_notices),
            Ok(Written::Nothing(end)) => {
                end_without_commit(tx, deadline).await;
                return Ok(end);
            }
            Err(error) => {
                end_without_commit(tx, deadline).await;
                return Err(error);
            }
        };
        tx.commit(deadline).await.map_err(BrokerError::from)?;
        match (owes_notices, inputs.notice_pump) {
            (true, Some(open_pools)) => NoticePump::poke(open_pools),
            (true, None) | (false, Some(_) | None) => {}
        }
        Ok(GroupEnd::Answered(GroupAnswer::Applied(answers)))
    }

    /// Claims, applies and answers the commands of the group in `tx`. Commits
    /// nothing.
    ///
    /// Errors: as [`Self::apply`].
    async fn write_in(
        &mut self,
        tx: &mut Transaction<'_>,
        outbox: &AppOutbox,
        inputs: RelayInputs<'_>,
        deadline: WorkDeadline,
    ) -> Result<Written, GroupFailure> {
        match self.claim_in(tx, outbox, inputs, deadline).await? {
            GroupClaim::Claimed => {}
            GroupClaim::Ended(end) => return Ok(Written::Nothing(end)),
        }
        let sends = match self.resolve_in(tx, inputs, deadline).await? {
            ResolvedGroup::Sends(sends) => sends,
            ResolvedGroup::StopsAt(position) => {
                return Ok(Written::Nothing(GroupEnd::StopsAt(position)))
            }
        };
        let applied = apply_send_items_with_lineage_on_tx(
            tx,
            inputs.log,
            &sends,
            None,
            SendMode::Repeat,
            CallLock::NotAsked,
            deadline,
        )
        .await;
        let applied = match applied {
            Ok(applied) => applied,
            Err(error) => {
                return match item_of(&error) {
                    FailedItem::At(item) => Ok(Written::Nothing(GroupEnd::StopsAt(
                        self.command_of_item(item),
                    ))),
                    FailedItem::NotNamed => Err(GroupFailure::Apply(error)),
                }
            }
        };
        self.answer_in(tx, inputs, applied, deadline).await
    }

    /// Claims the slots of all commands, or tells why the group is not applied.
    async fn claim_in(
        &self,
        tx: &mut Transaction<'_>,
        outbox: &AppOutbox,
        inputs: RelayInputs<'_>,
        deadline: WorkDeadline,
    ) -> Result<GroupClaim, GroupFailure> {
        let ids = self.command_ids();
        let kinds: Vec<i16> = self
            .commands
            .iter()
            .map(|command| command.kind.command_kind().to_db_code())
            .collect();
        let database_name = outbox.database().as_str();
        let lock_wait = postgres_millis_setting(GROUP_LOCK_WAIT);
        let statement = &CLAIM_OUTBOX_COMMAND_SLOTS;
        let claim = statement
            .bind()
            .value(&ids)
            .value(&kinds)
            .value(&LOCK_NS_APP_OUTBOX_RELAY)
            .value(&database_name)
            .value(&lock_wait)
            .finish();
        let rows = query_in(tx, inputs.log, &claim, deadline)
            .await
            .map_err(BrokerError::from)?;
        let answer = one_row(rows, statement).map_err(BrokerError::from)?;
        let held: bool =
            column(&answer, statement, "relay_lock_held").map_err(BrokerError::from)?;
        if !held {
            return Ok(GroupClaim::Ended(GroupEnd::RelayLockHeld));
        }
        let claimed: Vec<Uuid> =
            column(&answer, statement, "claimed").map_err(BrokerError::from)?;
        if claimed.len() == ids.len() {
            return Ok(GroupClaim::Claimed);
        }
        let read = READ_APPLIED_COMMANDS.bind().value(&ids).finish();
        let rows = query_in(tx, inputs.log, &read, deadline)
            .await
            .map_err(BrokerError::from)?;
        let applied = rows
            .iter()
            .map(|row| column(row, &READ_APPLIED_COMMANDS, "command_id"))
            .collect::<Result<HashSet<Uuid>, _>>()
            .map_err(BrokerError::from)?;
        Ok(GroupClaim::Ended(end_of_a_taken_group(&ids, &applied)))
    }

    /// The prepared sends of the group, in its order. Takes the items out of the
    /// group.
    ///
    /// Errors: a failed read of the registered names.
    async fn resolve_in(
        &mut self,
        tx: &mut Transaction<'_>,
        inputs: RelayInputs<'_>,
        deadline: WorkDeadline,
    ) -> Result<ResolvedGroup, GroupFailure> {
        let names = SendNames::read_in(tx, inputs.log, &self.items, deadline).await?;
        let mut sends: Vec<PreparedTaskSend> = Vec::with_capacity(self.items.len());
        for (index, item) in std::mem::take(&mut self.items).into_iter().enumerate() {
            match resolve_task_item(inputs.codec, &names, item, index) {
                Ok(mut send) => {
                    call_time::fix_send(&mut send);
                    sends.push(send);
                }
                // Its own transaction gives the command this answer or failure.
                Err(ResolveError::Refused(_) | ResolveError::StaysQueued(_)) => {
                    return Ok(ResolvedGroup::StopsAt(self.command_of_item(index)))
                }
                Err(ResolveError::Database(error)) => return Err(error.into()),
            }
        }
        Ok(ResolvedGroup::Sends(sends))
    }

    /// Writes the answer of each command from the answers of its items.
    async fn answer_in(
        &self,
        tx: &mut Transaction<'_>,
        inputs: RelayInputs<'_>,
        applied: AppliedSendBatch,
        deadline: WorkDeadline,
    ) -> Result<Written, GroupFailure> {
        let owes_notices = applied.owes_notices();
        let mut outcomes = applied.answer.items.into_iter();
        let mut codes = Vec::with_capacity(self.commands.len());
        let mut details = Vec::with_capacity(self.commands.len());
        for command in &self.commands {
            let answer = SendTaskBatchAnswer {
                items: outcomes.by_ref().take(command.items).collect(),
            };
            let (code, detail) = encode_applied_answer(command.kind.command_kind(), &answer)?;
            codes.push(code);
            details.push(detail);
        }
        let ids = self.command_ids();
        let db_codes: Vec<i16> = codes.iter().map(|code| code.to_db_code()).collect();
        let complete = COMPLETE_CALLER_COMMANDS
            .bind()
            .value(&ids)
            .value(&db_codes)
            .value(&details)
            .finish();
        let answered = execute_in(tx, inputs.log, &complete, deadline)
            .await
            .map_err(BrokerError::from)?;
        assert_eq!(
            usize::try_from(answered),
            Ok(ids.len()),
            "the transaction of a group holds the row of each of its commands"
        );
        Ok(Written::Answers {
            codes,
            owes_notices,
        })
    }
}

/// What the claim of a group gave.
enum GroupClaim {
    /// The transaction holds the relay lock and a new row of each command.
    Claimed,
    /// The group is not applied by this transaction.
    Ended(GroupEnd),
}

/// The names of a group on the Perennial database.
enum ResolvedGroup {
    Sends(Vec<PreparedTaskSend>),
    /// The command at this position does not resolve.
    StopsAt(usize),
}

/// What the transaction of a group wrote.
enum Written {
    /// The runs and the answer of each command: commit.
    Answers {
        codes: Vec<CallerCommandAnswerCode>,
        owes_notices: bool,
    },
    /// Nothing to commit.
    Nothing(GroupEnd),
}

/// The end of a group with a command row that existed before its claim: `applied`
/// holds the commands in state 2. The group stops at the first command that has
/// another state than the first one. Pure.
fn end_of_a_taken_group(ids: &[Uuid], applied: &HashSet<Uuid>) -> GroupEnd {
    let first_is_applied = ids.first().is_some_and(|id| applied.contains(id));
    let differs = ids
        .iter()
        .position(|id| applied.contains(id) != first_is_applied);
    match (differs, first_is_applied) {
        (Some(position), _) => GroupEnd::StopsAt(position),
        (None, true) => GroupEnd::Answered(GroupAnswer::AlreadyApplied),
        // A row in another state than 2 holds an id of the group.
        (None, false) => GroupEnd::StopsAt(0),
    }
}

/// The item that a failed list apply names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FailedItem {
    At(usize),
    NotNamed,
}

/// Pure.
fn item_of(error: &SendTaskError) -> FailedItem {
    match error {
        SendTaskError::ValueOverRegisteredLimit { item_index, .. }
        | SendTaskError::ClientClockSkewTooLarge { item_index, .. }
        | SendTaskError::DueTimeOverMaximum { item_index, .. }
        | SendTaskError::DeadlineNotAfterDueTime { item_index, .. }
        | SendTaskError::DeadlineOverMaximum { item_index, .. }
        | SendTaskError::RetentionClassNotRegistered { item_index, .. }
        | SendTaskError::IdRangeNotOpen { item_index, .. }
        | SendTaskError::TaskNotRegistered { item_index, .. }
        | SendTaskError::TaskNotQueued { item_index, .. }
        | SendTaskError::QueueNotRegistered { item_index, .. }
        | SendTaskError::QueueNotServedForTaskMode { item_index, .. }
        | SendTaskError::RunLimitOfDefinitionDiffers { item_index, .. }
        | SendTaskError::KeyConflict { item_index, .. }
        | SendTaskError::RunLimitFull { item_index, .. } => FailedItem::At(*item_index),
        SendTaskError::Validation(_)
        | SendTaskError::ClusterSettingsNotRegistered
        | SendTaskError::BatchTooLarge { .. }
        | SendTaskError::OptionsOfDefinitionDiffer { .. }
        | SendTaskError::TaskRunIdConflict { .. }
        | SendTaskError::OutcomeUnknown { .. }
        | SendTaskError::Broker(_) => FailedItem::NotNamed,
    }
}

//! The members of one wait that wait for the replies of the same receiver.
//!
//! A run can send thousands of signals to one receiver and wait for all the replies. One
//! statement reads the facts of all these members, and one statement stores the replies
//! that came, so the statements of a wake-up do not grow with them. The value of a reply
//! does not leave the database, but for the one that answers a wait for first.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use uuid::Uuid;

use crate::durable::journal_state::StoredChangeAnswer;
use crate::durable::waits::answers::{
    insert_reply_answers_in_tx, AnsweredWait, MemberPosition, ReplyAnswer,
};
use crate::durable::waits::store::{
    change_refusal_of_workflow_absence, ChangeMemberRead, ReplyMemberRead,
};
use crate::durable::waits::StoredMember;
use perennial_core_db::db::{Transaction, WorkDeadline};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::error::BrokerError;
use perennial_core_store::broker::workflow_reads::{
    classify_absent_run_in, LeafPresence, WorkflowRunLocation,
};
use perennial_core_store::workflow_engine::signals::{
    read_reply_facts_in_tx, workflow_run_leaves_in, LeftInDatabase, WorkflowRunLeaves,
};

/// The members of one wait that wait for a reply of `receiver`: the position of each
/// member, and the identity of its signal at the same place.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct ReplyMembers {
    receiver: WorkflowRunLocation,
    positions: Vec<usize>,
    dedup_digests: Vec<Uuid>,
}

/// The reply members of one receiver after the replies that came are stored.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct StoredReplies {
    /// Each member with a reply, and the bytes of its stored answer.
    pub(super) replied: Vec<(usize, usize)>,
    /// Every other member: the answer that no reply comes, or the token that the member
    /// waits with.
    pub(super) no_reply: Vec<(usize, ChangeMemberRead)>,
}

impl ReplyMembers {
    /// The reply members among `members` (each with its position), one group for each
    /// receiver. Pure.
    pub(super) fn by_receiver<'member>(
        members: impl Iterator<Item = (usize, &'member StoredMember)>,
    ) -> Vec<Self> {
        let mut by_receiver: BTreeMap<Uuid, Self> = BTreeMap::new();
        for (position, member) in members {
            let sent = match member {
                StoredMember::Reply(sent) => sent,
                StoredMember::Observe { .. }
                | StoredMember::AbsentChange { .. }
                | StoredMember::Step { .. }
                | StoredMember::Signal { .. } => continue,
            };
            let group = by_receiver
                .entry(sent.receiver.workflow_run_id)
                .or_insert_with(|| Self {
                    receiver: sent.receiver,
                    positions: Vec::new(),
                    dedup_digests: Vec::new(),
                });
            group.positions.push(position);
            group.dedup_digests.push(sent.dedup_digest);
        }
        by_receiver.into_values().collect()
    }

    /// Reads the fact of each member. The caller holds the lock of the receiver.
    ///
    /// Errors: a statement failed, or a reply step has no outcome.
    pub(super) async fn read_in(
        &self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        deadline: WorkDeadline,
    ) -> Result<Vec<(usize, ReplyMemberRead<LeftInDatabase>)>, BrokerError> {
        match workflow_run_leaves_in(tx, log, self.receiver, deadline).await? {
            Some(leaves) => self.read_from_in(tx, log, &leaves, deadline).await,
            None => Ok(self
                .refused_as_absent(tx, log, deadline)
                .await?
                .into_iter()
                .map(|(position, read)| (position, ReplyMemberRead::NoReply(read)))
                .collect()),
        }
    }

    /// Reads the fact of each member, and stores each reply that came as the answer of
    /// its member of `wait`. The caller holds the lock of the receiver, and names no
    /// member with a stored answer. It does not commit.
    ///
    /// Errors: as [`Self::read_in`] and [`insert_reply_answers_in_tx`].
    pub(super) async fn store_in(
        &self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        wait: AnsweredWait,
        deadline: WorkDeadline,
    ) -> Result<StoredReplies, BrokerError> {
        let Some(leaves) = workflow_run_leaves_in(tx, log, self.receiver, deadline).await? else {
            return Ok(StoredReplies {
                replied: Vec::new(),
                no_reply: self.refused_as_absent(tx, log, deadline).await?,
            });
        };
        let mut stored = StoredReplies {
            replied: Vec::new(),
            no_reply: Vec::new(),
        };
        let mut answers: Vec<ReplyAnswer> = Vec::new();
        for (position, read) in self.read_from_in(tx, log, &leaves, deadline).await? {
            match read {
                ReplyMemberRead::Replied {
                    reply_step_seq,
                    stored_value,
                    codec_root,
                } => {
                    let member = MemberPosition::of_index(position)?;
                    let answer = ReplyAnswer::of(member, reply_step_seq, codec_root, stored_value)?;
                    stored.replied.push((position, answer.stored_bytes()));
                    answers.push(answer);
                }
                ReplyMemberRead::NoReply(read) => stored.no_reply.push((position, read)),
            }
        }
        let source = (self.receiver, leaves.outcomes.as_str());
        insert_reply_answers_in_tx(tx, log, wait, source, &answers, deadline).await?;
        Ok(stored)
    }

    /// Reads the fact of each member from `leaves`, the tables of the receiver.
    async fn read_from_in(
        &self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        leaves: &WorkflowRunLeaves,
        deadline: WorkDeadline,
    ) -> Result<Vec<(usize, ReplyMemberRead<LeftInDatabase>)>, BrokerError> {
        let digests = &self.dedup_digests;
        let facts =
            read_reply_facts_in_tx(tx, log, leaves, self.receiver, digests, deadline).await?;
        let reads = facts.into_iter().map(ReplyMemberRead::of);
        Ok(self.positions.iter().copied().zip(reads).collect())
    }

    /// The answer of each member when the leaves of the receiver are gone: the id range of
    /// the receiver says why.
    ///
    /// Errors: a statement failed.
    async fn refused_as_absent(
        &self,
        tx: &mut Transaction<'_>,
        log: StatementLog,
        deadline: WorkDeadline,
    ) -> Result<Vec<(usize, ChangeMemberRead)>, BrokerError> {
        let receiver = (
            self.receiver.workflow_run_id,
            self.receiver.retention_class_id,
        );
        let gone = LeafPresence::Missing;
        let reason = classify_absent_run_in(tx, log, receiver, gone, deadline).await?;
        let refusal = change_refusal_of_workflow_absence(reason);
        Ok(self
            .positions
            .iter()
            .map(|position| {
                let refused = StoredChangeAnswer::Refused(refusal.clone());
                (*position, ChangeMemberRead::Answered(refused))
            })
            .collect())
    }
}

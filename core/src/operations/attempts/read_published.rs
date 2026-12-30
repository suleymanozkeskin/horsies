//! The operation `attempt.read_published`: the latest value that the task run
//! of the attempt published under a declared name.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::attempts::convert::{contract_defect, leaf_missing, not_declared};
use crate::operations::attempts::facts::{
    AttemptRun, PublishedBytes, PublishedBytesRefused, PublishedValueName,
};
use crate::operations::attempts::refusals::READ_PUBLISHED_REFUSALS;
use crate::operations::attempts::scope::{carried_tree_root, own_run};
use crate::operations::{
    AttemptOwnOperation, CallMode, CallName, CallSite, CoreOperation, LostReplyRepair,
    NoWaitOperation, OperationFuture, RelayedCall, StatementAccess,
};
use perennial_core_model::core::operation_form::sealed;
use perennial_core_model::refusal::{
    ContractDefect, Failure, RefusalCode, RefusalKind, RunId, SubjectTarget,
};
use perennial_core_store::broker::attempt_writes::{
    resolve_published_value_slot, PublishedValueSlot,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::published_values::{
    read_published_value, PublishedValueData, ReadPublishedValueOutcome,
};

/// The value of the declared name `name` that the task run of `run`
/// published. Reads only. A queued attempt and an inline step both read their
/// own task run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadPublishedFromAttempt {
    pub run: AttemptRun,
    pub name: PublishedValueName,
}

/// What the read found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishedRead {
    /// The latest value, decoded by the codec of the app.
    Value(PublishedBytes),
    /// The run published no value under the name yet.
    NotPublishedYet,
}

/// What a conversion knows of this call.
const SITE: CallSite = CallSite {
    call: CallName::ReadPublished,
    access: StatementAccess::ReadOnly,
    lost_reply: LostReplyRepair::ReadOnly,
};

impl perennial_core_model::core::operation_form::sealed::Sealed for ReadPublishedFromAttempt {}

impl CoreOperation for ReadPublishedFromAttempt {
    const CALL: CallName = CallName::ReadPublished;
    const REFUSALS: &'static [RefusalCode] = READ_PUBLISHED_REFUSALS;
    type Answer = PublishedRead;

    fn target(&self) -> SubjectTarget {
        SubjectTarget::Run(RunId::Task(self.run.run))
    }

    fn lost_reply(&self) -> LostReplyRepair {
        LostReplyRepair::ReadOnly
    }

    fn apply<'a>(self, on: &'a Connected, mode: CallMode) -> OperationFuture<'a, PublishedRead> {
        Box::pin(read_value(self, on, mode))
    }
}

impl NoWaitOperation for ReadPublishedFromAttempt {}

impl AttemptOwnOperation for ReadPublishedFromAttempt {
    fn relayed_call(&self) -> RelayedCall<PublishedRead> {
        crate::operations::wire::families::attempts::relayed::relayed_call_of(
            self,
            crate::operations::wire::families::attempts::relayed::read_published_value,
        )
    }
}

/// The read of the value of `operation`. Writes nothing.
async fn read_value(
    operation: ReadPublishedFromAttempt,
    on: &Connected,
    mode: CallMode,
) -> Result<PublishedRead, Failure> {
    let run = own_run(CallName::ReadPublished, mode.origin, operation.run.run)?;
    let pools = on.open_pools().map_err(|error| error.failure(&SITE))?;
    let class = operation.run.retention_class.get();
    let slot = resolve_published_value_slot(
        pools.main(),
        on.statement_log(),
        run.uuid(),
        class,
        operation.name.as_str(),
    )
    .await
    .map_err(|error| error.failure(&SITE))?;
    let value_name_id = match slot {
        PublishedValueSlot::Declared { value_name_id, .. } => value_name_id,
        PublishedValueSlot::RunMissing => {
            return Err(contract_defect(
                CallName::ReadPublished,
                ContractDefect::AttemptRunRowMissing,
            ));
        }
        PublishedValueSlot::NameNotDeclared => return Err(not_declared(&operation.name)),
    };
    let found = read_published_value(
        pools.main(),
        on.statement_log(),
        run.uuid(),
        class,
        value_name_id,
        Some(on.codec().as_ref()),
        carried_tree_root(mode.origin),
    )
    .await
    .map_err(|error| error.failure(&SITE))?;
    read_answer(found)
}

/// The answer of a read outcome.
fn read_answer(found: ReadPublishedValueOutcome) -> Result<PublishedRead, Failure> {
    match found {
        ReadPublishedValueOutcome::NotPublishedYet => Ok(PublishedRead::NotPublishedYet),
        ReadPublishedValueOutcome::MissingLeaf { leaf_name } => Err(leaf_missing(&leaf_name)),
        ReadPublishedValueOutcome::Found(row) => match row.value {
            PublishedValueData::Decoded(bytes) => PublishedBytes::new(bytes)
                .map(PublishedRead::Value)
                .map_err(stored_value_over_bound),
            PublishedValueData::Erased(erased) => Err(Failure::refused(
                RefusalKind::ValueErased,
                &erased.to_string(),
            )),
        },
    }
}

/// A stored value that is larger than a value can be: the database broke its
/// own check.
fn stored_value_over_bound(_refused: PublishedBytesRefused) -> Failure {
    contract_defect(
        CallName::ReadPublished,
        ContractDefect::PublishedValueContract,
    )
}

//! Where the retention class of the start of one workflow run comes from, the first
//! statement of that start, and the compare of its repeat.
//!
//! A start that names no retention takes the class of its workflow version from the
//! registry, and the pool remembers it. A registration can change it, so a remembered
//! class is a guess. The rule is the one of the sends
//! (`operations::sends::task_send::made_with`): one call is made with one class, and
//! every copy of it writes this class or nothing. The statement that starts the run
//! compares a remembered class with the registry. When the statement writes nothing, a
//! read compares it ([`first_copy_statement`]). A repeat looks for its first copy with
//! the class of its own value, and it reads the registry only when it must write
//! ([`repeated`]).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client_calls::refusal_of::RefusalOf;
use crate::operations::sends::task_send::made_with::{AfterFirstStatement, RegistryNow};
use crate::operations::sends::task_send::send::repeat_by_text_ran_as_first_copy;
use crate::operations::wire::families::sends::resolve::workflow_default_retention_class_id;
use crate::operations::CallSite;
use perennial_core_model::catalog::DeployCode;
use perennial_core_model::refusal::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, Failure, PerennialDefect,
    RefusalKind,
};
use perennial_core_store::broker::connected::Connected;
use perennial_core_store::broker::enqueue_task::NoticeDrain;
use perennial_core_store::broker::repeat::{
    look_for_first_copy_of_start_items, outcome_of_one_start, write_of_repeated_start,
    FirstCopyLook, LeftOutOptions, RepeatOutcome, RepeatWrite,
};
use perennial_core_store::workflow_engine::start::PreparedWorkflowStart;
use perennial_core_store::workflow_engine::start_statement::{
    start_in_one_statement, ClassCompare, OneStatementStart, StartLineage, StartWorkflowAnswer,
};

/// Where the retention class of a start comes from, and so what compares it with the
/// registry. The class itself is in the prepared start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClassOfStart {
    /// The caller gave it, or the call read it from the registry. The call writes it as it
    /// is.
    GivenOrRead,
    /// The pool remembered it, and nothing compared it yet. The first statement compares
    /// it; when that statement writes nothing, a read compares it before the transaction.
    /// A repeat that must write compares it too.
    Remembered,
    /// The process that lost the call remembered it, and this value repeats that call from
    /// its lost call text. A repeat that must write compares it. Such a value never runs as
    /// a first copy.
    RememberedByTheLostCall,
}

impl ClassOfStart {
    /// The class of a start that is read from the text of a lost call. Pure.
    pub(crate) const fn of_lost_call(class: LeftOutOptions) -> Self {
        match class {
            LeftOutOptions::AsTheCallReadThem => Self::GivenOrRead,
            LeftOutOptions::RememberedNotCompared => Self::RememberedByTheLostCall,
        }
    }

    /// What the lost call record of the start says of its class. Pure.
    pub(crate) const fn in_the_record(self) -> LeftOutOptions {
        match self {
            Self::GivenOrRead => LeftOutOptions::AsTheCallReadThem,
            Self::Remembered | Self::RememberedByTheLostCall => {
                LeftOutOptions::RememberedNotCompared
            }
        }
    }
}

/// The version of `start`, whose class a process remembered. A pool remembers a class by
/// its version, and the read of a lost call text refuses a remembered class with no
/// version. So a start with none here is a defect.
fn version_of_remembered(start: &PreparedWorkflowStart) -> i16 {
    match start.version {
        Some(version) => version,
        None => PerennialDefect {
            subject: DefectSubject::Component(CoreComponent::Dispatch),
            cause: DefectCause::ContractBroken {
                what: ContractDefect::RememberedClassWithoutVersion,
            },
        }
        .raise(),
    }
}

/// Reads the class of the version of `start`, a start with a remembered class, from the
/// registry and compares it with the class that the start holds. The pool remembers what
/// the read gave.
///
/// Errors: the failure of the read, when the registry did not refuse it. Nothing is
/// written.
async fn registry_now(
    on: &Connected,
    site: &CallSite,
    start: &PreparedWorkflowStart,
) -> Result<RegistryNow, Failure> {
    let version = version_of_remembered(start);
    let name = start.workflow_name.as_str();
    match workflow_default_retention_class_id(on, site.call, name, version).await {
        Ok(class) => match class == start.retention_class_id {
            true => Ok(RegistryNow::GivesTheOptions),
            false => Ok(RegistryNow::GivesOtherOptions),
        },
        Err(Failure::Refused {
            kind: RefusalKind::Deploy(DeployCode::WorkflowVersionNotRegistered),
            ..
        }) => Ok(RegistryNow::RefusesTheCall),
        Err(failure) => Err(failure),
    }
}

/// The pool of `on` forgets the class of the version of `start`: the registry does not
/// give it any more, so the next call reads the registry.
///
/// Errors: the failure of a client whose pools are closed.
fn forget_the_class_of(
    on: &Connected,
    site: &CallSite,
    start: &PreparedWorkflowStart,
) -> Result<(), Failure> {
    let pools = on.open_pools().map_err(|error| error.failure(site))?;
    pools
        .main()
        .send_defaults()
        .forget_workflow_class(&start.workflow_name, version_of_remembered(start));
    Ok(())
}

/// The step of the statement of the first copy of `start`, a start of `lineage` whose
/// class comes from `class`.
///
/// When the statement writes nothing, a start whose class was given or read goes on to
/// the transaction. A start with a remembered class reads the registry first
/// ([`registry_now`]): the statement compared the class only when it was asked, and its
/// answer does not say why it wrote nothing. When the registry still gives the class,
/// the start goes on to the transaction. Else the pool forgets the class of the version
/// and the start writes nothing.
///
/// Errors: the failure of the statement, which may have written after a lost reply; as
/// [`registry_now`]; as [`forget_the_class_of`]. A start of
/// [`ClassOfStart::RememberedByTheLostCall`] is a defect here.
pub(super) async fn first_copy_statement(
    on: &Connected,
    site: &CallSite,
    start: &PreparedWorkflowStart,
    class: ClassOfStart,
    lineage: StartLineage,
) -> Result<AfterFirstStatement<StartWorkflowAnswer>, Failure> {
    let compare = match class {
        ClassOfStart::GivenOrRead => ClassCompare::NotCompared,
        ClassOfStart::Remembered => ClassCompare::WithTheRegistry,
        ClassOfStart::RememberedByTheLostCall => repeat_by_text_ran_as_first_copy(),
    };
    let pools = on.open_pools().map_err(|error| error.failure(site))?;
    let in_one_statement = start_in_one_statement(
        pools.main(),
        on.statement_log(),
        NoticeDrain::Pump(&pools),
        start,
        lineage,
        compare,
    )
    .await
    .map_err(|error| error.failure(site))?;
    match in_one_statement {
        OneStatementStart::Started(answer) => return Ok(AfterFirstStatement::Written(answer)),
        OneStatementStart::NotWritten(why) => {
            tracing::debug!(?why, "the one statement of a start wrote nothing");
        }
    }
    match compare {
        ClassCompare::NotCompared => Ok(AfterFirstStatement::Transaction),
        ClassCompare::WithTheRegistry => match registry_now(on, site, start).await? {
            RegistryNow::GivesTheOptions => Ok(AfterFirstStatement::Transaction),
            RegistryNow::GivesOtherOptions | RegistryNow::RefusesTheCall => {
                forget_the_class_of(on, site, start)?;
                Ok(AfterFirstStatement::NewBuild)
            }
        },
    }
}

/// Whether a repeat of `start` may write it when it finds no first copy.
///
/// A class that the caller gave, or that the call read, is written as it is. No
/// statement compared a class that a process remembered when the first copy is absent, so
/// the repeat reads the registry now and compares ([`RegistryNow::repeat_write`]).
///
/// Errors: as [`registry_now`]. Nothing is written.
async fn repeat_write(
    on: &Connected,
    site: &CallSite,
    start: &PreparedWorkflowStart,
    class: ClassOfStart,
) -> Result<RepeatWrite, Failure> {
    match class {
        ClassOfStart::GivenOrRead => Ok(RepeatWrite::Allowed),
        ClassOfStart::Remembered | ClassOfStart::RememberedByTheLostCall => {
            registry_now(on, site, start)
                .await
                .map(RegistryNow::repeat_write)
        }
    }
}

/// Repeats `start`, a start of `lineage` whose class comes from `class`.
///
/// Steps, in order: the look for the first copy, with the class of `start`; when the look
/// answers the call, that answer; else the compare of a remembered class with the registry
/// ([`repeat_write`]); then the write of the repeat, or its refusal when the class differs.
/// So the registry is read only when the repeat must write.
///
/// Errors: the failure of the look, of the compare or of the write. The write may have
/// committed after a lost reply.
pub(super) async fn repeated(
    on: &Connected,
    site: &CallSite,
    start: &PreparedWorkflowStart,
    class: ClassOfStart,
    lineage: StartLineage,
) -> Result<RepeatOutcome<StartWorkflowAnswer>, Failure> {
    let pools = on.open_pools().map_err(|error| error.failure(site))?;
    let (pool, log) = (pools.main(), on.statement_log());
    let looked = look_for_first_copy_of_start_items(pool, log, std::slice::from_ref(start))
        .await
        .map_err(|error| error.failure(site))?;
    match looked {
        FirstCopyLook::Answered(outcome) => {
            outcome_of_one_start(outcome).map_err(|error| error.failure(site))
        }
        FirstCopyLook::MustWrite(absent) => {
            let write = (absent, repeat_write(on, site, start, class).await?);
            let drain = NoticeDrain::Pump(&pools);
            write_of_repeated_start(pool, log, drain, start, lineage, write)
                .await
                .map_err(|error| error.failure(site))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_record_names_a_remembered_class_and_a_repeat_by_text_reads_it_back() {
        let given = ClassOfStart::GivenOrRead;
        assert_eq!(given.in_the_record(), LeftOutOptions::AsTheCallReadThem);
        assert_eq!(ClassOfStart::of_lost_call(given.in_the_record()), given);
        let remembered = ClassOfStart::Remembered.in_the_record();
        assert_eq!(remembered, LeftOutOptions::RememberedNotCompared);
        let by_text = ClassOfStart::of_lost_call(remembered);
        assert_eq!(by_text, ClassOfStart::RememberedByTheLostCall);
        assert_eq!(by_text.in_the_record(), remembered);
    }
}

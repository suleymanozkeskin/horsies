//! The words of a replay difference: what the record of a run has at a step,
//! and what the code does there now.
//!
//! An operator reads them in the detail of a quarantine, and a developer in
//! the answer of a replay test. So they name a call by its kind and by the name
//! that the code gave it. They have no code number and no digest.
//!
//! Pure.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::replay::{
    DurableReplayOp, RecordedStepRow, NEW_ID_NAME, NOW_NAME, SEGMENT_REFUSAL_NAME, USER_RECORD_NAME,
};
use perennial_core_model::core::id_texts::WorkflowRunIdText;
use perennial_core_store::workflow_engine::quarantine::detail::DetailText;
use perennial_core_store::workflow_engine::quarantine::live_call::{CodeAtStep, LiveCallNames};
use perennial_core_store::workflow_engine::stored_run::{DurableRecordSubtype, DurableStepKind};

/// One durable call, as the words name it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Call<'a> {
    kind: DurableStepKind,
    /// The name that the code gave the call. `None`: the record has no name of
    /// it, or the call has none.
    name: Option<&'a str>,
    /// The version of a child run that the code asks for.
    version: Option<i16>,
    /// What a recorded value is.
    subtype: DurableRecordSubtype,
    /// The steps that a call names by their numbers.
    steps: Option<&'a [i32]>,
}

impl<'a> Call<'a> {
    const fn of_kind(kind: DurableStepKind) -> Self {
        Self {
            kind,
            name: None,
            version: None,
            subtype: DurableRecordSubtype::UserRecord,
            steps: None,
        }
    }

    const fn named(kind: DurableStepKind, name: &'a str) -> Self {
        Self {
            name: Some(name),
            ..Self::of_kind(kind)
        }
    }

    const fn value(subtype: DurableRecordSubtype, name: &'a str) -> Self {
        Self {
            subtype,
            ..Self::named(DurableStepKind::RecordedValue, name)
        }
    }

    fn recorded(row: &'a RecordedStepRow) -> Self {
        let named = match &row.metadata {
            None => Self::of_kind(row.kind),
            Some(meta) => Self {
                version: meta.target_version,
                subtype: meta.record_subtype,
                ..Self::named(row.kind, &meta.target_name)
            },
        };
        Self {
            steps: row.wait_member_step_seqs.as_deref(),
            ..named
        }
    }

    fn live(op: &'a DurableReplayOp<'a>) -> Self {
        use perennial_core_store::workflow_engine::stored_run::DurableRecordSubtype as Subtype;
        use perennial_core_store::workflow_engine::stored_run::DurableStepKind as Kind;
        match op {
            DurableReplayOp::TaskStep { task_name, .. } => Self::named(Kind::QueuedTask, task_name),
            DurableReplayOp::InlineStep { task_name, .. } => {
                Self::named(Kind::InlineTask, task_name)
            }
            DurableReplayOp::DatabaseStep { task_name, .. } => {
                Self::named(Kind::DatabaseTask, task_name)
            }
            DurableReplayOp::ChildWorkflow {
                workflow_name,
                version,
                ..
            } => Self {
                version: *version,
                ..Self::named(Kind::ChildWorkflow, workflow_name)
            },
            DurableReplayOp::Sleep { .. } => Self::of_kind(Kind::Sleep),
            DurableReplayOp::Record => Self::value(Subtype::UserRecord, USER_RECORD_NAME),
            DurableReplayOp::Patch { patch_id } => Self::value(Subtype::Patch, patch_id),
            DurableReplayOp::Now => Self::value(Subtype::Now, ""),
            DurableReplayOp::NewId => Self::value(Subtype::NewId, ""),
            DurableReplayOp::SegmentRefusal => Self::value(Subtype::SegmentRefusal, ""),
            DurableReplayOp::Publish { name, .. } => Self::named(Kind::PublishedValue, name),
            DurableReplayOp::StopSteps { member_step_seqs } => Self {
                steps: Some(member_step_seqs),
                ..Self::of_kind(Kind::StopSteps)
            },
            DurableReplayOp::WaitFirst { .. } => Self::of_kind(Kind::WaitFirst),
            DurableReplayOp::WaitAll { .. } => Self::of_kind(Kind::WaitAll),
            DurableReplayOp::RecordedCall { kind, target, .. } => Self::named(*kind, target),
        }
    }

    /// The call in words, for example `the database step "record_batch"`.
    fn words(&self) -> String {
        use perennial_core_store::workflow_engine::stored_run::DurableStepKind as Kind;
        match self.kind {
            Kind::QueuedTask => self.with_name("the task step"),
            Kind::InlineTask => self.with_name("the inline step"),
            Kind::DatabaseTask => self.with_name("the database step"),
            Kind::ChildWorkflow => match self.version {
                Some(version) => format!("{} version {version}", self.with_name("the child run")),
                None => self.with_name("the child run"),
            },
            Kind::Sleep => "a sleep".to_owned(),
            Kind::SignalWait => "a wait for a signal".to_owned(),
            Kind::PublishedValue => self.with_name("the published value"),
            Kind::RecordedValue => self.value_words(),
            Kind::SignalReply => "a reply to a signal".to_owned(),
            Kind::SignalOrStart => self.with_name("a signal or a start of"),
            Kind::WaitFirst => "a wait for the first of its members".to_owned(),
            Kind::WaitAll => "a wait for all of its members".to_owned(),
            Kind::StopSteps => match self.steps {
                Some(steps) => format!("the stop of {}", step_list(steps)),
                None => "a stop of steps".to_owned(),
            },
            Kind::JoinNode => "a join".to_owned(),
            Kind::Send => self.with_name("the send of"),
            Kind::Start => self.with_name("the start of"),
            Kind::Signal => match self.name.map(workflow_run_name) {
                Some(run) => format!("a signal to the run {run}"),
                None => "a signal to another run".to_owned(),
            },
            Kind::RecordedCommand => self.with_run("a command to"),
            Kind::RecordedRead => self.with_run("a read of"),
        }
    }

    fn with_name(&self, what: &str) -> String {
        match self.name {
            Some(name) => format!("{what} \"{name}\""),
            None => what.to_owned(),
        }
    }

    /// The words of a call to another run: its name is the id of that run.
    fn with_run(&self, what: &str) -> String {
        match self.name {
            Some(run) => format!("{what} the run {run}"),
            None => format!("{what} another run"),
        }
    }

    fn value_words(&self) -> String {
        match self.subtype {
            DurableRecordSubtype::UserRecord => "a recorded value".to_owned(),
            DurableRecordSubtype::Patch => self.with_name("the patch"),
            DurableRecordSubtype::Now => "a recorded time (now)".to_owned(),
            DurableRecordSubtype::NewId => "a recorded id (new_id)".to_owned(),
            DurableRecordSubtype::SegmentRefusal => {
                "a new segment that open steps refused".to_owned()
            }
        }
    }
}

/// The API text of the workflow run id `stored`; the stored text when it is no
/// id of a workflow run.
fn workflow_run_name(stored: &str) -> String {
    stored
        .parse()
        .ok()
        .and_then(|id| WorkflowRunIdText(id).to_text().ok())
        .unwrap_or_else(|| stored.to_owned())
}

/// `steps 3, 4 and 5`, `step 3` or `no step`.
fn step_list(steps: &[i32]) -> String {
    let numbers = |steps: &[i32]| {
        steps
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ")
    };
    match steps {
        [] => "no step".to_owned(),
        [only] => format!("step {only}"),
        [first @ .., last] => format!("steps {} and {last}", numbers(first)),
    }
}

/// The record has one call at the step, and the code makes another there.
pub(super) fn another_call(recorded: &RecordedStepRow, op: &DurableReplayOp<'_>) -> String {
    format!(
        "the record has {}, and the code now has {}",
        Call::recorded(recorded).words(),
        Call::live(op).words()
    )
}

/// The code returned, and the record goes on with `recorded`.
pub(super) fn returned_at(recorded: &RecordedStepRow) -> String {
    format!(
        "the code returned at step {}, where the record has {}",
        recorded.step_seq,
        Call::recorded(recorded).words()
    )
}

/// What the code does with the call `op`, as its record would name it: the facts
/// of [`Call::live`] for the detail of a quarantine.
pub(super) fn code_at_step(op: &DurableReplayOp<'_>) -> CodeAtStep {
    let names = match op {
        DurableReplayOp::TaskStep { task_name, .. }
        | DurableReplayOp::InlineStep { task_name, .. }
        | DurableReplayOp::DatabaseStep { task_name, .. } => LiveCallNames::name(task_name),
        DurableReplayOp::ChildWorkflow {
            workflow_name,
            version: Some(version),
            ..
        } => LiveCallNames::WorkflowVersion {
            name: DetailText::cut(workflow_name),
            version: *version,
        },
        DurableReplayOp::ChildWorkflow {
            workflow_name,
            version: None,
            ..
        } => LiveCallNames::name(workflow_name),
        DurableReplayOp::Publish { name, .. } => LiveCallNames::name(name),
        DurableReplayOp::RecordedCall { target, .. } => LiveCallNames::name(target),
        DurableReplayOp::Record => LiveCallNames::name(USER_RECORD_NAME),
        DurableReplayOp::Patch { patch_id } => LiveCallNames::name(patch_id),
        DurableReplayOp::Now => LiveCallNames::name(NOW_NAME),
        DurableReplayOp::NewId => LiveCallNames::name(NEW_ID_NAME),
        DurableReplayOp::SegmentRefusal => LiveCallNames::name(SEGMENT_REFUSAL_NAME),
        DurableReplayOp::StopSteps { member_step_seqs } => LiveCallNames::steps(member_step_seqs),
        DurableReplayOp::Sleep { .. }
        | DurableReplayOp::WaitFirst { .. }
        | DurableReplayOp::WaitAll { .. } => LiveCallNames::Nothing,
    };
    CodeAtStep::makes(op.step_kind(), names)
}

/// The code makes the recorded call with something else in it. The sentence
/// has its end, so the names of the changed fields can follow it.
pub(super) fn another_input(op: &DurableReplayOp<'_>) -> String {
    let call = Call::live(op).words();
    match op {
        DurableReplayOp::TaskStep { .. }
        | DurableReplayOp::InlineStep { .. }
        | DurableReplayOp::DatabaseStep { .. }
        | DurableReplayOp::ChildWorkflow { .. } => {
            format!("{call} has another input than in the record.")
        }
        DurableReplayOp::Publish { .. } => {
            format!("{call} is another value than in the record.")
        }
        DurableReplayOp::Sleep { .. } => {
            "the sleep has another length or another end than in the record.".to_owned()
        }
        DurableReplayOp::WaitFirst { .. } => format!(
            "{call} has another member, another match key, another time limit or another choice for \
             its other members than in the record."
        ),
        DurableReplayOp::WaitAll { .. } => format!(
            "{call} has another member, another match key or another time limit than in the record."
        ),
        DurableReplayOp::RecordedCall { .. } => {
            format!("{call} has another input, key or option than in the record.")
        }
        DurableReplayOp::Record
        | DurableReplayOp::Patch { .. }
        | DurableReplayOp::Now
        | DurableReplayOp::NewId
        | DurableReplayOp::SegmentRefusal
        | DurableReplayOp::StopSteps { .. } => format!("{call} differs from the record."),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::durable::ChildAtParentEnd;
    use perennial_core_store::workflow_engine::stored_run::{
        DurableStepMetadata, DurableStepState,
    };
    use uuid::Uuid;

    fn row(kind: DurableStepKind, metadata: Option<DurableStepMetadata>) -> RecordedStepRow {
        RecordedStepRow {
            step_seq: 2,
            kind,
            state: DurableStepState::Succeeded,
            segment: 1,
            task_run_id: None,
            child_workflow_run_id: None,
            input_digest: None,
            due_at: None,
            started_at: None,
            ended_at: None,
            ended_rank: None,
            wait_member_step_seqs: None,
            remaining_members: None,
            inline_attempt_claimed_at: None,
            inline_attempt_began_at: None,
            inline_attempt_claim_generation: None,
            metadata,
        }
    }

    fn task(name: &str) -> DurableReplayOp<'_> {
        DurableReplayOp::TaskStep {
            task_name: name,
            input_digest: Uuid::nil(),
        }
    }

    #[test]
    fn another_call_names_both_calls_as_the_code_names_them() {
        let assess = row(
            DurableStepKind::QueuedTask,
            Some(DurableStepMetadata::for_target("assess_claim")),
        );
        assert_eq!(
            another_call(&assess, &task("review_claim")),
            "the record has the task step \"assess_claim\", and the code now has the task step \
             \"review_claim\""
        );
        assert_eq!(
            another_call(&row(DurableStepKind::Sleep, None), &task("review_claim")),
            "the record has a sleep, and the code now has the task step \"review_claim\""
        );
        let child = row(
            DurableStepKind::ChildWorkflow,
            Some(DurableStepMetadata::for_child(
                "ship_order",
                Some(1),
                ChildAtParentEnd::Cancel,
            )),
        );
        let next = DurableReplayOp::ChildWorkflow {
            workflow_name: "ship_order",
            version: Some(2),
            input_digest: Uuid::nil(),
        };
        assert_eq!(
            another_call(&child, &next),
            "the record has the child run \"ship_order\" version 1, and the code now has the \
             child run \"ship_order\" version 2"
        );
    }

    /// The live call has the names that the record of the same call holds.
    #[test]
    fn the_code_at_a_step_names_its_call_as_a_record_does() {
        let makes = |op: &DurableReplayOp<'_>, kind, names| {
            assert_eq!(code_at_step(op), CodeAtStep::makes(kind, names), "{op:?}");
        };
        makes(
            &task("review_claim"),
            DurableStepKind::QueuedTask,
            LiveCallNames::name("review_claim"),
        );
        let child = |version| DurableReplayOp::ChildWorkflow {
            workflow_name: "ship_order",
            version,
            input_digest: Uuid::nil(),
        };
        makes(
            &child(Some(2)),
            DurableStepKind::ChildWorkflow,
            LiveCallNames::WorkflowVersion {
                name: DetailText::cut("ship_order"),
                version: 2,
            },
        );
        makes(
            &child(None),
            DurableStepKind::ChildWorkflow,
            LiveCallNames::name("ship_order"),
        );
        makes(
            &DurableReplayOp::Now,
            DurableStepKind::RecordedValue,
            LiveCallNames::name(NOW_NAME),
        );
        makes(
            &DurableReplayOp::StopSteps {
                member_step_seqs: &[3, 4],
            },
            DurableStepKind::StopSteps,
            LiveCallNames::steps(&[3, 4]),
        );
        let sleep = DurableReplayOp::Sleep {
            input_digest: Uuid::nil(),
        };
        makes(&sleep, DurableStepKind::Sleep, LiveCallNames::Nothing);
    }

    #[test]
    fn recorded_values_and_stopped_steps_are_told_apart() {
        let value = |subtype, name: &str| {
            row(
                DurableStepKind::RecordedValue,
                Some(DurableStepMetadata::for_record(name, subtype)),
            )
        };
        assert_eq!(
            another_call(
                &value(DurableRecordSubtype::NewId, "new_id"),
                &DurableReplayOp::Now
            ),
            "the record has a recorded id (new_id), and the code now has a recorded time (now)"
        );
        assert_eq!(
            another_call(
                &value(DurableRecordSubtype::Patch, "new-tax"),
                &DurableReplayOp::Patch {
                    patch_id: "newer-tax",
                }
            ),
            "the record has the patch \"new-tax\", and the code now has the patch \"newer-tax\""
        );
        let stop = RecordedStepRow {
            wait_member_step_seqs: Some(vec![3, 4, 5]),
            ..row(DurableStepKind::StopSteps, None)
        };
        assert_eq!(
            another_call(
                &stop,
                &DurableReplayOp::StopSteps {
                    member_step_seqs: &[3],
                }
            ),
            "the record has the stop of steps 3, 4 and 5, and the code now has the stop of step 3"
        );
    }

    #[test]
    fn an_early_return_and_another_input_have_their_own_sentence() {
        let assess = row(
            DurableStepKind::QueuedTask,
            Some(DurableStepMetadata::for_target("assess_claim")),
        );
        assert_eq!(
            returned_at(&assess),
            "the code returned at step 2, where the record has the task step \"assess_claim\""
        );
        assert_eq!(
            another_input(&DurableReplayOp::DatabaseStep {
                task_name: "record_batch",
                input_digest: Uuid::nil(),
            }),
            "the database step \"record_batch\" has another input than in the record."
        );
        assert_eq!(
            another_input(&DurableReplayOp::WaitFirst {
                input_digest: Uuid::nil()
            }),
            "a wait for the first of its members has another member, another match key, another \
             time limit or another choice for its other members than in the record."
        );
    }

    /// Every kind has words of its own, so no difference reads "the record has
    /// X, and the code now has X" for two kinds.
    #[test]
    fn two_kinds_never_have_the_same_words() {
        let mut seen = std::collections::BTreeSet::new();
        for code in 1..=19 {
            let kind = DurableStepKind::from_db_code(code).expect("the kinds are 1 to 19");
            let words = Call::recorded(&row(kind, None)).words();
            assert!(seen.insert(words.clone()), "{kind:?}: {words}");
        }
    }
}

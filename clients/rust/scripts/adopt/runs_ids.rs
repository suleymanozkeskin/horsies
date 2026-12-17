/// An opaque id with one text form. The text is the canonical text of its core text form: `Display` writes it,
/// `FromStr` reads it (and refuses `TextFormMalformed`, `TextOfAnotherKind` or `TextFromNewerFormat`), and serde
/// writes and reads the same text.
macro_rules! opaque_id {
    ($($(#[$doc:meta])* $name:ident: $core:ty;)*) => {$(
        $(#[$doc])*
        #[derive(Debug, Clone, PartialEq, Eq, Hash)]
        pub struct $name {
            text: String,
        }
        impl $name {
            /// The id of a core text form.
            pub(crate) fn of_text_form(core: $core) -> $name {
                $name { text: crate::link::text_of(core.to_text()) }
            }
            /// The core text form of the id. An id is made only from a valid text form, so a text that does not parse
            /// back is a defect of this client.
            pub(crate) fn to_text_form(&self) -> $core {
                match <$core>::parse(&self.text) {
                    Ok(core) => core,
                    Err(error) => crate::link::defect(
                        stringify!($name).to_owned(),
                        format!("a valid id did not parse back: {error}"),
                    ),
                }
            }
        }
        impl FromStr for $name {
            type Err = InvalidCall;
            fn from_str(text: &str) -> Result<$name, InvalidCall> {
                match <$core>::parse(text) {
                    Ok(core) => Ok($name::of_text_form(core)),
                    Err(error) => Err(crate::link::invalid_text(&error)),
                }
            }
        }
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.text)
            }
        }
        impl serde::Serialize for $name {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.serialize_str(&self.text)
            }
        }
        impl<'de> serde::Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                let text = <String as serde::Deserialize>::deserialize(deserializer)?;
                text.parse::<$name>().map_err(serde::de::Error::custom)
            }
        }
    )*};
}

use horsies_core::text_forms::{
    ChangeTokenText, FeedPositionText, PageCursorText, QuarantineIdText, TaskRunIdText, WorkerIdText,
    WorkflowRunIdText,
};

// v10 decision: an id has one text form: `Display` writes it, `FromStr` reads it (v9 `to_text` and `parse`).
opaque_id! {
    /// The id of a task run. Opaque.
    TaskRunId: TaskRunIdText;
    /// The id of a workflow run (a graph run or a durable-function run). Opaque.
    WorkflowRunId: WorkflowRunIdText;
    /// The id of one quarantine of a run. A quarantine id never becomes current again.
    QuarantineId: QuarantineIdText;
    /// The id of a worker.
    WorkerId: WorkerIdText;
    /// A token of one seen change of a state or a published value; a later wait gives the next change after it.
    ChangeToken: ChangeTokenText;
    /// The cursor of the next page of a list.
    PageCursor: PageCursorText;
    /// The position of one event in the event feed: the user never builds or reads it, only saves it and passes it
    /// back. Positions order the events of the feed, one position per event.
    FeedPosition: FeedPositionText;
}

impl TaskRunId {
    pub(crate) fn of_core(id: horsies_core::refusal::TaskRunId) -> TaskRunId {
        TaskRunId::of_text_form(TaskRunIdText(id.uuid()))
    }
    pub(crate) fn to_core(&self) -> horsies_core::refusal::TaskRunId {
        horsies_core::refusal::TaskRunId::new(self.to_text_form().0)
    }
}

impl WorkflowRunId {
    pub(crate) fn of_core(id: horsies_core::refusal::WorkflowRunId) -> WorkflowRunId {
        WorkflowRunId::of_text_form(WorkflowRunIdText(id.uuid()))
    }
    pub(crate) fn to_core(&self) -> horsies_core::refusal::WorkflowRunId {
        horsies_core::refusal::WorkflowRunId::new(self.to_text_form().0)
    }
}

impl QuarantineId {
    pub(crate) fn of_core(id: horsies_core::operations::reads::QuarantineId) -> QuarantineId {
        QuarantineId::of_text_form(QuarantineIdText { event_seq: id.event_seq(), workflow_run_id: None })
    }
    /// The id of a quarantine of the workflow run `run`: its text form names the run.
    pub(crate) fn of_core_in(run: &WorkflowRunId, id: horsies_core::operations::reads::QuarantineId) -> QuarantineId {
        QuarantineId::of_text_form(QuarantineIdText {
            event_seq: id.event_seq(),
            workflow_run_id: Some(run.to_core().uuid()),
        })
    }
    pub(crate) fn to_core(&self) -> horsies_core::operations::reads::QuarantineId {
        horsies_core::operations::reads::QuarantineId::from_event_seq(self.to_text_form().event_seq)
    }
}

impl WorkerId {
    pub(crate) fn of_core(core: WorkerIdText) -> WorkerId {
        WorkerId::of_text_form(core)
    }
    pub(crate) fn to_core(&self) -> WorkerIdText {
        self.to_text_form()
    }
}

impl ChangeToken {
    pub(crate) fn of_core(core: ChangeTokenText) -> ChangeToken {
        ChangeToken::of_text_form(core)
    }
    pub(crate) fn to_core(&self) -> ChangeTokenText {
        self.to_text_form()
    }
}

impl PageCursor {
    pub(crate) fn of_core(core: &PageCursorText) -> PageCursor {
        PageCursor::of_text_form(core.clone())
    }
    /// The text of the cursor, which each list of the core reads with its own cursor type.
    pub(crate) fn as_text(&self) -> &str {
        &self.text
    }
}

impl FeedPosition {
    pub(crate) fn of_core(core: FeedPositionText) -> FeedPosition {
        FeedPosition::of_text_form(core)
    }
    pub(crate) fn to_core(&self) -> FeedPositionText {
        self.to_text_form()
    }
}

impl PartialOrd for FeedPosition {
    fn partial_cmp(&self, other: &FeedPosition) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for FeedPosition {
    fn cmp(&self, other: &FeedPosition) -> std::cmp::Ordering {
        let (left, right) = (self.to_text_form(), other.to_text_form());
        (left.group, left.within).cmp(&(right.group, right.within))
    }
}


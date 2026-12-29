//! The JSON form of a run ref inside a value of a program (an input, an output, a published value).
//!
//! - A task run: `{"id":"tr_...","task_name":"pay"}`.
//! - A durable run: `{"id":"wr_...","form":"DURABLE_FUNCTION","workflow_name":"order","workflow_version":3}`.
//! - A graph run: the same members with `"form":"GRAPH"`.
//!
//! Every member is always written, in this order: a fact that the ref does not know is `null`. The Python client writes
//! and reads the same form. A reader refuses a ref of another kind, so [`AnyRunRef`] and [`EncodedWorkflowRunRef`] read
//! each ref as the kind that wrote it.

use std::marker::PhantomData;

use serde::de::Error as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::{DurableRunRef, GraphRunRef, TaskRunId, TaskRunRef, WorkflowRunId};
use crate::outcomes::{AnyRunRef, EncodedWorkflowRunRef};

/// The form of the workflow of a run ref.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum RefForm {
    DurableFunction,
    Graph,
}

impl RefForm {
    fn name(self) -> &'static str {
        match self {
            RefForm::DurableFunction => "a durable function",
            RefForm::Graph => "a graph",
        }
    }
}

#[derive(Serialize)]
struct TaskRefWire<'a> {
    id: &'a TaskRunId,
    task_name: Option<&'a str>,
}

#[derive(Serialize)]
struct WorkflowRefWire<'a> {
    id: &'a WorkflowRunId,
    form: RefForm,
    workflow_name: Option<&'a str>,
    workflow_version: Option<u16>,
}

/// A member as it stands in the JSON object.
#[derive(Default)]
enum Member<T> {
    #[default]
    Absent,
    Null,
    Given(T),
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Member<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(match Option::<T>::deserialize(deserializer)? {
            Some(value) => Member::Given(value),
            None => Member::Null,
        })
    }
}

impl<T> Member<T> {
    /// The fact of the member: `None` for `null`. A member that is absent is refused.
    fn fact<E: serde::de::Error>(self, name: &'static str) -> Result<Option<T>, E> {
        match self {
            Member::Absent => Err(E::missing_field(name)),
            Member::Null => Ok(None),
            Member::Given(value) => Ok(Some(value)),
        }
    }
}

/// The members of a ref of any kind.
#[derive(Deserialize)]
struct RefMembers {
    id: String,
    #[serde(default)]
    task_name: Member<String>,
    #[serde(default)]
    form: Member<RefForm>,
    #[serde(default)]
    workflow_name: Member<String>,
    #[serde(default)]
    workflow_version: Member<u16>,
}

/// The definition that a workflow run ref names.
enum RefDefinition {
    Known { name: String, version: u16 },
    NotKnown,
}

/// A ref whose kind is read.
enum ReadRef {
    Task {
        id: TaskRunId,
        task_name: Option<String>,
    },
    Workflow {
        id: WorkflowRunId,
        form: RefForm,
        definition: RefDefinition,
    },
}

impl ReadRef {
    fn read<'de, D: Deserializer<'de>>(deserializer: D) -> Result<ReadRef, D::Error> {
        let members = RefMembers::deserialize(deserializer)?;
        match (members.task_name, members.form) {
            (Member::Absent, Member::Absent) => Err(D::Error::missing_field("form")),
            (Member::Absent, Member::Null) => {
                Err(D::Error::custom("the form of a workflow run ref is null"))
            }
            (Member::Absent, Member::Given(form)) => Ok(ReadRef::Workflow {
                id: members.id.parse().map_err(D::Error::custom)?,
                form,
                definition: RefDefinition::of_members(
                    members.workflow_name.fact("workflow_name")?,
                    members.workflow_version.fact("workflow_version")?,
                )?,
            }),
            (task_name @ (Member::Null | Member::Given(_)), Member::Absent) => Ok(ReadRef::Task {
                id: members.id.parse().map_err(D::Error::custom)?,
                task_name: task_name.fact("task_name")?,
            }),
            (Member::Null | Member::Given(_), Member::Null | Member::Given(_)) => Err(
                D::Error::custom("a run ref has the member task_name or the member form, not both"),
            ),
        }
    }

    /// The kind of the run, in words.
    fn kind(&self) -> &'static str {
        match self {
            ReadRef::Task { .. } => "a task",
            ReadRef::Workflow { form, .. } => form.name(),
        }
    }

    fn not_a_run_of<E: serde::de::Error>(&self, wanted: &str) -> E {
        E::custom(format!(
            "the ref names a run of {}, not a run of {wanted}",
            self.kind()
        ))
    }
}

impl RefDefinition {
    fn of_members<E: serde::de::Error>(
        name: Option<String>,
        version: Option<u16>,
    ) -> Result<RefDefinition, E> {
        match (name, version) {
            (Some(name), Some(version)) => Ok(RefDefinition::Known { name, version }),
            (None, None) => Ok(RefDefinition::NotKnown),
            (Some(_), None) | (None, Some(_)) => Err(E::custom(
                "a run ref knows its workflow_name and its workflow_version, or none of the two",
            )),
        }
    }
}

fn task_ref<In, T, E>(id: TaskRunId, task_name: Option<String>) -> TaskRunRef<In, T, E> {
    TaskRunRef {
        id,
        task_name,
        types: PhantomData,
    }
}

fn durable_ref<In, T, E>(id: WorkflowRunId, definition: RefDefinition) -> DurableRunRef<In, T, E> {
    match definition {
        RefDefinition::Known { name, version } => DurableRunRef::of_parts(id, name, version),
        RefDefinition::NotKnown => DurableRunRef {
            id,
            workflow_name: None,
            workflow_version: None,
            types: PhantomData,
        },
    }
}

fn graph_ref<In, T>(id: WorkflowRunId, definition: RefDefinition) -> GraphRunRef<In, T> {
    match definition {
        RefDefinition::Known { name, version } => GraphRunRef::of_parts(id, name, version),
        RefDefinition::NotKnown => GraphRunRef {
            id,
            workflow_name: None,
            workflow_version: None,
            types: PhantomData,
        },
    }
}

impl<In, T, E> Serialize for TaskRunRef<In, T, E> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        TaskRefWire {
            id: &self.id,
            task_name: self.task_name.as_deref(),
        }
        .serialize(serializer)
    }
}

impl<In, T, E> Serialize for DurableRunRef<In, T, E> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        WorkflowRefWire {
            id: &self.id,
            form: RefForm::DurableFunction,
            workflow_name: self.workflow_name.as_deref(),
            workflow_version: self.workflow_version,
        }
        .serialize(serializer)
    }
}

impl<In, T> Serialize for GraphRunRef<In, T> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        WorkflowRefWire {
            id: &self.id,
            form: RefForm::Graph,
            workflow_name: self.workflow_name.as_deref(),
            workflow_version: self.workflow_version,
        }
        .serialize(serializer)
    }
}

impl<'de, In, T, E> Deserialize<'de> for TaskRunRef<In, T, E> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match ReadRef::read(deserializer)? {
            ReadRef::Task { id, task_name } => Ok(task_ref(id, task_name)),
            other @ ReadRef::Workflow { .. } => Err(other.not_a_run_of("a task")),
        }
    }
}

impl<'de, In, T, E> Deserialize<'de> for DurableRunRef<In, T, E> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match ReadRef::read(deserializer)? {
            ReadRef::Workflow {
                id,
                form: RefForm::DurableFunction,
                definition,
            } => Ok(durable_ref(id, definition)),
            other @ (ReadRef::Task { .. }
            | ReadRef::Workflow {
                form: RefForm::Graph,
                ..
            }) => Err(other.not_a_run_of(RefForm::DurableFunction.name())),
        }
    }
}

impl<'de, In, T> Deserialize<'de> for GraphRunRef<In, T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match ReadRef::read(deserializer)? {
            ReadRef::Workflow {
                id,
                form: RefForm::Graph,
                definition,
            } => Ok(graph_ref(id, definition)),
            other @ (ReadRef::Task { .. }
            | ReadRef::Workflow {
                form: RefForm::DurableFunction,
                ..
            }) => Err(other.not_a_run_of(RefForm::Graph.name())),
        }
    }
}

impl Serialize for AnyRunRef {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            AnyRunRef::Task(run) => run.serialize(serializer),
            AnyRunRef::DurableFunction(run) => run.serialize(serializer),
            AnyRunRef::Graph(run) => run.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for AnyRunRef {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(match ReadRef::read(deserializer)? {
            ReadRef::Task { id, task_name } => AnyRunRef::Task(task_ref(id, task_name)),
            ReadRef::Workflow {
                id,
                form: RefForm::DurableFunction,
                definition,
            } => AnyRunRef::DurableFunction(durable_ref(id, definition)),
            ReadRef::Workflow {
                id,
                form: RefForm::Graph,
                definition,
            } => AnyRunRef::Graph(graph_ref(id, definition)),
        })
    }
}

impl Serialize for EncodedWorkflowRunRef {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            EncodedWorkflowRunRef::DurableFunction(run) => run.serialize(serializer),
            EncodedWorkflowRunRef::Graph(run) => run.serialize(serializer),
        }
    }
}

impl<'de> Deserialize<'de> for EncodedWorkflowRunRef {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match ReadRef::read(deserializer)? {
            ReadRef::Workflow {
                id,
                form: RefForm::DurableFunction,
                definition,
            } => Ok(EncodedWorkflowRunRef::DurableFunction(durable_ref(
                id, definition,
            ))),
            ReadRef::Workflow {
                id,
                form: RefForm::Graph,
                definition,
            } => Ok(EncodedWorkflowRunRef::Graph(graph_ref(id, definition))),
            other @ ReadRef::Task { .. } => Err(other.not_a_run_of("a workflow")),
        }
    }
}

#[cfg(test)]
mod tests {
    use serde::de::DeserializeOwned;

    use super::*;
    use crate::outcomes::{EncodedDurableRunRef, EncodedGraphRunRef, EncodedTaskRunRef};

    fn task_id() -> TaskRunId {
        TaskRunId::of_core(perennial_core::refusal::TaskRunId::new(
            uuid::Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0011),
        ))
    }

    fn workflow_id() -> WorkflowRunId {
        WorkflowRunId::of_core(perennial_core::refusal::WorkflowRunId::new(
            uuid::Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0012),
        ))
    }

    fn text(value: &impl Serialize) -> String {
        serde_json::to_string(value).expect("a ref is JSON")
    }

    /// The error of a text that is no `Ref`.
    fn refused<Ref: DeserializeOwned>(text: &str) -> String {
        match serde_json::from_str::<Ref>(text) {
            Ok(_read) => panic!("{text} is read"),
            Err(error) => error.to_string(),
        }
    }

    /// Each ref with its text: with its definition, and from its id alone.
    fn refs() -> [(AnyRunRef, String); 6] {
        let (task, workflow) = (task_id(), workflow_id());
        [
            (
                AnyRunRef::Task(TaskRunRef::of_parts(task.clone(), "pay".to_owned())),
                format!(r#"{{"id":"{task}","task_name":"pay"}}"#),
            ),
            (
                AnyRunRef::Task(TaskRunRef::of_id(task.clone())),
                format!(r#"{{"id":"{task}","task_name":null}}"#),
            ),
            (
                AnyRunRef::DurableFunction(DurableRunRef::of_parts(
                    workflow.clone(),
                    "order".to_owned(),
                    3,
                )),
                format!(
                    r#"{{"id":"{workflow}","form":"DURABLE_FUNCTION","workflow_name":"order","workflow_version":3}}"#
                ),
            ),
            (
                AnyRunRef::DurableFunction(DurableRunRef::of_id(workflow.clone())),
                format!(
                    r#"{{"id":"{workflow}","form":"DURABLE_FUNCTION","workflow_name":null,"workflow_version":null}}"#
                ),
            ),
            (
                AnyRunRef::Graph(GraphRunRef::of_parts(
                    workflow.clone(),
                    "order".to_owned(),
                    3,
                )),
                format!(
                    r#"{{"id":"{workflow}","form":"GRAPH","workflow_name":"order","workflow_version":3}}"#
                ),
            ),
            (
                AnyRunRef::Graph(GraphRunRef::of_id(workflow.clone())),
                format!(
                    r#"{{"id":"{workflow}","form":"GRAPH","workflow_name":null,"workflow_version":null}}"#
                ),
            ),
        ]
    }

    #[test]
    fn each_ref_writes_every_member_in_order_and_a_field_of_any_run_reads_it_back_as_its_kind() {
        for (run, expected) in refs() {
            assert_eq!(text(&run), expected);
            let read: AnyRunRef = serde_json::from_str(&expected).expect("the ref is read");
            assert_eq!(read, run);
        }
    }

    #[test]
    fn a_field_of_any_workflow_run_reads_both_forms_and_refuses_a_task_run() {
        for (run, written) in refs() {
            let read = serde_json::from_str::<EncodedWorkflowRunRef>(&written);
            match (run, read) {
                (AnyRunRef::Task(_), Err(error)) => assert!(
                    error
                        .to_string()
                        .contains("the ref names a run of a task, not a run of a workflow"),
                    "{error}"
                ),
                (AnyRunRef::DurableFunction(run), Ok(read)) => {
                    assert_eq!(read, EncodedWorkflowRunRef::DurableFunction(run));
                    assert_eq!(text(&read), written);
                }
                (AnyRunRef::Graph(run), Ok(read)) => {
                    assert_eq!(read, EncodedWorkflowRunRef::Graph(run));
                    assert_eq!(text(&read), written);
                }
                (run, read) => panic!("{run:?} is read as {read:?}"),
            }
        }
    }

    #[test]
    fn a_typed_ref_refuses_the_ref_of_a_run_of_another_kind() {
        for (run, written) in refs() {
            let (first, second) = match run {
                AnyRunRef::Task(_) => (
                    refused::<EncodedDurableRunRef>(&written),
                    refused::<EncodedGraphRunRef>(&written),
                ),
                AnyRunRef::DurableFunction(_) => (
                    refused::<EncodedTaskRunRef>(&written),
                    refused::<EncodedGraphRunRef>(&written),
                ),
                AnyRunRef::Graph(_) => (
                    refused::<EncodedTaskRunRef>(&written),
                    refused::<EncodedDurableRunRef>(&written),
                ),
            };
            assert!(first.contains("the ref names a run of"), "{first}");
            assert!(second.contains("the ref names a run of"), "{second}");
        }
    }

    #[test]
    fn a_ref_with_an_absent_or_a_contradictory_member_is_refused() {
        let (task, workflow) = (task_id(), workflow_id());
        let cases = [
            (format!(r#"{{"id":"{task}"}}"#), "missing field `form`"),
            (
                format!(r#"{{"id":"{workflow}","workflow_name":"order","workflow_version":3}}"#),
                "missing field `form`",
            ),
            (
                format!(
                    r#"{{"id":"{workflow}","form":null,"workflow_name":"order","workflow_version":3}}"#
                ),
                "the form of a workflow run ref is null",
            ),
            (
                format!(
                    r#"{{"id":"{workflow}","form":"TASK","workflow_name":"order","workflow_version":3}}"#
                ),
                "unknown variant `TASK`",
            ),
            (
                format!(r#"{{"id":"{workflow}","form":"GRAPH","workflow_version":3}}"#),
                "missing field `workflow_name`",
            ),
            (
                format!(r#"{{"id":"{workflow}","form":"GRAPH","workflow_name":"order"}}"#),
                "missing field `workflow_version`",
            ),
            (
                format!(
                    r#"{{"id":"{workflow}","form":"GRAPH","workflow_name":"order","workflow_version":null}}"#
                ),
                "or none of the two",
            ),
            (
                format!(r#"{{"id":"{task}","form":"GRAPH","task_name":"pay"}}"#),
                "not both",
            ),
        ];
        for (written, expected) in cases {
            let error = refused::<AnyRunRef>(&written);
            assert!(error.contains(expected), "{written}: {error}");
        }
    }

    #[test]
    fn a_ref_whose_id_is_of_the_other_kind_of_run_is_refused() {
        let written = format!(r#"{{"id":"{}","task_name":"pay"}}"#, workflow_id());
        let error = refused::<AnyRunRef>(&written);
        assert!(!error.is_empty());
    }
}

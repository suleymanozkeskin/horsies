//! Which definitions a process serves: each task, workflow, workflow version
//! and schedule of its app, with a digest of each field. The worker sends them
//! in the init frame, and each child compares them with the definitions that its
//! own program serves ([`served_app_refusal`]). Nothing else of the app is
//! compared: a worker name, a URL, a count of processes or a log setting can
//! differ in each process of one program. Pure.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use sha2::{Digest, Sha256};

use crate::broker::registries::{
    CodeScheduleDeclaration, ScheduleTargetSpec, TaskDeclaration, TaskOptionsSpec, TaskPlacement,
    WorkflowDeclaration, WorkflowVersionBody, WorkflowVersionDeclaration,
};
use crate::worker::from_manifest::AppDefinitions;

/// The bytes of a [`FieldDigest`]: the first bytes of a SHA-256 digest. Engine
/// tuning: more bytes make the init frame of each child longer. The digest
/// compares two values of one field of one definition, so 64 bits tell two
/// values of a program apart.
const FIELD_DIGEST_BYTES: usize = 8;
/// The differences that a refusal names; the others are counted. Engine
/// tuning: the text of a boot failure is bounded, and one difference is enough
/// to find the cause.
const NAMED_DIFFERENCES: usize = 5;

/// One definition of an app. The order is the order of the names in a refusal.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum DefinitionName {
    Task(String),
    Workflow(String),
    WorkflowVersion { workflow: String, version: i16 },
    Schedule(String),
}

impl fmt::Display for DefinitionName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Task(name) => write!(f, "the task {name:?}"),
            Self::Workflow(name) => write!(f, "the workflow {name:?}"),
            Self::WorkflowVersion { workflow, version } => {
                write!(f, "version {version} of the workflow {workflow:?}")
            }
            Self::Schedule(name) => write!(f, "the schedule {name:?}"),
        }
    }
}

/// A field of a definition that is compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum DefinitionField {
    Placement,
    Queue,
    Priority,
    Execution,
    RunLimit,
    Retention,
    Timeout,
    CancelGrace,
    Retry,
    PublishedValues,
    Form,
    Signals,
    Deadline,
    SegmentSteps,
    WaitTargets,
    SentTargets,
    Steps,
    EndHooks,
    Target,
}

impl DefinitionField {
    pub const ALL: [DefinitionField; 19] = [
        Self::Placement,
        Self::Queue,
        Self::Priority,
        Self::Execution,
        Self::RunLimit,
        Self::Retention,
        Self::Timeout,
        Self::CancelGrace,
        Self::Retry,
        Self::PublishedValues,
        Self::Form,
        Self::Signals,
        Self::Deadline,
        Self::SegmentSteps,
        Self::WaitTargets,
        Self::SentTargets,
        Self::Steps,
        Self::EndHooks,
        Self::Target,
    ];

    /// The name of the field, in the init frame and in a refusal.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Placement => "placement",
            Self::Queue => "queue",
            Self::Priority => "priority",
            Self::Execution => "execution",
            Self::RunLimit => "run limit",
            Self::Retention => "retention",
            Self::Timeout => "timeout",
            Self::CancelGrace => "cancel grace",
            Self::Retry => "retry policy",
            Self::PublishedValues => "published values",
            Self::Form => "form",
            Self::Signals => "signals",
            Self::Deadline => "deadline",
            Self::SegmentSteps => "segment steps",
            Self::WaitTargets => "wait targets",
            Self::SentTargets => "sent targets",
            Self::Steps => "steps",
            Self::EndHooks => "end hooks",
            Self::Target => "target",
        }
    }

    /// The field that `text` names; `None` for a text that names none.
    pub fn of_text(text: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|field| field.as_str() == text)
    }
}

/// The digest of the value of one field.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct FieldDigest([u8; FIELD_DIGEST_BYTES]);

impl FieldDigest {
    /// The digest of the debug form of `value`, which escapes each text, so two
    /// different values never give one form.
    fn of(value: &impl fmt::Debug) -> Self {
        let whole = Sha256::digest(format!("{value:?}").as_bytes());
        let mut bytes = [0_u8; FIELD_DIGEST_BYTES];
        bytes.copy_from_slice(&whole[..FIELD_DIGEST_BYTES]);
        Self(bytes)
    }

    /// The digest in lower case hexadecimal digits, as the init frame carries
    /// it.
    pub fn to_hex(self) -> String {
        format!("{:016x}", u64::from_be_bytes(self.0))
    }

    /// The digest that `text` writes; `None` when `text` is not 16 lower case
    /// hexadecimal digits.
    pub fn of_hex(text: &str) -> Option<Self> {
        let is_digits = text.len() == FIELD_DIGEST_BYTES * 2
            && text
                .bytes()
                .all(|digit| matches!(digit, b'0'..=b'9' | b'a'..=b'f'));
        match is_digits {
            true => u64::from_str_radix(text, 16)
                .ok()
                .map(|value| Self(value.to_be_bytes())),
            false => None,
        }
    }
}

impl fmt::Debug for FieldDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FieldDigest({})", self.to_hex())
    }
}

/// The digests of the fields of one definition.
pub type DefinitionFields = BTreeMap<DefinitionField, FieldDigest>;

/// The definitions that a process serves. The order of the declarations does
/// not count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServedDefinitions(BTreeMap<DefinitionName, DefinitionFields>);

impl ServedDefinitions {
    /// The compared definitions of an app. A task, a workflow and a workflow
    /// version are compared in each field that a child or the engine reads. A
    /// schedule is compared by its name and its target: only the worker process
    /// reads its times and its input, and a program can make an input at each
    /// start. The queues, the run limits, the retention classes and the
    /// settings of the cluster are no code that a child runs. Pure.
    pub fn of(definitions: &AppDefinitions) -> Self {
        let AppDefinitions {
            tasks,
            workflows,
            workflow_versions,
            code_schedules,
            queues: _,
            retention_classes: _,
            error_codes: _,
            run_limits: _,
            cluster_settings: _,
        } = definitions;
        Self(
            tasks
                .iter()
                .map(task_fields)
                .chain(workflows.iter().map(workflow_fields))
                .chain(workflow_versions.iter().map(workflow_version_fields))
                .chain(code_schedules.listed().iter().map(schedule_fields))
                .collect(),
        )
    }

    /// The definitions that an init frame names.
    pub(crate) fn of_frame(definitions: BTreeMap<DefinitionName, DefinitionFields>) -> Self {
        Self(definitions)
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&DefinitionName, &DefinitionFields)> {
        self.0.iter()
    }

    /// Where the definitions of a child differ from these ones of its worker,
    /// in the order of the names. Empty: they are the same. Pure.
    fn differences_of_child(&self, of_child: &Self) -> Vec<DefinitionDifference> {
        let mut differences = Vec::new();
        for (name, fields) in &self.0 {
            match of_child.0.get(name) {
                None => differences.push(DefinitionDifference::NotInChild(name.clone())),
                Some(child_fields) => differences.extend(
                    DefinitionField::ALL
                        .into_iter()
                        .filter(|field| fields.get(field) != child_fields.get(field))
                        .map(|field| DefinitionDifference::Field {
                            definition: name.clone(),
                            field,
                        }),
                ),
            }
        }
        differences.extend(
            of_child
                .0
                .keys()
                .filter(|name| !self.0.contains_key(*name))
                .map(|name| DefinitionDifference::NotInWorker(name.clone())),
        );
        differences
    }
}

/// The debug forms of `members`, in order: the order of the members is no part
/// of what they mean.
fn sorted_forms<T: fmt::Debug>(members: &[T]) -> Vec<String> {
    let mut forms: Vec<String> = members.iter().map(|member| format!("{member:?}")).collect();
    forms.sort_unstable();
    forms
}

/// The stored options of a task, as a JSON value.
///
/// Panics: options that are no JSON. The declaration of the task wrote them
/// ([`TaskOptionsSpec::of_declared`]), so that is a defect.
fn stored_options(options: &TaskOptionsSpec) -> serde_json::Value {
    serde_json::from_slice(&options.encoded)
        .unwrap_or_else(|error| panic!("the stored options of a task are no JSON: {error}"))
}

/// The digest of the retry policy of the stored options. The order of its error
/// codes does not count.
fn retry_digest(options: &serde_json::Value) -> FieldDigest {
    let mut policy = options["retry_policy"].clone();
    if let Some(codes) = policy
        .get_mut("retry_for")
        .and_then(serde_json::Value::as_array_mut)
    {
        codes.sort_by_key(ToString::to_string);
    }
    FieldDigest::of(&policy)
}

fn task_fields(task: &TaskDeclaration) -> (DefinitionName, DefinitionFields) {
    let TaskDeclaration {
        name,
        placement,
        options,
        published_value_names,
    } = task;
    let stored = stored_options(options);
    let mut fields = DefinitionFields::from([
        (
            DefinitionField::Timeout,
            FieldDigest::of(&stored["timeout_micros"]),
        ),
        (
            DefinitionField::CancelGrace,
            FieldDigest::of(&stored["cancel_grace_micros"]),
        ),
        (DefinitionField::Retry, retry_digest(&stored)),
        (
            DefinitionField::PublishedValues,
            FieldDigest::of(&sorted_forms(published_value_names)),
        ),
    ]);
    match placement {
        TaskPlacement::DatabaseStep => {
            fields.insert(
                DefinitionField::Placement,
                FieldDigest::of(&"database step"),
            );
        }
        TaskPlacement::Queued {
            queue_name,
            execution_mode,
            run_limit,
            retention,
        } => fields.extend([
            (DefinitionField::Placement, FieldDigest::of(&"queued")),
            (DefinitionField::Queue, FieldDigest::of(queue_name)),
            (DefinitionField::Execution, FieldDigest::of(execution_mode)),
            (DefinitionField::RunLimit, FieldDigest::of(run_limit)),
            (DefinitionField::Retention, FieldDigest::of(retention)),
        ]),
    }
    (DefinitionName::Task(name.clone()), fields)
}

fn workflow_fields(workflow: &WorkflowDeclaration) -> (DefinitionName, DefinitionFields) {
    let WorkflowDeclaration {
        name,
        form,
        signals,
        published_value_names,
    } = workflow;
    let fields = DefinitionFields::from([
        (DefinitionField::Form, FieldDigest::of(form)),
        (
            DefinitionField::Signals,
            FieldDigest::of(&sorted_forms(signals)),
        ),
        (
            DefinitionField::PublishedValues,
            FieldDigest::of(&sorted_forms(published_value_names)),
        ),
    ]);
    (DefinitionName::Workflow(name.clone()), fields)
}

fn workflow_version_fields(
    declared: &WorkflowVersionDeclaration,
) -> (DefinitionName, DefinitionFields) {
    let WorkflowVersionDeclaration {
        workflow_name,
        version,
        wake_up_queue,
        wake_up_priority,
        execution_mode,
        run_limit,
        run_deadline,
        body,
        run_hooks,
        step_definitions,
        signals,
        retention,
    } = declared;
    let mut fields = DefinitionFields::from([
        (DefinitionField::Queue, FieldDigest::of(wake_up_queue)),
        (DefinitionField::Priority, FieldDigest::of(wake_up_priority)),
        (DefinitionField::Execution, FieldDigest::of(execution_mode)),
        (DefinitionField::RunLimit, FieldDigest::of(run_limit)),
        (DefinitionField::Deadline, FieldDigest::of(run_deadline)),
        (DefinitionField::Retention, FieldDigest::of(retention)),
        (
            DefinitionField::EndHooks,
            FieldDigest::of(&sorted_forms(run_hooks)),
        ),
        (
            DefinitionField::Steps,
            FieldDigest::of(&sorted_forms(step_definitions)),
        ),
        (
            DefinitionField::Signals,
            FieldDigest::of(&sorted_forms(signals)),
        ),
    ]);
    match body {
        WorkflowVersionBody::Graph => {}
        WorkflowVersionBody::DurableFunction {
            segment_limit,
            observed_definitions,
            sent_definitions,
        } => fields.extend([
            (
                DefinitionField::SegmentSteps,
                FieldDigest::of(segment_limit),
            ),
            (
                DefinitionField::WaitTargets,
                FieldDigest::of(&sorted_forms(observed_definitions)),
            ),
            (
                DefinitionField::SentTargets,
                FieldDigest::of(&sorted_forms(sent_definitions)),
            ),
        ]),
    }
    let name = DefinitionName::WorkflowVersion {
        workflow: workflow_name.clone(),
        version: *version,
    };
    (name, fields)
}

fn schedule_fields(schedule: &CodeScheduleDeclaration) -> (DefinitionName, DefinitionFields) {
    let CodeScheduleDeclaration {
        name,
        target,
        pattern: _,
        time_zone: _,
        catch_up: _,
        input: _,
    } = schedule;
    let target = match target {
        ScheduleTargetSpec::Task {
            task_name,
            priority: _,
            deadline_after: _,
            retention: _,
        } => FieldDigest::of(&("task", task_name)),
        ScheduleTargetSpec::Workflow {
            workflow_name,
            version,
            retention: _,
        } => FieldDigest::of(&("workflow", workflow_name, version)),
    };
    (
        DefinitionName::Schedule(name.clone()),
        DefinitionFields::from([(DefinitionField::Target, target)]),
    )
}

/// The app that a process serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServedApp {
    /// The app of a client.
    OfClient(Arc<ServedDefinitions>),
    /// No client serves: a worker that a test starts without a client.
    NoClient,
}

/// One place where the definitions of a child and of its worker differ.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DefinitionDifference {
    /// The worker serves the definition, and the child does not.
    NotInChild(DefinitionName),
    /// The child serves the definition, and the worker does not.
    NotInWorker(DefinitionName),
    /// Both serve the definition, with two values of this field.
    Field {
        definition: DefinitionName,
        field: DefinitionField,
    },
}

impl fmt::Display for DefinitionDifference {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotInChild(name) => write!(f, "{name} is not in the child"),
            Self::NotInWorker(name) => write!(f, "{name} is not in the worker process"),
            Self::Field { definition, field } => {
                write!(f, "{definition} differs in its {}", field.as_str())
            }
        }
    }
}

/// Why a child does not serve the worker that started it. The same program
/// gives the same answer at each start.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnotherAppServed {
    /// The definitions differ in these places, one or more.
    DefinitionsDiffer(Vec<DefinitionDifference>),
    /// The worker process serves a client, and the child serves none.
    ChildServesNoClient,
    /// The child serves a client, and the worker process serves none.
    WorkerServesNoClient,
}

impl std::error::Error for AnotherAppServed {}

impl fmt::Display for AnotherAppServed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ChildServesNoClient => {
                f.write_str("the worker process serves a client, and this child serves none")
            }
            Self::WorkerServesNoClient => {
                f.write_str("this child serves a client, and the worker process serves none")
            }
            Self::DefinitionsDiffer(differences) => {
                f.write_str("this child has other definitions than its worker process: ")?;
                for (index, difference) in differences.iter().take(NAMED_DIFFERENCES).enumerate() {
                    let separator = if index == 0 { "" } else { "; " };
                    write!(f, "{separator}{difference}")?;
                }
                match differences.len().saturating_sub(NAMED_DIFFERENCES) {
                    0 => {}
                    more => write!(f, "; and {more} more")?,
                }
                f.write_str(
                    ". The program reaches the serve of another app first, its files changed after \
                     the worker started, or it makes a value of a definition again at each start \
                     (from the time, a random value or the process id)",
                )
            }
        }
    }
}

/// Compares the app of the worker, from the init frame, with the app that the
/// program of the child serves.
///
/// Errors: [`AnotherAppServed`] when a definition differs. Pure.
pub fn served_app_refusal(
    of_worker: &ServedApp,
    of_child: &ServedApp,
) -> Result<(), AnotherAppServed> {
    match (of_worker, of_child) {
        (ServedApp::NoClient, ServedApp::NoClient) => Ok(()),
        (ServedApp::OfClient(_), ServedApp::NoClient) => Err(AnotherAppServed::ChildServesNoClient),
        (ServedApp::NoClient, ServedApp::OfClient(_)) => {
            Err(AnotherAppServed::WorkerServesNoClient)
        }
        (ServedApp::OfClient(of_worker), ServedApp::OfClient(of_child)) => {
            let differences = of_worker.differences_of_child(of_child);
            match differences.is_empty() {
                true => Ok(()),
                false => Err(AnotherAppServed::DefinitionsDiffer(differences)),
            }
        }
    }
}

#[cfg(test)]
mod tests;

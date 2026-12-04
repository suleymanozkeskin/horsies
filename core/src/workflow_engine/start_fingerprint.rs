//! The start command of a top-level workflow run, version 1
//! ([`StartCommandV1`]) or version 2 ([`StartCommandV2`]), and its
//! fingerprint: SHA-256 of one canonical JSON array. The rules are the rules
//! of the send fingerprint
//! (`EnqueueCommandV1`, `core/src/core/history/identity/fingerprint.rs`):
//! - the canonical form is one JSON array, as `serde_json` writes it (no
//!   space between tokens); the first element is the version;
//! - an absent value is JSON `null`;
//! - a stored text goes in as one JSON string that holds its bytes as the
//!   start stores them;
//! - the key is not in the command: the workflow id is not in it, as the send
//!   key is not in the send fingerprint.
//!
//! The command is what the start writes for the top-level workflow row and
//! for the node rows of that workflow, in the stored forms of the start
//! arguments (`StartArguments::top_start_command`, `start_statement.rs`).
//! The array of version 1:
//!
//! `[1, name, definition_key, on_error, output_task_index, success_policy, nodes]`
//!
//! `nodes` holds one array per node of the top-level workflow, in node index
//! order:
//!
//! `[task_index, node_id, task_name, input, queue_name, priority, dependencies,
//! args_from, workflow_context_from, allow_failed_dependencies, join_type, min_success,
//! task_options, retention_class_key, is_subworkflow, sub_definition_key,
//! sub_workflow_params]`
//!
//! The stored texts in it: `success_policy`; the node `input`; `dependencies`
//! (a JSON array of node indexes, in the given order); `args_from` (a JSON
//! object of key to node index, in key order); `workflow_context_from` (a JSON
//! array of node ids, NULL for no list and for an empty list); `task_options`
//! (with `good_until` merged in). The queue and the priority of a sub-workflow
//! node are their stored forms (`"default"`, `100`).
//!
//! Not in the command:
//! - the start call time (`sent_at`), the trace carrier and the resend
//!   setting: facts of one call, not of the command;
//! - the pre-built child workflows of the sub-workflow roots and their nodes:
//!   their ids are new on each call, and the registered builder makes them
//!   from the node input and the definition key, which are in the command;
//! - the failed-node records: the child builds make them;
//! - `max_retries`, `execution` and `good_until` of a node: the task options
//!   give them; `sub_workflow_name`: the task name gives it.
//!
//! Version 2 is the form of a command with a node whose tolerance is `ONLY`
//! or a node that declares an action (version 1 has no form for either). Its
//! array is the array of version 1 with the version `2`, and each node array
//! has 19 elements: the 17 of version 1 with `allow_failed_dependencies`
//! (element 10) replaced by two, `allow_failed_dependencies` (the stored kind
//! text, `NONE`, `ALL` or `ONLY`) and `allow_failed_dependency_indices` (the
//! stored list text, a JSON array of node indexes, or `null` on `NONE` and
//! `ALL`), and as element 19 `if_run_does_not_complete`: `null` for a node
//! that declares no action, else the array
//!
//! `[task_name, output_parameter, bound_arguments, queue_name, priority,
//! task_options, retention_class_key]`
//!
//! of the stored facts of the action (`bound_arguments` and `task_options`
//! as stored texts, `task_options` `null` for no options). `execution` and
//! `max_retries` of the action are not in it: its task options give them.
//! A command with no `ONLY` node and no action is version 1, so its digest
//! is the digest of a release before version 2 ([`StartCommand`]).
//!
//! A released version never changes its form: another form is a new version,
//! and the start compares the stored version with the digest.

use serde::ser::{Serialize, SerializeTuple, Serializer};
use sha2::{Digest, Sha256};

/// The version of the canonical form of [`StartCommandV1`].
pub(crate) const START_COMMAND_FINGERPRINT_VERSION: i16 = 1;

/// The version of the canonical form of [`StartCommandV2`].
pub(crate) const START_COMMAND_V2_FINGERPRINT_VERSION: i16 = 2;

/// Bytes of a start command fingerprint (SHA-256).
pub(crate) const START_COMMAND_FINGERPRINT_BYTES: usize = 32;

/// Elements of the canonical array of a [`StartCommandV1`].
const COMMAND_ELEMENTS: usize = 7;

/// Elements of the canonical array of a [`StartNodeV1`].
const NODE_ELEMENTS: usize = 17;

/// Elements of the canonical array of a [`StartNodeV2`].
const NODE_V2_ELEMENTS: usize = 19;

/// Elements of the canonical array of a [`StartNodeActionV2`].
const ACTION_ELEMENTS: usize = 7;

/// The fingerprint of a start command: its version and the SHA-256 digest of
/// its canonical form. Only [`StartCommandV1::fingerprint`] and
/// [`StartCommandV2::fingerprint`] make it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StartFingerprint {
    version: i16,
    digest: [u8; START_COMMAND_FINGERPRINT_BYTES],
}

impl StartFingerprint {
    /// The version of the canonical form:
    /// [`START_COMMAND_FINGERPRINT_VERSION`] or
    /// [`START_COMMAND_V2_FINGERPRINT_VERSION`]. Pure.
    pub(crate) fn version(&self) -> i16 {
        self.version
    }

    /// The SHA-256 digest of the canonical form. Pure.
    pub(crate) fn digest(&self) -> &[u8] {
        &self.digest
    }
}

/// The start command of a top-level workflow run, in the version that its
/// nodes take: version 1 when no node of the top-level workflow has the
/// tolerance `ONLY` and no node declares an action, version 2 otherwise.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum StartCommand<'a> {
    V1(StartCommandV1<'a>),
    V2(StartCommandV2<'a>),
}

impl StartCommand<'_> {
    /// The fingerprint of the command in its version. Pure.
    pub(crate) fn fingerprint(&self) -> StartFingerprint {
        match self {
            Self::V1(command) => command.fingerprint(),
            Self::V2(command) => command.fingerprint(),
        }
    }
}

/// The start command of a top-level workflow run, version 1: the values of
/// the top-level workflow row and of its node rows, in their stored forms
/// (module docs).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StartCommandV1<'a> {
    pub(crate) name: &'a str,
    pub(crate) definition_key: Option<&'a str>,
    /// `fail` or `pause`.
    pub(crate) on_error: &'a str,
    pub(crate) output_task_index: Option<i32>,
    /// The stored JSON text of the success policy.
    pub(crate) success_policy: Option<&'a str>,
    /// The nodes of the top-level workflow, in node index order.
    pub(crate) nodes: Vec<StartNodeV1<'a>>,
}

/// One node of a [`StartCommandV1`], in its stored form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StartNodeV1<'a> {
    pub(crate) task_index: i32,
    pub(crate) node_id: Option<&'a str>,
    pub(crate) task_name: &'a str,
    /// The encoded input text, as the client encoded it.
    pub(crate) input: &'a str,
    pub(crate) queue_name: &'a str,
    pub(crate) priority: i32,
    /// The stored JSON array of node indexes.
    pub(crate) dependencies: &'a str,
    /// The stored JSON object of key to node index, in key order.
    pub(crate) args_from: Option<&'a str>,
    /// The stored JSON array of node ids.
    pub(crate) workflow_context_from: Option<&'a str>,
    pub(crate) allow_failed_dependencies: bool,
    pub(crate) join_type: &'a str,
    pub(crate) min_success: Option<i32>,
    /// The stored task options text, with `good_until` merged in.
    pub(crate) task_options: Option<&'a str>,
    /// The retention class key of a task node; `None` on a sub-workflow node.
    pub(crate) retention_class_key: Option<&'a str>,
    pub(crate) is_subworkflow: bool,
    pub(crate) sub_definition_key: Option<&'a str>,
    /// `GIVEN` or `NOT_GIVEN` on a sub-workflow node; `None` on a task node.
    pub(crate) sub_workflow_params: Option<&'a str>,
}

impl StartCommandV1<'_> {
    /// The fingerprint of the command: SHA-256 of its canonical form,
    /// written into the digest as it is serialized (no copy of the inputs).
    /// Pure.
    ///
    /// # Panics
    ///
    /// When the serialization fails: the command holds texts, integers and
    /// booleans only, and the digest writer never fails (a defect).
    pub(crate) fn fingerprint(&self) -> StartFingerprint {
        StartFingerprint {
            version: START_COMMAND_FINGERPRINT_VERSION,
            digest: digest_of(self),
        }
    }

    /// The canonical form of the command, the bytes that
    /// [`Self::fingerprint`] digests. Pure.
    #[cfg(test)]
    pub(crate) fn canonical_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a start command serializes")
    }
}

/// The start command of a top-level workflow run, version 2: version 1 with
/// the stored tolerance kind and list of each node in place of the boolean,
/// and the action of each node (module docs).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StartCommandV2<'a> {
    pub(crate) name: &'a str,
    pub(crate) definition_key: Option<&'a str>,
    /// `fail` or `pause`.
    pub(crate) on_error: &'a str,
    pub(crate) output_task_index: Option<i32>,
    /// The stored JSON text of the success policy.
    pub(crate) success_policy: Option<&'a str>,
    /// The nodes of the top-level workflow, in node index order.
    pub(crate) nodes: Vec<StartNodeV2<'a>>,
}

/// One node of a [`StartCommandV2`], in its stored form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StartNodeV2<'a> {
    pub(crate) task_index: i32,
    pub(crate) node_id: Option<&'a str>,
    pub(crate) task_name: &'a str,
    /// The encoded input text, as the client encoded it.
    pub(crate) input: &'a str,
    pub(crate) queue_name: &'a str,
    pub(crate) priority: i32,
    /// The stored JSON array of node indexes.
    pub(crate) dependencies: &'a str,
    /// The stored JSON object of key to node index, in key order.
    pub(crate) args_from: Option<&'a str>,
    /// The stored JSON array of node ids.
    pub(crate) workflow_context_from: Option<&'a str>,
    /// The stored tolerance kind: `NONE`, `ALL` or `ONLY`.
    pub(crate) allow_failed_dependencies: &'static str,
    /// The stored JSON array of the tolerated node indexes on `ONLY`; `None`
    /// on `NONE` and `ALL`.
    pub(crate) allow_failed_dependency_indices: Option<String>,
    pub(crate) join_type: &'a str,
    pub(crate) min_success: Option<i32>,
    /// The stored task options text, with `good_until` merged in.
    pub(crate) task_options: Option<&'a str>,
    /// The retention class key of a task node; `None` on a sub-workflow node.
    pub(crate) retention_class_key: Option<&'a str>,
    pub(crate) is_subworkflow: bool,
    pub(crate) sub_definition_key: Option<&'a str>,
    /// `GIVEN` or `NOT_GIVEN` on a sub-workflow node; `None` on a task node.
    pub(crate) sub_workflow_params: Option<&'a str>,
    /// The action that the node declares; `None` for no action.
    pub(crate) action: Option<StartNodeActionV2<'a>>,
}

/// The action of a [`StartNodeV2`], in its stored form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StartNodeActionV2<'a> {
    pub(crate) task_name: &'a str,
    pub(crate) output_parameter: &'a str,
    /// The stored JSON object text of the bound arguments.
    pub(crate) bound_arguments: &'a str,
    pub(crate) queue_name: &'a str,
    pub(crate) priority: i32,
    /// The stored task options text; `None` for no options.
    pub(crate) task_options: Option<&'a str>,
    pub(crate) retention_class_key: &'a str,
}

impl StartCommandV2<'_> {
    /// The fingerprint of the command, version 2: SHA-256 of its canonical
    /// form, as [`StartCommandV1::fingerprint`]. Pure.
    ///
    /// # Panics
    ///
    /// When the serialization fails (a defect, as for version 1).
    pub(crate) fn fingerprint(&self) -> StartFingerprint {
        StartFingerprint {
            version: START_COMMAND_V2_FINGERPRINT_VERSION,
            digest: digest_of(self),
        }
    }

    /// The canonical form of the command, the bytes that
    /// [`Self::fingerprint`] digests. Pure.
    #[cfg(test)]
    pub(crate) fn canonical_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("a start command serializes")
    }
}

/// SHA-256 of the canonical form of `command`, written into the digest as it
/// is serialized (no copy of the inputs). Pure.
///
/// # Panics
///
/// When the serialization fails: a command holds texts, integers and
/// booleans only, and the digest writer never fails (a defect).
fn digest_of<T: Serialize>(command: &T) -> [u8; START_COMMAND_FINGERPRINT_BYTES] {
    let mut writer = DigestWriter(Sha256::new());
    serde_json::to_writer(&mut writer, command).expect(
        "a start command of texts, integers and booleans serializes into a writer that never \
         fails",
    );
    writer.0.finalize().into()
}

impl Serialize for StartCommandV1<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut array = serializer.serialize_tuple(COMMAND_ELEMENTS)?;
        array.serialize_element(&START_COMMAND_FINGERPRINT_VERSION)?;
        array.serialize_element(self.name)?;
        array.serialize_element(&self.definition_key)?;
        array.serialize_element(self.on_error)?;
        array.serialize_element(&self.output_task_index)?;
        array.serialize_element(&self.success_policy)?;
        array.serialize_element(&self.nodes)?;
        array.end()
    }
}

impl Serialize for StartNodeV1<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut array = serializer.serialize_tuple(NODE_ELEMENTS)?;
        array.serialize_element(&self.task_index)?;
        array.serialize_element(&self.node_id)?;
        array.serialize_element(self.task_name)?;
        array.serialize_element(self.input)?;
        array.serialize_element(self.queue_name)?;
        array.serialize_element(&self.priority)?;
        array.serialize_element(self.dependencies)?;
        array.serialize_element(&self.args_from)?;
        array.serialize_element(&self.workflow_context_from)?;
        array.serialize_element(&self.allow_failed_dependencies)?;
        array.serialize_element(self.join_type)?;
        array.serialize_element(&self.min_success)?;
        array.serialize_element(&self.task_options)?;
        array.serialize_element(&self.retention_class_key)?;
        array.serialize_element(&self.is_subworkflow)?;
        array.serialize_element(&self.sub_definition_key)?;
        array.serialize_element(&self.sub_workflow_params)?;
        array.end()
    }
}

impl Serialize for StartCommandV2<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut array = serializer.serialize_tuple(COMMAND_ELEMENTS)?;
        array.serialize_element(&START_COMMAND_V2_FINGERPRINT_VERSION)?;
        array.serialize_element(self.name)?;
        array.serialize_element(&self.definition_key)?;
        array.serialize_element(self.on_error)?;
        array.serialize_element(&self.output_task_index)?;
        array.serialize_element(&self.success_policy)?;
        array.serialize_element(&self.nodes)?;
        array.end()
    }
}

impl Serialize for StartNodeV2<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut array = serializer.serialize_tuple(NODE_V2_ELEMENTS)?;
        array.serialize_element(&self.task_index)?;
        array.serialize_element(&self.node_id)?;
        array.serialize_element(self.task_name)?;
        array.serialize_element(self.input)?;
        array.serialize_element(self.queue_name)?;
        array.serialize_element(&self.priority)?;
        array.serialize_element(self.dependencies)?;
        array.serialize_element(&self.args_from)?;
        array.serialize_element(&self.workflow_context_from)?;
        array.serialize_element(self.allow_failed_dependencies)?;
        array.serialize_element(&self.allow_failed_dependency_indices)?;
        array.serialize_element(self.join_type)?;
        array.serialize_element(&self.min_success)?;
        array.serialize_element(&self.task_options)?;
        array.serialize_element(&self.retention_class_key)?;
        array.serialize_element(&self.is_subworkflow)?;
        array.serialize_element(&self.sub_definition_key)?;
        array.serialize_element(&self.sub_workflow_params)?;
        array.serialize_element(&self.action)?;
        array.end()
    }
}

impl Serialize for StartNodeActionV2<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut array = serializer.serialize_tuple(ACTION_ELEMENTS)?;
        array.serialize_element(self.task_name)?;
        array.serialize_element(self.output_parameter)?;
        array.serialize_element(self.bound_arguments)?;
        array.serialize_element(self.queue_name)?;
        array.serialize_element(&self.priority)?;
        array.serialize_element(&self.task_options)?;
        array.serialize_element(self.retention_class_key)?;
        array.end()
    }
}

/// A writer that feeds each byte into a SHA-256 state. A write never fails.
struct DigestWriter(Sha256);

impl std::io::Write for DigestWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests;

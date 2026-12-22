//! Which app a process serves: the name of its worker and a digest of the
//! definitions that a child runs. The worker sends it in the init frame, and
//! each child compares it with the app that its own program serves
//! ([`served_app_refusal`]). Pure.

use std::fmt;

use sha2::{Digest, Sha256};

use crate::broker::registries::{
    TaskDeclaration, WorkflowDeclaration, WorkflowVersionBody, WorkflowVersionDeclaration,
};
use crate::worker::from_manifest::AppDefinitions;

/// The bytes of a [`DefinitionsDigest`]: the output of SHA-256.
const DEFINITIONS_DIGEST_BYTES: usize = 32;
/// The bytes of a digest that a boot failure names: enough to tell two
/// digests apart. All bytes are compared.
const NAMED_DIGEST_BYTES: usize = 6;

/// The digest of the tasks and the workflow versions of an app. Two processes
/// that run the same code of an app get the same digest: the order of the
/// declarations does not count.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct DefinitionsDigest([u8; DEFINITIONS_DIGEST_BYTES]);

impl DefinitionsDigest {
    /// The digest of what a child runs of `definitions`. The queues, the
    /// schedules, the retention classes and the settings of the cluster are
    /// the work of the worker process, and a child reads none of them. Pure.
    pub fn of(definitions: &AppDefinitions) -> Self {
        let AppDefinitions {
            tasks,
            workflows,
            workflow_versions,
            queues: _,
            retention_classes: _,
            error_codes: _,
            run_limits: _,
            code_schedules: _,
            cluster_settings: _,
        } = definitions;
        let mut digest = Sha256::new();
        for texts in [
            sorted(tasks.iter().map(task_text)),
            sorted(workflows.iter().map(workflow_text)),
            sorted(workflow_versions.iter().map(workflow_version_text)),
        ] {
            // The debug form of a list of texts escapes each text, so two
            // different lists never give one form.
            digest.update(format!("{texts:?}").as_bytes());
        }
        Self(digest.finalize().into())
    }

    /// The digest in lower case hexadecimal digits, as the init frame
    /// carries it.
    pub fn to_hex(self) -> String {
        hex_of(&self.0)
    }

    /// The digest that `text` writes; `None` when `text` is not 64 lower case
    /// hexadecimal digits.
    pub fn of_hex(text: &str) -> Option<Self> {
        let mut bytes = [0_u8; DEFINITIONS_DIGEST_BYTES];
        let digits = text.as_bytes();
        if digits.len() != DEFINITIONS_DIGEST_BYTES * 2 {
            return None;
        }
        for (byte, pair) in bytes.iter_mut().zip(digits.chunks_exact(2)) {
            *byte = hex_digit(pair[0])? * 16 + hex_digit(pair[1])?;
        }
        Some(Self(bytes))
    }

    /// The first digits, for a text that a person reads.
    fn named(self) -> String {
        hex_of(&self.0[..NAMED_DIGEST_BYTES])
    }
}

impl fmt::Debug for DefinitionsDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DefinitionsDigest({})", self.to_hex())
    }
}

fn hex_of(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The value of one lower case hexadecimal digit.
const fn hex_digit(digit: u8) -> Option<u8> {
    match digit {
        b'0'..=b'9' => Some(digit - b'0'),
        b'a'..=b'f' => Some(digit - b'a' + 10),
        _ => None,
    }
}

/// `texts` in order: the order of a declaration is no part of what it means.
fn sorted(texts: impl Iterator<Item = String>) -> Vec<String> {
    let mut texts: Vec<String> = texts.collect();
    texts.sort_unstable();
    texts
}

/// The debug forms of `members`, in order.
fn sorted_forms<T: fmt::Debug>(members: &[T]) -> Vec<String> {
    sorted(members.iter().map(|member| format!("{member:?}")))
}

fn task_text(task: &TaskDeclaration) -> String {
    let TaskDeclaration {
        name,
        placement,
        options,
        published_value_names,
    } = task;
    let published = sorted_forms(published_value_names);
    format!("{:?}", (name, placement, options, published))
}

fn workflow_text(workflow: &WorkflowDeclaration) -> String {
    let WorkflowDeclaration {
        name,
        form,
        signals,
        published_value_names,
    } = workflow;
    let signals = sorted_forms(signals);
    let published = sorted_forms(published_value_names);
    format!("{:?}", (name, form, signals, published))
}

fn workflow_version_body_text(body: &WorkflowVersionBody) -> String {
    match body {
        WorkflowVersionBody::Graph => "Graph".to_owned(),
        WorkflowVersionBody::DurableFunction {
            segment_limit,
            observed_definitions,
            sent_definitions,
        } => {
            let observed = sorted_forms(observed_definitions);
            let sent = sorted_forms(sent_definitions);
            format!("{:?}", (segment_limit, observed, sent))
        }
    }
}

fn workflow_version_text(declared: &WorkflowVersionDeclaration) -> String {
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
    let place = (wake_up_queue, wake_up_priority, execution_mode, run_limit);
    let ends = (run_deadline, retention, sorted_forms(run_hooks));
    let names = (sorted_forms(step_definitions), sorted_forms(signals));
    let body = workflow_version_body_text(body);
    format!("{:?}", (workflow_name, version, place, body, ends, names))
}

/// The app that a process serves.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServedApp {
    /// The worker of a client, with the definitions of the client.
    Worker {
        /// The name of the worker (`Worker("name", ...)`).
        worker_name: String,
        definitions: DefinitionsDigest,
    },
    /// No client with a worker serves: a worker that a test starts without a
    /// client, or the client of a child has no worker.
    NoWorkerOfClient,
}

impl fmt::Display for ServedApp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Worker {
                worker_name,
                definitions,
            } => write!(
                f,
                "the worker {worker_name:?} with the definitions {}",
                definitions.named()
            ),
            Self::NoWorkerOfClient => f.write_str("an app with no worker"),
        }
    }
}

/// Why a child does not serve the worker that started it: the child serves
/// another app. The same program gives the same answer at each start.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "this child serves {of_child}, and its worker process serves {of_worker}: the program reaches \
     another serve first, its files changed after the worker started, or it builds its definitions \
     in another way at each start"
)]
pub struct AnotherAppServed {
    pub of_worker: ServedApp,
    pub of_child: ServedApp,
}

/// Compares the app of the worker, from the init frame, with the app that the
/// program of the child serves.
///
/// Errors: [`AnotherAppServed`] when the name of the worker or the
/// definitions differ. Pure.
pub fn served_app_refusal(
    of_worker: &ServedApp,
    of_child: &ServedApp,
) -> Result<(), AnotherAppServed> {
    match of_worker == of_child {
        true => Ok(()),
        false => Err(AnotherAppServed {
            of_worker: of_worker.clone(),
            of_child: of_child.clone(),
        }),
    }
}

#[cfg(test)]
mod tests;

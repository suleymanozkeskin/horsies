//! All definitions of one app, and the codec of its values.

use std::sync::Arc;

use super::{
    ClusterSettingsDeclaration, CodeSchedules, QueueDeclaration, RetentionClassDeclaration,
    RunLimitDeclaration, SegmentStepLimit, TaskDeclaration, WorkflowDeclaration,
    WorkflowVersionBody, WorkflowVersionDeclaration,
};
use crate::core::value_codec::ValueCodec;

/// The app's definitions that a worker registers, besides its served
/// queues and its process: the registration input. The client bridges
/// build it from their `Definitions`; the API passes them at run time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppDefinitions {
    /// The queues that the tasks and the workflows of the app declare: name,
    /// priority and cap. The check refuses a priority outside 1 to 100 for
    /// each of them, with or without a worker.
    pub queues: Vec<QueueDeclaration>,
    pub retention_classes: Vec<RetentionClassDeclaration>,
    pub error_codes: Vec<String>,
    pub run_limits: Vec<RunLimitDeclaration>,
    pub tasks: Vec<TaskDeclaration>,
    pub workflows: Vec<WorkflowDeclaration>,
    pub workflow_versions: Vec<WorkflowVersionDeclaration>,
    pub code_schedules: CodeSchedules,
    pub cluster_settings: ClusterSettingsDeclaration,
}

impl AppDefinitions {
    /// The segment step limit of the durable function `name` version `version`,
    /// from its checked declaration; none for a graph or an absent version.
    pub fn durable_segment_limit(&self, name: &str, version: i16) -> Option<SegmentStepLimit> {
        self.workflow_versions.iter().find_map(|declared| {
            match (
                &declared.body,
                declared.workflow_name == name && declared.version == version,
            ) {
                (WorkflowVersionBody::DurableFunction { segment_limit, .. }, true) => {
                    Some(*segment_limit)
                }
                (WorkflowVersionBody::DurableFunction { .. }, false)
                | (WorkflowVersionBody::Graph, true | false) => None,
            }
        })
    }

    /// The segment step limit of each durable function version, by workflow
    /// name and version.
    pub fn durable_segment_limits(
        &self,
    ) -> std::collections::HashMap<(String, i16), SegmentStepLimit> {
        self.workflow_versions
            .iter()
            .filter_map(|declared| match &declared.body {
                WorkflowVersionBody::DurableFunction { segment_limit, .. } => Some((
                    (declared.workflow_name.clone(), declared.version),
                    *segment_limit,
                )),
                WorkflowVersionBody::Graph => None,
            })
            .collect()
    }
}

/// How the app stores its values.
#[derive(Clone)]
pub enum AppCodec {
    /// The values are stored as the client encoded them.
    PlainValues,
    /// The values pass this codec (for example an encryption) on their way
    /// to and from the database.
    Codec(Arc<dyn ValueCodec>),
}

impl AppCodec {
    /// The codec in the form of the coordinator. Pure.
    pub(crate) fn as_coordinator_codec(&self) -> Option<Arc<dyn ValueCodec>> {
        match self {
            Self::PlainValues => None,
            Self::Codec(codec) => Some(Arc::clone(codec)),
        }
    }
}

//! Stored origin classification for claimed tasks.

use serde::{Deserialize, Serialize};

/// Where a claimed task comes from: a plain task, or a node of a graph.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TaskOrigin {
    Plain,
    GraphNode,
}

/// The stored text of a task origin is not one this worker decodes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnknownTaskOrigin {
    pub text: String,
}

impl std::fmt::Display for UnknownTaskOrigin {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "task_origin '{}' is not PLAIN or GRAPH_NODE",
            self.text,
        )
    }
}

impl std::error::Error for UnknownTaskOrigin {}

impl TaskOrigin {
    /// The text stored in `horsies_tasks.task_origin`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::GraphNode => "GRAPH_NODE",
        }
    }

    /// Decodes the stored text. Any other text is an error that names it.
    pub fn parse(text: &str) -> Result<Self, UnknownTaskOrigin> {
        match text {
            "PLAIN" => Ok(Self::Plain),
            "GRAPH_NODE" => Ok(Self::GraphNode),
            other => Err(UnknownTaskOrigin {
                text: other.to_owned(),
            }),
        }
    }
}

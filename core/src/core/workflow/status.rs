use serde::{Deserialize, Serialize};

/// The state of a run.
///
/// State machine:
///   ACTIVE → COMPLETED
///          → FAILED (on task failure with on_error=FAIL)
///          → PAUSED (on task failure with on_error=PAUSE)
///          → CANCELLED (user requested)
///   PAUSED → ACTIVE (resume), CANCELLED, EXPIRED (paused past the configured lifetime)
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    horsies_core_derive::CodeCatalog,
)]
// The client catalog class keeps its name, WorkflowStatus.
#[code_catalog(
    module = "status",
    class = "WorkflowStatus",
    values = "equal_text",
    terminal_states = "WORKFLOW_TERMINAL_STATES"
)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RunState {
    /// The run is in progress: started, with nodes to run or running.
    Active,
    /// All tasks terminal and success criteria met.
    #[code_catalog(terminal)]
    Completed,
    /// A task failed and on_error=FAIL (or no success case satisfied).
    #[code_catalog(terminal)]
    Failed,
    /// A task failed with on_error=PAUSE; awaiting resume() or cancel().
    Paused,
    /// User cancelled via WorkflowHandle.cancel().
    #[code_catalog(terminal)]
    Cancelled,
    /// A paused workflow exceeded `paused_workflow_cancel_after`.
    #[code_catalog(terminal)]
    Expired,
}

impl RunState {
    /// Every run state, in lifecycle order.
    pub const ALL: [Self; 6] = [
        Self::Active,
        Self::Completed,
        Self::Failed,
        Self::Paused,
        Self::Cancelled,
        Self::Expired,
    ];

    /// The text that the run table stores for this state. Pure.
    pub const fn stored_text(self) -> &'static str {
        match self {
            Self::Active => "ACTIVE",
            Self::Completed => "COMPLETED",
            Self::Failed => "FAILED",
            Self::Paused => "PAUSED",
            Self::Cancelled => "CANCELLED",
            Self::Expired => "EXPIRED",
        }
    }

    /// Whether this status represents a final state (no further transitions).
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Failed | Self::Cancelled | Self::Expired
        )
    }
}

impl TryFrom<&str> for RunState {
    type Error = String;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value {
            "ACTIVE" => Ok(Self::Active),
            "COMPLETED" => Ok(Self::Completed),
            "FAILED" => Ok(Self::Failed),
            "PAUSED" => Ok(Self::Paused),
            "CANCELLED" => Ok(Self::Cancelled),
            "EXPIRED" => Ok(Self::Expired),
            unknown => Err(unknown.to_owned()),
        }
    }
}

/// Terminal workflow states (no further transitions).
pub const WORKFLOW_TERMINAL_STATES: &[RunState] = &[
    RunState::Completed,
    RunState::Failed,
    RunState::Cancelled,
    RunState::Expired,
];

impl std::fmt::Display for RunState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.stored_text())
    }
}

/// Status of a single task/node within a workflow.
///
/// State machine:
///   PENDING → READY → ENQUEUED → RUNNING → COMPLETED
///                                         → FAILED
///                   → SKIPPED (deps failed and allow_failed_dependencies=False)
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    horsies_core_derive::CodeCatalog,
)]
#[code_catalog(
    module = "status",
    values = "equal_text",
    terminal_states = "WORKFLOW_NODE_TERMINAL_STATES"
)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WorkflowNodeStatus {
    /// Waiting for dependencies to become terminal.
    Pending,
    /// Dependencies satisfied, waiting to be enqueued.
    Ready,
    /// Task created in tasks table, waiting for worker.
    Enqueued,
    /// Worker is executing the task (or child workflow is running).
    Running,
    /// Task succeeded (result is Ok).
    #[code_catalog(terminal)]
    Completed,
    /// Task failed (result is Err).
    #[code_catalog(terminal)]
    Failed,
    /// Skipped due to upstream failure, condition, or quorum impossible.
    #[code_catalog(terminal)]
    Skipped,
}

impl WorkflowNodeStatus {
    /// Whether this status represents a final state (no further transitions).
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Skipped)
    }
}

/// Terminal workflow task states (no further transitions).
pub const WORKFLOW_NODE_TERMINAL_STATES: &[WorkflowNodeStatus] = &[
    WorkflowNodeStatus::Completed,
    WorkflowNodeStatus::Failed,
    WorkflowNodeStatus::Skipped,
];

/// Terminal workflow task status string values for SQL IN clauses.
pub const WF_TASK_TERMINAL_VALUES: &[&str] = &["COMPLETED", "FAILED", "SKIPPED"];

impl std::fmt::Display for WorkflowNodeStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Pending => write!(f, "PENDING"),
            Self::Ready => write!(f, "READY"),
            Self::Enqueued => write!(f, "ENQUEUED"),
            Self::Running => write!(f, "RUNNING"),
            Self::Completed => write!(f, "COMPLETED"),
            Self::Failed => write!(f, "FAILED"),
            Self::Skipped => write!(f, "SKIPPED"),
        }
    }
}

/// Error handling policy for workflows when a task fails.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnError {
    /// Continue DAG resolution but mark workflow as will-fail.
    /// Skip tasks without allow_failed_dependencies.
    Fail,
    /// Pause workflow immediately. No new tasks enqueued until resume().
    Pause,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn run_state_terminal() {
        assert!(RunState::Completed.is_terminal());
        assert!(RunState::Failed.is_terminal());
        assert!(RunState::Cancelled.is_terminal());
        assert!(RunState::Expired.is_terminal());
        assert!(!RunState::Active.is_terminal());
        assert!(!RunState::Paused.is_terminal());
    }

    /// `ACTIVE` reads as the active state; `PENDING` and `RUNNING`, which the run-tables migration maps to it,
    /// are unknown values.
    #[test]
    fn run_state_reads_active_and_refuses_the_mapped_states() {
        assert_eq!(RunState::try_from("ACTIVE"), Ok(RunState::Active));
        assert_eq!(RunState::Active.to_string(), "ACTIVE");
        assert_eq!(RunState::try_from("PENDING"), Err("PENDING".to_owned()));
        assert_eq!(RunState::try_from("RUNNING"), Err("RUNNING".to_owned()));
    }

    #[test]
    fn workflow_task_status_terminal() {
        assert!(WorkflowNodeStatus::Completed.is_terminal());
        assert!(WorkflowNodeStatus::Failed.is_terminal());
        assert!(WorkflowNodeStatus::Skipped.is_terminal());
        assert!(!WorkflowNodeStatus::Pending.is_terminal());
        assert!(!WorkflowNodeStatus::Ready.is_terminal());
        assert!(!WorkflowNodeStatus::Enqueued.is_terminal());
        assert!(!WorkflowNodeStatus::Running.is_terminal());
    }

    #[test]
    fn run_state_serde() {
        let status = RunState::Paused;
        let json = serde_json::to_string(&status).unwrap();
        assert_eq!(json, "\"PAUSED\"");
        let back: RunState = serde_json::from_str(&json).unwrap();
        assert_eq!(back, status);
    }

    #[test]
    fn workflow_terminal_states_constant_matches_method() {
        for &s in WORKFLOW_TERMINAL_STATES {
            assert!(s.is_terminal(), "{:?} should be terminal", s);
        }
        let all = [
            RunState::Active,
            RunState::Completed,
            RunState::Failed,
            RunState::Paused,
            RunState::Cancelled,
            RunState::Expired,
        ];
        for s in all {
            assert_eq!(
                s.is_terminal(),
                WORKFLOW_TERMINAL_STATES.contains(&s),
                "{:?} mismatch",
                s,
            );
        }
    }

    #[test]
    fn workflow_task_terminal_states_constant_matches_method() {
        for &s in WORKFLOW_NODE_TERMINAL_STATES {
            assert!(s.is_terminal(), "{:?} should be terminal", s);
        }
        assert_eq!(
            WORKFLOW_NODE_TERMINAL_STATES.len(),
            WF_TASK_TERMINAL_VALUES.len()
        );
        for (&status, &value) in WORKFLOW_NODE_TERMINAL_STATES
            .iter()
            .zip(WF_TASK_TERMINAL_VALUES)
        {
            assert_eq!(status.to_string(), value);
        }
    }

    #[test]
    fn on_error_serde() {
        let policy = OnError::Pause;
        let json = serde_json::to_string(&policy).unwrap();
        assert_eq!(json, "\"pause\"");
        let back: OnError = serde_json::from_str(&json).unwrap();
        assert_eq!(back, policy);
    }
}

//! Plain domain records of operator repair. No Perennial name.

#[derive(Debug, Clone)]
pub enum RepairAction {
    Unblocked,
    MovedToVersion(u16),
    LeftAlone {
        reason: String,
    },
    CommandRefused {
        command: &'static str,
        detail: String,
    },
}

impl RepairAction {
    pub fn describe(&self) -> String {
        match self {
            RepairAction::Unblocked => "unblocked".to_string(),
            RepairAction::MovedToVersion(version) => format!("moved to version {version}"),
            RepairAction::LeftAlone { reason } => format!("left alone ({reason})"),
            RepairAction::CommandRefused { command, detail } => {
                format!("{command} refused: {detail}")
            }
        }
    }
}

#[derive(Debug, Clone)]
pub struct RepairRecord {
    pub run_id: String,
    pub action: RepairAction,
}

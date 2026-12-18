use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MatchRewardInput {
    pub match_id: String,
    pub player_id: String,
    pub gold_amount: u64,
    pub xp_amount: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MatchRewardOutput {
    pub ledger_entry_id: String,
    pub new_balance: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AntiCheatInput {
    pub match_id: String,
    pub replay_blob_uri: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AntiCheatOutput {
    pub match_id: String,
    pub flagged_players: Vec<String>,
}

/// Whether a check entry stops the build or only informs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DiagnosticSeverity {
    Problem,
    Finding,
}

#[derive(Debug, Clone)]
pub struct CiDiagnostic {
    pub source_profile: String,
    pub code: String,
    pub severity: DiagnosticSeverity,
    pub subject: String,
    pub detail_and_fix_hint: String,
}

#[derive(Debug, Clone)]
pub struct CiCheckReport {
    pub definitions_checked: u32,
    pub builders_run: u32,
    pub profiles_checked: u32,
    pub diagnostics: Vec<CiDiagnostic>,
}

impl CiCheckReport {
    /// The check passes when no entry is a problem (findings only inform).
    pub fn passed(&self) -> bool {
        self.diagnostics
            .iter()
            .all(|diagnostic| diagnostic.severity == DiagnosticSeverity::Finding)
    }
}

#[derive(Debug, Clone)]
pub struct WorkerStartupOutcome {
    pub exit_code_number: u8,
    pub message: String,
    pub problems: Vec<CiDiagnostic>,
}

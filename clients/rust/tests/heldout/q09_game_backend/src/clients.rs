use super::domain::{AntiCheatOutput, MatchRewardInput, MatchRewardOutput};

#[derive(Debug, Clone)]
pub enum GameServiceError {
    BackendUnavailable(String),
    PlayerSuspended(String),
    ReplayCorrupt(String),
}

pub struct PlayerEconomyClient;

impl PlayerEconomyClient {
    pub fn connect() -> Self {
        Self
    }

    /// Credits match rewards idempotently using the attempt's operation_key alone.
    pub async fn credit_reward(
        &self,
        input: &MatchRewardInput,
        operation_key: &str,
    ) -> Result<MatchRewardOutput, GameServiceError> {
        Ok(MatchRewardOutput {
            ledger_entry_id: format!("reward:{operation_key}"),
            new_balance: input.gold_amount,
        })
    }
}

pub struct NativeAntiCheatEngine;

impl NativeAntiCheatEngine {
    pub fn open() -> Self {
        Self
    }

    pub fn scan_replay(
        &self,
        match_id: &str,
        replay_blob_uri: &str,
        operation_key: &str,
    ) -> Result<AntiCheatOutput, GameServiceError> {
        let _ = (replay_blob_uri, operation_key);
        Ok(AntiCheatOutput {
            match_id: match_id.to_string(),
            flagged_players: Vec::new(),
        })
    }
}

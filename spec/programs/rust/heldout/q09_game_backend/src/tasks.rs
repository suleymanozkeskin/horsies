use std::time::Duration;

use perennial::blocking;
use perennial::{
    Attempt, AttemptStop, BlockingTask, BlockingTaskSpec, Execution, OnStopRequest,
    PROCESS_LOSS_CODES, PerennialError, Queue, Retention, Retry, Task, TaskSpec,
};
use serde::{Deserialize, Serialize};

use super::clients::{GameServiceError, NativeAntiCheatEngine, PlayerEconomyClient};
use super::domain::{AntiCheatInput, AntiCheatOutput, MatchRewardInput, MatchRewardOutput};

pub const REWARDS_QUEUE: Queue = Queue::new("game.rewards", 20);
pub const ANTICHEAT_QUEUE: Queue = Queue::new("game.anticheat", 40);

#[derive(Debug, Clone, Serialize, Deserialize, PerennialError)]
pub enum RewardError {
    #[perennial(code = "ECONOMY_UNAVAILABLE")]
    EconomyUnavailable { message: String },
    #[perennial(code = "PLAYER_SUSPENDED")]
    PlayerSuspended { player_id: String },
}

#[derive(Debug, Clone, Serialize, Deserialize, PerennialError)]
pub enum AntiCheatError {
    #[perennial(code = "ENGINE_UNAVAILABLE")]
    EngineUnavailable { message: String },
    #[perennial(code = "REPLAY_CORRUPT")]
    ReplayCorrupt { detail: String },
}

fn reward_error(error: GameServiceError) -> RewardError {
    match error {
        GameServiceError::BackendUnavailable(message) => {
            RewardError::EconomyUnavailable { message }
        }
        GameServiceError::PlayerSuspended(player_id) => RewardError::PlayerSuspended { player_id },
        GameServiceError::ReplayCorrupt(message) => RewardError::EconomyUnavailable { message },
    }
}

fn anticheat_error(error: GameServiceError) -> AntiCheatError {
    match error {
        GameServiceError::BackendUnavailable(message) => {
            AntiCheatError::EngineUnavailable { message }
        }
        GameServiceError::ReplayCorrupt(detail) => AntiCheatError::ReplayCorrupt { detail },
        GameServiceError::PlayerSuspended(detail) => AntiCheatError::ReplayCorrupt { detail },
    }
}

pub struct GrantMatchReward;

#[perennial::task]
impl Task for GrantMatchReward {
    const NAME: &'static str = "game.grant_match_reward";
    type Input = MatchRewardInput;
    type Output = MatchRewardOutput;
    type Error = RewardError;

    fn spec() -> TaskSpec<Self> {
        let retry = Retry::exponential(5, Duration::from_secs(5), Duration::from_secs(60))
            .jitter_pct(20)
            .on(RewardError::ECONOMY_UNAVAILABLE)
            .on_built_in(PROCESS_LOSS_CODES);
        TaskSpec::new(Execution::Shared, Duration::from_secs(60))
            .queue(REWARDS_QUEUE)
            .retry(retry)
            .retention(Retention::days(30))
            .cancel_grace(Duration::from_secs(15))
    }

    async fn run(
        attempt: Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let economy = PlayerEconomyClient::connect();
        economy
            .credit_reward(&input, attempt.operation_key())
            .await
            .map_err(|error| reward_error(error).into())
    }
}

pub struct RunAntiCheatScan;

#[perennial::task]
impl BlockingTask for RunAntiCheatScan {
    const NAME: &'static str = "game.run_anticheat_scan";
    type Input = AntiCheatInput;
    type Output = AntiCheatOutput;
    type Error = AntiCheatError;

    fn spec() -> BlockingTaskSpec<Self> {
        let retry = Retry::fixed(3, Duration::from_secs(10))
            .on(AntiCheatError::ENGINE_UNAVAILABLE)
            .on_built_in(PROCESS_LOSS_CODES);
        BlockingTaskSpec::new(Execution::Isolated, Duration::from_secs(180))
            .queue(ANTICHEAT_QUEUE)
            .retry(retry)
            .retention(Retention::days(30))
            .cancel_grace(Duration::from_secs(20))
            .on_stop_request(OnStopRequest::KillAfterGrace)
    }

    fn run(
        attempt: blocking::Attempt,
        input: Self::Input,
    ) -> Result<Self::Output, AttemptStop<Self::Error>> {
        let engine = NativeAntiCheatEngine::open();
        engine
            .scan_replay(
                &input.match_id,
                &input.replay_blob_uri,
                attempt.operation_key(),
            )
            .map_err(|error| anticheat_error(error).into())
    }
}

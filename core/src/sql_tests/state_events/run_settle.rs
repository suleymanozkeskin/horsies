//! The end of a pair: the run goes on with its due work until it ends.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use super::run_table::{Does, Entry, OpenRun, RunEvent, RunState};
use super::run_world::{RunSubject, RunWorld};
use super::standing::{Command, RunningSteps, Standing};

/// Test tuning: a run of the walk settles in far fewer steps.
const SETTLE_STEPS: usize = 40;

impl RunWorld {
    /// Sends the next event that brings `run` nearer to its end.
    async fn settle_step(&self, subject: &mut RunSubject, run: OpenRun) -> Result<(), String> {
        let step_is_due = self.step_is_due(subject.run).await;
        let event = match (run.entry, run.standing) {
            (Entry::Due, _) => RunEvent::Claim,
            (Entry::Claimed, _) => RunEvent::Begin,
            (Entry::Begun | Entry::BegunBeforeTheEnding, _) => RunEvent::Turn(Does::Return),
            (Entry::Absent | Entry::Later, _) if step_is_due => RunEvent::StepBegins,
            (Entry::Absent | Entry::Later, _) if subject.step.runs() => RunEvent::StepEnds,
            (
                Entry::Absent | Entry::Later,
                Standing::Active
                | Standing::Paused(_)
                | Standing::Quarantined
                | Standing::QuarantinedWhilePaused(_)
                | Standing::QuarantinedWhileEnding(_),
            ) => RunEvent::Command(Command::Cancel(RunningSteps::Stop)),
            (Entry::Absent | Entry::Later, Standing::Ending(_)) => {
                return Err(format!("the ending waits for nothing: {run:?}"));
            }
        };
        let _answer = Box::pin(self.send_event(subject, event)).await;
        Ok(())
    }

    /// Runs `subject` to its end. Gives one text for each thing that is wrong: a run
    /// that does not end, or a row of open work that an ended run leaves.
    pub(super) async fn settle_run(&self, mut subject: RunSubject) -> Vec<String> {
        for _ in 0..SETTLE_STEPS {
            match self.read_state(subject.run).await {
                Ok(RunState::Ended(_)) => return self.leftovers(subject.run).await,
                Ok(RunState::Open(run)) => {
                    if let Err(stuck) = self.settle_step(&mut subject, run).await {
                        return vec![stuck];
                    }
                }
                Err(unknown) => return vec![unknown],
            }
        }
        vec![format!("the run does not end in {SETTLE_STEPS} steps")]
    }
}

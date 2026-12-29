//! Shared reads and waits of the scenarios: the open steps of a run, the suspension of a run, the child runs of a step,
//! the starts and effects of the ledger, and the end of a run with a message that names its cause.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use chrono::{DateTime, Utc};
use perennial::{
    AttemptEnd, AttemptFacts as AttemptRead, Client, RunId, StepFacts, StepKind, StepStateCode,
    WaitAnswer, WaitError, WakeUpEndCode, WorkflowRef, WorkflowRunEvent,
};

use crate::harness::{try_wait_until, wait_until};
use crate::invariants::{self, BodyKey, StepAddress};
use crate::ledger;
use crate::liveness::STEP_BOUND;

/// The run has a step of `kind` that has not ended.
pub async fn open_step_of_kind<W: WorkflowRef>(app: &Client, run: &W, kind: StepKind) -> bool {
    invariants::steps(app, run)
        .await
        .iter()
        .any(|step| matches!(step, StepFacts::Open(open) if open.kind == kind))
}

/// Wait until the run has a step of `kind` that has not ended.
pub async fn wait_for_open_step<W: WorkflowRef>(app: &Client, run: &W, kind: StepKind, what: &str) {
    wait_until(
        async || open_step_of_kind(app, run, kind).await.then_some(()),
        STEP_BOUND,
        what,
    )
    .await;
}

/// The last wake-up of the run left it waiting, for an event only or also for a time: the run holds no seat.
pub async fn last_wake_up_suspended<W: WorkflowRef>(app: &Client, run: &W) -> bool {
    let last = invariants::history(app, run)
        .await
        .into_iter()
        .rev()
        .find_map(|row| match row.event {
            WorkflowRunEvent::WakeUpEnded { ended_how, .. } => Some(ended_how),
            _ => None,
        });
    matches!(
        last,
        Some(WakeUpEndCode::Suspended | WakeUpEndCode::ReArmed)
    )
}

/// The run waits in an open step of `kind` and holds no seat.
pub async fn suspended_in_step_of_kind<W: WorkflowRef>(
    app: &Client,
    run: &W,
    kind: StepKind,
) -> bool {
    open_step_of_kind(app, run, kind).await && last_wake_up_suspended(app, run).await
}

/// The times and states of every record of the steps of `kind` of a run, in order.
pub async fn step_record_times<W: WorkflowRef>(
    app: &Client,
    run: &W,
    kind: StepKind,
) -> Vec<(DateTime<Utc>, StepStateCode)> {
    invariants::history(app, run)
        .await
        .into_iter()
        .filter_map(|row| match row.event {
            WorkflowRunEvent::StepRecorded {
                kind: recorded,
                state,
                ..
            } if recorded == kind => Some((row.at, state)),
            _ => None,
        })
        .collect()
}

/// The numbers of the steps of `kind` of a run, in order.
pub async fn step_numbers_of_kind<W: WorkflowRef>(
    app: &Client,
    run: &W,
    kind: StepKind,
) -> Vec<u32> {
    invariants::steps(app, run)
        .await
        .iter()
        .filter(|step| step.kind() == kind)
        .map(StepFacts::number)
        .collect()
}

/// The attempts that `app.attempts` reads for one `(body, key)` of the ledger.
#[derive(Debug, Clone)]
pub struct AttemptsOfBody {
    pub label: BodyKey,
    pub attempts: Vec<AttemptRead>,
}

/// history_matches_effects, for task steps: for each `(body, key)` the attempts that `app.attempts` reads are as many as
/// the body starts of the ledger, and the completed attempts are as many as the effects of the body (the effect has the
/// name of the body unless `effect_of_body` names another).
pub async fn check_attempts_match_ledger(
    url: &str,
    runs: &[AttemptsOfBody],
    effect_of_body: &[(&str, &str)],
) {
    let effects: BTreeMap<(String, String), ledger::Effect> = match ledger::effects(url).await {
        Ok(found) => found
            .into_iter()
            .map(|effect| ((effect.effect.clone(), effect.key.clone()), effect))
            .collect(),
        Err(error) => panic!("read the effects of the ledger: {error}"),
    };
    let starts = invariants::ledger_starts(url, None).await;
    for run in runs {
        let (body, key) = (&run.label.0, &run.label.1);
        invariants::check_attempt_sequence(&run.attempts, &format!("{body} {key}"));
        let starts_here: Vec<ledger::BodyStart> = starts
            .iter()
            .filter(|start| &start.body == body && &start.key == key)
            .cloned()
            .collect();
        invariants::check_attempt_starts(&starts_here, &run.attempts, &format!("{body} {key}"));
        assert_eq!(
            run.attempts.len(),
            starts_here.len(),
            "{body} {key}: {} attempts, {} body starts",
            run.attempts.len(),
            starts_here.len()
        );
        let completed: Vec<u32> = run
            .attempts
            .iter()
            .filter_map(|attempt| match attempt {
                AttemptRead::Ended(ended) if matches!(ended.end, AttemptEnd::Completed { .. }) => {
                    Some(ended.number)
                }
                AttemptRead::Ended(_) | AttemptRead::Open(_) | AttemptRead::ReleasedAtDrain(_) => {
                    None
                }
            })
            .collect();
        let effect = effect_of_body
            .iter()
            .find(|(named, _)| named == body)
            .map_or(body.as_str(), |(_, effect)| *effect);
        let applied = effects.get(&(effect.to_owned(), key.clone()));
        assert_eq!(
            completed.len(),
            usize::from(applied.is_some()),
            "{body} {key}: {} completed attempts, {} effects applied",
            completed.len(),
            usize::from(applied.is_some())
        );
        if let Some(effect) = applied {
            assert_eq!(
                completed,
                vec![effect.attempt],
                "{body} {key}: completed attempts {completed:?}, but the effect was applied by attempt {}",
                effect.attempt
            );
        }
    }
}

/// `app.wait` of a run that must end within `bound`; a run that stays open fails with its state, its steps and the kinds
/// of its history events, so a failed scenario names its cause.
pub async fn wait_for_end<W: WorkflowRef>(
    app: &Client,
    run: &W,
    bound: Duration,
) -> Result<W::Output, WaitError<W::Error, W::EndReason>> {
    match app.wait(run, bound).await {
        Ok(WaitAnswer::Completed(value)) => Ok(value),
        Ok(WaitAnswer::StillOpen(open)) => {
            panic!(
                "run {} did not end within {} s: still open in {:?}; {}",
                run.id(),
                bound.as_secs(),
                open.state,
                describe_run(app, run).await
            )
        }
        Err(failure) => Err(failure),
    }
}

/// The state, the steps and the history event kinds of a workflow run, for the message of a failed wait.
pub async fn describe_run<W: WorkflowRef>(app: &Client, run: &W) -> String {
    let state = match app.state(run).await {
        Ok(state) => format!("{}", state.state),
        Err(reason) => format!("(unreadable: {reason})"),
    };
    let steps: Vec<String> = invariants::steps(app, run)
        .await
        .iter()
        .map(|step| format!("{step} #{} {:?}", step.number(), step.kind()))
        .collect();
    let kinds: Vec<&str> = invariants::history(app, run)
        .await
        .iter()
        .map(|row| invariants::event_kind(&row.event))
        .collect();
    format!("state {state}; steps {steps:?}; history {kinds:?}")
}

/// The run that step or node `step` of `parent` made, once it made it.
pub async fn child_run<W: WorkflowRef>(
    app: &Client,
    parent: &W,
    step: StepAddress<'_>,
    what: &str,
) -> RunId {
    wait_until(
        async || invariants::step_run_id(app, parent, step).await,
        STEP_BOUND,
        what,
    )
    .await
}

/// Wait until the body `body` has started `count` times for every key in `keys`.
pub async fn wait_body_keys(url: &str, body: &str, keys: &[&str], count: usize) {
    let read = async || {
        let starts = invariants::ledger_starts(url, Some(body)).await;
        keys.iter()
            .all(|key| starts.iter().filter(|start| start.key == *key).count() >= count)
            .then_some(())
    };
    let what = format!("{count} start(s) of {body} for {keys:?}");
    if try_wait_until(read, STEP_BOUND).await.is_none() {
        let seen: Vec<(String, String)> = invariants::ledger_starts(url, None)
            .await
            .into_iter()
            .map(|start| (start.body, start.key))
            .collect();
        panic!(
            "{what}: not reached within {} s; the ledger holds the starts {seen:?}",
            STEP_BOUND.as_secs()
        );
    }
}

/// Wait until every key in `keys` has the effect `effect` in the ledger.
pub async fn wait_effect_keys(url: &str, effect: &str, keys: &[&str]) {
    let read = async || {
        let applied: BTreeSet<String> = match ledger::effects(url).await {
            Ok(found) => found
                .into_iter()
                .filter(|found| found.effect == effect)
                .map(|found| found.key)
                .collect(),
            Err(error) => panic!("read the effects of the ledger: {error}"),
        };
        keys.iter().all(|key| applied.contains(*key)).then_some(())
    };
    wait_until(
        read,
        STEP_BOUND,
        &format!("the effect {effect} for {keys:?}"),
    )
    .await;
}

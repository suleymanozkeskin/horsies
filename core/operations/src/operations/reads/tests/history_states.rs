//! The state of a run after each state change of its history, replayed from
//! the state of its start (no database).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::operations::reads::history_events::{
    end_event_seq, states_after_events, HistoryBuildError,
};
use perennial_core_model::catalog::{
    QuarantineReason, WorkflowEventKind, WorkflowRunState, WorkflowStateChangeCause,
};
use perennial_core_store::broker::workflow_history::StateEventRow;

fn change(seq: i64, cause: WorkflowStateChangeCause) -> StateEventRow {
    StateEventRow {
        seq,
        kind: WorkflowEventKind::StateChange,
        code: cause.to_db_code(),
    }
}

fn quarantine(seq: i64) -> StateEventRow {
    StateEventRow {
        seq,
        kind: WorkflowEventKind::Quarantined,
        code: QuarantineReason::WorkflowCodeRaised.to_db_code(),
    }
}

fn states_of_open_run(events: &[StateEventRow]) -> Vec<WorkflowRunState> {
    let by_seq = states_after_events(events, None).expect("the events follow each other");
    events.iter().map(|event| by_seq[&event.seq]).collect()
}

fn states(events: &[StateEventRow]) -> Vec<WorkflowRunState> {
    let by_seq = states_after_events(events, Some(WorkflowRunState::Cancelled))
        .expect("the events follow each other");
    events.iter().map(|event| by_seq[&event.seq]).collect()
}

#[test]
fn a_pause_and_a_resume_move_a_run_to_paused_and_back_to_active() {
    use WorkflowStateChangeCause as C;
    assert_eq!(
        states(&[change(1, C::PausedByOperator), change(2, C::ResumedByRun)]),
        vec![WorkflowRunState::Paused, WorkflowRunState::Active]
    );
}

#[test]
fn a_quarantine_keeps_the_state_that_it_came_from_and_an_unblock_returns_to_it() {
    use WorkflowRunState as S;
    use WorkflowStateChangeCause as C;
    assert_eq!(
        states_of_open_run(&[
            quarantine(1),
            change(2, C::UnblockedByOperator),
            change(3, C::PausedByOperator),
            quarantine(4),
            change(5, C::UnblockedByRun),
            change(6, C::EndingByOperatorCancel),
            quarantine(7),
            change(8, C::UnblockedByOperator),
        ]),
        vec![
            S::Quarantined,
            S::Active,
            S::Paused,
            S::QuarantinedWhilePaused,
            S::Paused,
            S::Ending,
            S::QuarantinedWhileEnding,
            S::Ending,
        ]
    );
}

#[test]
fn a_resume_of_a_run_quarantined_while_paused_leaves_it_quarantined() {
    use WorkflowRunState as S;
    use WorkflowStateChangeCause as C;
    assert_eq!(
        states_of_open_run(&[
            change(1, C::PausedByParent),
            quarantine(2),
            change(3, C::ResumedByOperator),
            change(4, C::EndingByDeadline),
        ]),
        vec![
            S::Paused,
            S::QuarantinedWhilePaused,
            S::Quarantined,
            S::Ending
        ]
    );
}

#[test]
fn the_event_that_ends_a_run_takes_the_state_that_the_run_ended_in() {
    use WorkflowStateChangeCause as C;
    assert_eq!(
        states(&[change(1, C::EndingByReturn), change(2, C::Ended)]),
        vec![WorkflowRunState::Ending, WorkflowRunState::Cancelled]
    );
}

#[test]
fn a_cause_that_cannot_follow_the_state_before_it_is_a_replay_failure() {
    use WorkflowStateChangeCause as C;
    let refusal = states_after_events(&[change(7, C::ResumedByOperator)], None)
        .expect_err("a resume of an active run");
    assert_eq!(
        refusal,
        HistoryBuildError::StateReplay {
            event_seq: 7,
            before: WorkflowRunState::Active,
        }
    );
}

#[test]
fn a_run_that_ended_in_one_step_ends_at_its_single_ending_row() {
    use WorkflowStateChangeCause as C;
    let rows = [change(1, C::EndingByReturn)];
    assert_eq!(end_event_seq(&rows), Some(1));
    assert_eq!(states(&rows), vec![WorkflowRunState::Cancelled]);
}

#[test]
fn a_run_that_went_through_its_ending_ends_at_its_ended_row_and_not_at_its_ending_row() {
    use WorkflowStateChangeCause as C;
    let rows = [change(3, C::EndingByOperatorCancel), change(9, C::Ended)];
    assert_eq!(end_event_seq(&rows), Some(9));
}

#[test]
fn a_run_with_no_row_that_names_an_ending_has_no_end_row() {
    use WorkflowStateChangeCause as C;
    assert_eq!(end_event_seq(&[]), None);
    assert_eq!(
        end_event_seq(&[change(1, C::PausedByOperator), quarantine(2)]),
        None
    );
}

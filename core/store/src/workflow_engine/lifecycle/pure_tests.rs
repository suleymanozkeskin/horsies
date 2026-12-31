//! Pure tests of the command decisions, the event data and the validation.

use chrono::{TimeZone, Utc};
use uuid::Uuid;

use super::decide::{
    CommandDecision, EndingSource, IntendedEnd, QuarantineFacts, ResumeTransition, RunStanding,
    Transition, TransitionEvent, UnblockTarget,
};
use super::record::{decode_command_event_data, encode_command_event_data, CommandEventData};
use super::*;
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::history::identity::uuid7::mint_workflow_id;
use perennial_core_model::catalog::{
    EndingTaskPolicy, QuarantineReason, WorkflowCommand, WorkflowRunState, WorkflowStateChangeCause,
};

use perennial_core_model::core::declarations::WorkflowForm;

/// The decision of a command on a durable function run.
fn decide(action: WorkflowRunCommandAction, standing: &RunStanding) -> CommandDecision {
    super::decide::decide(action, standing, WorkflowForm::DurableFunction)
}

const STOP: EndingTaskPolicy = EndingTaskPolicy::IncludeRunning;
const FINISH: EndingTaskPolicy = EndingTaskPolicy::WaitingOrClaimedOnly;

fn quarantine(seq: i64) -> QuarantineFacts {
    QuarantineFacts {
        id: QuarantineId::from_event_seq(seq),
        reason: QuarantineReason::WorkflowCodeRaised,
        quarantined_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
        workflow_version_id: 1,
    }
}

fn standings() -> Vec<RunStanding> {
    let ended_at = Utc.with_ymd_and_hms(2026, 12, 9, 12, 0, 0).unwrap();
    vec![
        RunStanding::Active,
        RunStanding::Paused,
        RunStanding::Quarantined(quarantine(7)),
        RunStanding::QuarantinedWhilePaused(quarantine(7)),
        RunStanding::Ending { policy: FINISH },
        RunStanding::QuarantinedWhileEnding {
            quarantine: quarantine(7),
            policy: FINISH,
        },
        RunStanding::Ended {
            state: WorkflowRunState::Cancelled,
            ended_at,
        },
    ]
}

fn actions() -> Vec<(WorkflowCommand, WorkflowRunCommandAction)> {
    vec![
        (WorkflowCommand::Pause, WorkflowRunCommandAction::Pause),
        (WorkflowCommand::Resume, WorkflowRunCommandAction::Resume),
        (
            WorkflowCommand::Unblock,
            WorkflowRunCommandAction::Unblock {
                quarantine: QuarantineId::from_event_seq(7),
            },
        ),
        (
            WorkflowCommand::Fail,
            WorkflowRunCommandAction::Fail {
                running_steps: STOP,
            },
        ),
        (
            WorkflowCommand::Cancel,
            WorkflowRunCommandAction::Cancel {
                running_steps: STOP,
            },
        ),
        (
            WorkflowCommand::MoveToVersion,
            WorkflowRunCommandAction::MoveToVersion { version: 2 },
        ),
    ]
}

#[test]
fn every_command_applies_exactly_in_the_states_whose_allowed_commands_name_it() {
    for standing in standings() {
        let state = standing.state();
        for form in [WorkflowForm::Graph, WorkflowForm::DurableFunction] {
            let allowed = state
                .state_code()
                .allowed_commands(form == WorkflowForm::DurableFunction);
            for (command, action) in actions() {
                let decision = super::decide::decide(action, &standing, form);
                let applies = matches!(
                    decision,
                    CommandDecision::Apply(_) | CommandDecision::CheckVersionMove { .. }
                );
                assert_eq!(
                    allowed.contains(&command),
                    applies,
                    "{command:?} in {state:?} of a {form:?}: allowed {allowed:?}, decision {decision:?}",
                );
            }
        }
    }
}

#[test]
fn a_version_move_of_a_graph_run_is_refused_as_a_graph_run_until_the_run_ended() {
    let moved = WorkflowRunCommandAction::MoveToVersion { version: 2 };
    for standing in standings() {
        let expected = match standing {
            RunStanding::Ended { state, ended_at } => {
                CommandDecision::Refuse(CommandRefusal::RunAlreadyEnded { state, ended_at })
            }
            RunStanding::Active
            | RunStanding::Paused
            | RunStanding::Quarantined(_)
            | RunStanding::QuarantinedWhilePaused(_)
            | RunStanding::Ending { .. }
            | RunStanding::QuarantinedWhileEnding { .. } => CommandDecision::RefuseGraphRun,
        };
        assert_eq!(
            super::decide::decide(moved, &standing, WorkflowForm::Graph),
            expected,
            "{standing:?}"
        );
    }
}

#[test]
fn each_command_moves_the_run_to_the_state_of_the_table() {
    let q = quarantine(7);
    let cases = [
        (
            WorkflowRunCommandAction::Pause,
            RunStanding::Active,
            Transition::Pause,
        ),
        (
            WorkflowRunCommandAction::Resume,
            RunStanding::Paused,
            Transition::Resume(ResumeTransition::FromPaused),
        ),
        (
            WorkflowRunCommandAction::Resume,
            RunStanding::QuarantinedWhilePaused(q),
            Transition::Resume(ResumeTransition::FromQuarantinedWhilePaused),
        ),
        (
            WorkflowRunCommandAction::Fail {
                running_steps: FINISH,
            },
            RunStanding::Quarantined(q),
            Transition::EnterEnding {
                end: IntendedEnd::Failed,
                policy: FINISH,
                from: EndingSource::Quarantined(q),
            },
        ),
        (
            WorkflowRunCommandAction::Cancel {
                running_steps: STOP,
            },
            RunStanding::QuarantinedWhilePaused(q),
            Transition::EnterEnding {
                end: IntendedEnd::Cancelled,
                policy: STOP,
                from: EndingSource::QuarantinedWhilePaused(q),
            },
        ),
    ];
    for (action, standing, transition) in cases {
        assert_eq!(
            decide(action, &standing),
            CommandDecision::Apply(transition)
        );
        assert_eq!(transition.state_before(), standing.state());
    }
}

#[test]
fn an_unblock_and_a_resume_go_to_the_state_that_the_quarantine_was_entered_from() {
    let q = quarantine(7);
    let to = |action, standing| match decide(action, &standing) {
        CommandDecision::Apply(transition) => transition.state_after(),
        other @ (CommandDecision::AlreadyInTargetState(_)
        | CommandDecision::Refuse(_)
        | CommandDecision::RefuseGraphRun
        | CommandDecision::CheckVersionMove { .. }) => {
            panic!("{action:?} in {standing:?}: {other:?}")
        }
    };
    let unblock = WorkflowRunCommandAction::Unblock { quarantine: q.id };
    assert_eq!(
        to(unblock, RunStanding::Quarantined(q)),
        WorkflowRunState::Active
    );
    assert_eq!(
        to(unblock, RunStanding::QuarantinedWhilePaused(q)),
        WorkflowRunState::Paused
    );
    assert_eq!(
        to(
            unblock,
            RunStanding::QuarantinedWhileEnding {
                quarantine: q,
                policy: FINISH
            }
        ),
        WorkflowRunState::Ending
    );
    assert_eq!(
        to(
            WorkflowRunCommandAction::Resume,
            RunStanding::QuarantinedWhilePaused(q)
        ),
        WorkflowRunState::Quarantined
    );
}

#[test]
fn a_command_in_its_target_state_answers_so_and_an_ended_run_refuses_with_its_end() {
    assert_eq!(
        decide(WorkflowRunCommandAction::Pause, &RunStanding::Paused),
        CommandDecision::AlreadyInTargetState(WorkflowRunState::Paused)
    );
    assert_eq!(
        decide(WorkflowRunCommandAction::Resume, &RunStanding::Active),
        CommandDecision::AlreadyInTargetState(WorkflowRunState::Active)
    );
    let ended_at = Utc.with_ymd_and_hms(2026, 12, 9, 12, 0, 0).unwrap();
    let ended = RunStanding::Ended {
        state: WorkflowRunState::Completed,
        ended_at,
    };
    for (_, action) in actions() {
        assert_eq!(
            decide(action, &ended),
            CommandDecision::Refuse(CommandRefusal::RunAlreadyEnded {
                state: WorkflowRunState::Completed,
                ended_at
            })
        );
    }
}

#[test]
fn a_cancel_widens_an_ending_policy_never_narrows_it_and_keeps_the_intended_end() {
    let cancel = |policy| WorkflowRunCommandAction::Cancel {
        running_steps: policy,
    };
    assert_eq!(
        decide(cancel(STOP), &RunStanding::Ending { policy: FINISH }),
        CommandDecision::Apply(Transition::WidenEndingPolicy)
    );
    for (stored, asked) in [(FINISH, FINISH), (STOP, FINISH), (STOP, STOP)] {
        assert_eq!(
            decide(cancel(asked), &RunStanding::Ending { policy: stored }),
            CommandDecision::AlreadyInTargetState(WorkflowRunState::Ending)
        );
    }
    let q = quarantine(3);
    for (stored, asked, written) in [
        (FINISH, STOP, STOP),
        (STOP, FINISH, STOP),
        (FINISH, FINISH, FINISH),
    ] {
        let standing = RunStanding::QuarantinedWhileEnding {
            quarantine: q,
            policy: stored,
        };
        assert_eq!(
            decide(cancel(asked), &standing),
            CommandDecision::Apply(Transition::CancelQuarantineWhileEnding {
                quarantine: q,
                policy: written
            })
        );
    }
    assert_eq!(
        Transition::WidenEndingPolicy.event(CommandIssuer::Operator),
        TransitionEvent::NoStateChange
    );
}

#[test]
fn an_unblock_lifts_only_the_current_quarantine_and_refuses_a_run_in_no_quarantine() {
    let current = quarantine(41);
    let stale = WorkflowRunCommandAction::Unblock {
        quarantine: QuarantineId::from_event_seq(40),
    };
    assert_eq!(
        decide(stale, &RunStanding::Quarantined(current)),
        CommandDecision::Refuse(CommandRefusal::QuarantineNotCurrent {
            current: current.id
        })
    );
    let named = WorkflowRunCommandAction::Unblock {
        quarantine: current.id,
    };
    assert_eq!(
        decide(named, &RunStanding::QuarantinedWhilePaused(current)),
        CommandDecision::Apply(Transition::Unblock {
            quarantine: current,
            to: UnblockTarget::Paused
        })
    );
    for standing in [
        RunStanding::Active,
        RunStanding::Paused,
        RunStanding::Ending { policy: STOP },
    ] {
        assert_eq!(
            decide(named, &standing),
            CommandDecision::Refuse(CommandRefusal::NotQuarantined {
                state: standing.state()
            })
        );
    }
}

#[test]
fn a_command_from_a_run_takes_the_sibling_cause_of_the_operator_cause() {
    let run = CommandIssuer::DurableRun {
        workflow_run_id: Uuid::nil(),
        step_seq: 3,
    };
    let task = CommandIssuer::TaskRun {
        task_run_id: Uuid::nil(),
    };
    let q = quarantine(1);
    let cases = [
        (
            Transition::Pause,
            WorkflowStateChangeCause::PausedByOperator,
            WorkflowStateChangeCause::PausedByRun,
        ),
        (
            Transition::Resume(ResumeTransition::FromPaused),
            WorkflowStateChangeCause::ResumedByOperator,
            WorkflowStateChangeCause::ResumedByRun,
        ),
        (
            Transition::Unblock {
                quarantine: q,
                to: UnblockTarget::Active,
            },
            WorkflowStateChangeCause::UnblockedByOperator,
            WorkflowStateChangeCause::UnblockedByRun,
        ),
        (
            Transition::EnterEnding {
                end: IntendedEnd::Failed,
                policy: STOP,
                from: EndingSource::Quarantined(q),
            },
            WorkflowStateChangeCause::EndingByOperatorFail,
            WorkflowStateChangeCause::EndingByRunFail,
        ),
        (
            Transition::EnterEnding {
                end: IntendedEnd::Cancelled,
                policy: STOP,
                from: EndingSource::Active,
            },
            WorkflowStateChangeCause::EndingByOperatorCancel,
            WorkflowStateChangeCause::EndingByRunCancel,
        ),
        (
            Transition::CancelQuarantineWhileEnding {
                quarantine: q,
                policy: STOP,
            },
            WorkflowStateChangeCause::QuarantineLiftedByOperatorCancel,
            WorkflowStateChangeCause::QuarantineLiftedByRunCancel,
        ),
    ];
    for (transition, by_operator, by_run) in cases {
        assert_eq!(
            transition.event(CommandIssuer::Operator),
            TransitionEvent::StateChange(by_operator)
        );
        assert_eq!(transition.event(run), TransitionEvent::StateChange(by_run));
        assert_eq!(transition.event(task), TransitionEvent::StateChange(by_run));
    }
}

#[test]
fn the_command_event_data_round_trips_for_each_issuer_and_refuses_other_lengths() {
    let command_id = mint_workflow_id().expect("id");
    let issuers = [
        CommandIssuer::Operator,
        CommandIssuer::TaskRun {
            task_run_id: mint_workflow_id().expect("id"),
        },
        CommandIssuer::DurableRun {
            workflow_run_id: mint_workflow_id().expect("id"),
            step_seq: 12,
        },
    ];
    for (issuer, bytes) in issuers.into_iter().zip([16, 32, 36]) {
        let data = CommandEventData { command_id, issuer };
        let encoded = encode_command_event_data(&data);
        assert_eq!(encoded.len(), bytes);
        assert_eq!(decode_command_event_data(&encoded), Ok(data));
    }
    for length in [0, 15, 17, 33, 37] {
        assert!(decode_command_event_data(&vec![1_u8; length]).is_err());
    }
}

fn command(issuer: CommandIssuer, reason: &str, command_id: Uuid) -> WorkflowRunCommand {
    WorkflowRunCommand {
        target: WorkflowRunLocation {
            workflow_run_id: Uuid::from_u128(5),
            retention_class_id: 1,
        },
        command_id,
        operator_reason: reason.to_owned(),
        issuer,
        action: WorkflowRunCommandAction::Pause,
    }
}

#[test]
fn a_command_takes_a_reason_of_one_to_1024_bytes_and_a_client_command_id() {
    let id = mint_workflow_id().expect("id");
    assert_eq!(
        validate_command(&command(CommandIssuer::Operator, "r", id)),
        Ok(())
    );
    let longest = "r".repeat(OPERATOR_REASON_MAXIMUM);
    assert_eq!(
        validate_command(&command(CommandIssuer::Operator, &longest, id)),
        Ok(())
    );
    for reason in [String::new(), "r".repeat(OPERATOR_REASON_MAXIMUM + 1)] {
        assert_eq!(
            validate_command(&command(CommandIssuer::Operator, &reason, id)),
            Err(CommandValidationError::ReasonLength {
                bytes: reason.len()
            })
        );
    }
    let not_v7 = Uuid::from_u128(77);
    assert_eq!(
        validate_command(&command(CommandIssuer::Operator, "r", not_v7)),
        Err(CommandValidationError::CommandIdNotUuid7 { command_id: not_v7 })
    );
    let recorded = CommandIssuer::DurableRun {
        workflow_run_id: Uuid::from_u128(9),
        step_seq: 2,
    };
    assert_eq!(validate_command(&command(recorded, "r", not_v7)), Ok(()));
}

#[test]
fn a_run_that_names_itself_as_the_target_commands_its_own_run() {
    let id = mint_workflow_id().expect("id");
    let own = command(
        CommandIssuer::DurableRun {
            workflow_run_id: Uuid::from_u128(5),
            step_seq: 1,
        },
        "r",
        id,
    );
    assert!(issued_by_target(&own));
    let other = command(
        CommandIssuer::DurableRun {
            workflow_run_id: Uuid::from_u128(6),
            step_seq: 1,
        },
        "r",
        id,
    );
    assert!(!issued_by_target(&other));
    assert!(!issued_by_target(&command(
        CommandIssuer::Operator,
        "r",
        id
    )));
}

#[test]
fn a_fail_stores_its_cause_by_issuer_with_the_command_reason_as_the_message() {
    let id = mint_workflow_id().expect("id");
    let run = mint_workflow_id().expect("run");
    let cases = [
        (CommandIssuer::Operator, "FAILED_BY_OPERATOR"),
        (
            CommandIssuer::DurableRun {
                workflow_run_id: run,
                step_seq: 4,
            },
            "FAILED_BY_RUN",
        ),
        (CommandIssuer::TaskRun { task_run_id: run }, "FAILED_BY_RUN"),
    ];
    for (issuer, code) in cases {
        let stored = super::transitions::fail_command_error(&command(issuer, "the reason", id));
        let envelope = crate::workflow_engine::args_merge::decode_step_error_envelope(&stored)
            .expect("an error envelope");
        assert_eq!(envelope.code, code);
        assert_eq!(envelope.message.as_deref(), Some("the reason"));
        assert_eq!(envelope.data_stored, None);
    }
}

#[test]
fn only_a_client_made_command_id_meets_the_operator_command_sweep_mark() {
    let run = mint_workflow_id().expect("run");
    assert!(super::sweep_mark_applies(CommandIssuer::Operator));
    assert!(super::sweep_mark_applies(CommandIssuer::TaskRun {
        task_run_id: run
    }));
    assert!(!super::sweep_mark_applies(CommandIssuer::DurableRun {
        workflow_run_id: run,
        step_seq: 1,
    }));
}

#[test]
fn a_fail_moves_every_state_that_a_cancel_moves_into_ending_failed_and_refuses_an_ending() {
    let q = quarantine(7);
    let fail = WorkflowRunCommandAction::Fail {
        running_steps: STOP,
    };
    let cases = [
        (RunStanding::Active, EndingSource::Active),
        (RunStanding::Paused, EndingSource::Paused),
        (RunStanding::Quarantined(q), EndingSource::Quarantined(q)),
        (
            RunStanding::QuarantinedWhilePaused(q),
            EndingSource::QuarantinedWhilePaused(q),
        ),
    ];
    for (standing, from) in cases {
        assert_eq!(
            decide(fail, &standing),
            CommandDecision::Apply(Transition::EnterEnding {
                end: IntendedEnd::Failed,
                policy: STOP,
                from,
            })
        );
    }
    for standing in [
        RunStanding::Ending { policy: FINISH },
        RunStanding::QuarantinedWhileEnding {
            quarantine: q,
            policy: FINISH,
        },
    ] {
        assert_eq!(
            decide(fail, &standing),
            CommandDecision::Refuse(CommandRefusal::NotAllowedInState {
                state: standing.state()
            })
        );
    }
}

//! Pure tests of the typed quarantine detail: per reason, the stored form,
//! the event form and the API text; the cut of a text and of a problem list.

use super::super::live_call::{CodeAtStep, LiveCall, LiveCallNames, LIVE_CALL_STEPS_KEPT};
use super::*;
use crate::workflow_engine::stored_run::DurableStepKind;
use perennial_core_model::core::value_codec::{CodecOperation, CodecRole, CodecRoot};

/// A detail of each reason, with facts that differ per field.
pub(crate) fn sample_detail(reason: QuarantineReason) -> QuarantineDetail {
    match reason {
        QuarantineReason::WorkflowCodeRaised => {
            QuarantineDetail::code_raised(CodePlace::DurableFunctionBody, "ValueError: boom")
        }
        QuarantineReason::JournalMismatch => QuarantineDetail::journal_mismatch(
            3,
            "recorded run_step, live sleep",
            CodeAtStep::makes(DurableStepKind::Sleep, LiveCallNames::Nothing),
        ),
        QuarantineReason::StepInputChanged => QuarantineDetail::step_input_changed(
            4,
            "input digest changed",
            CodeAtStep::makes(DurableStepKind::QueuedTask, LiveCallNames::name("t.charge")),
        ),
        QuarantineReason::WakeUpCrashLimitReached => QuarantineDetail::WakeUpCrashLimitReached {
            crash_count: 3,
            crash_limit: 3,
        },
        QuarantineReason::StepNotInDefinitions => QuarantineDetail::StepNotInDefinitions {
            step_seq: 5,
            target: DetailTarget::task("t.unlisted"),
            miss: StepDefinitionMiss::NotListed,
        },
        QuarantineReason::SegmentFull => QuarantineDetail::SegmentFull {
            step_seq: 101,
            segment: 2,
            step_limit: 100,
        },
        QuarantineReason::RecordUnreadable => {
            QuarantineDetail::record_unreadable(UnreadableRecord::StepOutcome, "bad codec header")
        }
        QuarantineReason::WakeUpEndNotRecorded => QuarantineDetail::WakeUpEndNotRecorded {
            wake_up_generation: 77,
        },
        QuarantineReason::NewSegmentVersionNotRegistered => {
            QuarantineDetail::NewSegmentVersionNotRegistered {
                requested_version: 9,
            }
        }
        QuarantineReason::GraphBuildRefused
        | QuarantineReason::DurableSuspendSwallowed
        | QuarantineReason::EndHookTargetNotInDefinitions
        | QuarantineReason::StepStartDeploymentProblem
        | QuarantineReason::ObservedRunNotInDefinitions
        | QuarantineReason::SentRunNotInDefinitions
        | QuarantineReason::DatabaseStatementRefused
        | QuarantineReason::NewSegmentDropsBufferedSignal
        | QuarantineReason::NewSegmentChangesRunLimit
        | QuarantineReason::ReturnTypeMismatch
        | QuarantineReason::ReturnNotATaskResult
        | QuarantineReason::ReturnValueNotStorable
        | QuarantineReason::ReturnTextNotJson
        | QuarantineReason::ResultDoesNotReadBack
        | QuarantineReason::ResultRefusedByValueCodec => later_sample_detail(reason),
    }
}

/// A detail of a refused return with the fault `fault`.
fn refused_return(fault: ReturnFault) -> QuarantineDetail {
    let message = match fault {
        ReturnFault::TypeMismatch => "expected int, got str",
        ReturnFault::NotAResult => "the body returned int",
        ReturnFault::ValueNotStorable => "price is not finite",
        ReturnFault::TextNotJson => "the text is no JSON",
        ReturnFault::ReadsBackAsAnother => "size reads back as another value",
    };
    QuarantineDetail::return_refused(fault, message)
}

/// A detail of an end that the value codec of the app did not encode.
fn refused_end() -> QuarantineDetail {
    QuarantineDetail::end_not_encoded(&ValueCodecError::CodecReturnedFailure {
        role: CodecRole::Output,
        root: CodecRoot::workflow_run(uuid::Uuid::nil()),
        operation: CodecOperation::Encode,
        message: "the key service is away".to_owned(),
    })
}

/// A detail of each of the reasons 11 to 23, and of 25.
///
/// Panics (a defect of the test): a reason 1 to 10.
fn later_sample_detail(reason: QuarantineReason) -> QuarantineDetail {
    match reason {
        QuarantineReason::GraphBuildRefused => QuarantineDetail::graph_build_refused(
            [DetailProblem::new(
                "GRAPH_CYCLE_DETECTED",
                "GraphCycleDetected",
            )]
            .into_iter(),
        ),
        QuarantineReason::DurableSuspendSwallowed => QuarantineDetail::DurableSuspendSwallowed {
            suspended_step: 6,
            next_call: NextCall::ContextCall { step_seq: 7 },
        },
        QuarantineReason::EndHookTargetNotInDefinitions => {
            QuarantineDetail::EndHookTargetNotInDefinitions {
                step_seq: 8,
                target: DetailTarget::workflow_version("wf.audit", 3),
            }
        }
        QuarantineReason::StepStartDeploymentProblem => {
            QuarantineDetail::StepStartDeploymentProblem {
                step_seq: 9,
                call: StepCallKind::RunStep,
                deploy_code: DeployCode::EndHookTargetMaximumReached,
            }
        }
        QuarantineReason::ObservedRunNotInDefinitions => {
            QuarantineDetail::ObservedRunNotInDefinitions {
                step_seq: 10,
                target: DetailTarget::workflow("wf.peer"),
            }
        }
        QuarantineReason::SentRunNotInDefinitions => QuarantineDetail::SentRunNotInDefinitions {
            step_seq: 11,
            call: SentCall::Send,
            target: DetailTarget::task("t.gone"),
        },
        QuarantineReason::DatabaseStatementRefused => QuarantineDetail::statement_refused(
            "durable_insert_step",
            SqlStateCode::parse("23514").expect("a SQLSTATE"),
            "new row violates a check constraint",
        ),
        QuarantineReason::NewSegmentDropsBufferedSignal => {
            QuarantineDetail::NewSegmentDropsBufferedSignal {
                requested_version: 9,
                signal: DetailText::cut("approve"),
            }
        }
        QuarantineReason::NewSegmentChangesRunLimit => {
            QuarantineDetail::NewSegmentChangesRunLimit {
                requested_version: 9,
            }
        }
        QuarantineReason::ReturnTypeMismatch => refused_return(ReturnFault::TypeMismatch),
        QuarantineReason::ReturnNotATaskResult => refused_return(ReturnFault::NotAResult),
        QuarantineReason::ReturnValueNotStorable => refused_return(ReturnFault::ValueNotStorable),
        QuarantineReason::ReturnTextNotJson => refused_return(ReturnFault::TextNotJson),
        QuarantineReason::ResultDoesNotReadBack => refused_return(ReturnFault::ReadsBackAsAnother),
        QuarantineReason::ResultRefusedByValueCodec => refused_end(),
        earlier @ (QuarantineReason::WorkflowCodeRaised
        | QuarantineReason::JournalMismatch
        | QuarantineReason::StepInputChanged
        | QuarantineReason::WakeUpCrashLimitReached
        | QuarantineReason::StepNotInDefinitions
        | QuarantineReason::SegmentFull
        | QuarantineReason::RecordUnreadable
        | QuarantineReason::WakeUpEndNotRecorded
        | QuarantineReason::NewSegmentVersionNotRegistered) => {
            panic!("{earlier:?} is one of the reasons 1 to 10")
        }
    }
}

/// The stored form decodes to the same detail and is tagged with the
/// reason's API name; the event form and the text are the expected ones.
fn assert_three_forms(detail: &QuarantineDetail, event: &[u8], text: &str) {
    let stored = detail.encode();
    let json: serde_json::Value = serde_json::from_slice(&stored).expect("the stored form is JSON");
    assert_eq!(json["reason"], detail.reason().as_str());
    assert_eq!(QuarantineDetail::decode(&stored).as_ref(), Ok(detail));
    assert_eq!(
        detail.event_data(),
        event,
        "event form of {:?}",
        detail.reason()
    );
    assert_eq!(render_quarantine_detail(detail), text);
}

#[test]
fn reason_1_stores_its_place_and_message_and_its_event_holds_the_place_code() {
    assert_three_forms(
        &sample_detail(QuarantineReason::WorkflowCodeRaised),
        &[1],
        "the durable function body raised: ValueError: boom",
    );
    assert_three_forms(
        &QuarantineDetail::code_raised(CodePlace::GraphBuilder, "no"),
        &[2],
        "the graph builder raised: no",
    );
}

#[test]
fn reason_2_stores_its_step_and_cause_and_its_event_holds_the_step() {
    assert_three_forms(
        &sample_detail(QuarantineReason::JournalMismatch),
        &3_i32.to_be_bytes(),
        "step 3: recorded run_step, live sleep",
    );
}

#[test]
fn reason_3_stores_its_step_and_cause_and_its_event_holds_the_step() {
    assert_three_forms(
        &sample_detail(QuarantineReason::StepInputChanged),
        &4_i32.to_be_bytes(),
        "step 4: input digest changed",
    );
}

#[test]
fn reason_4_stores_the_crash_count_and_limit_and_its_event_holds_both() {
    assert_three_forms(
        &sample_detail(QuarantineReason::WakeUpCrashLimitReached),
        &[0, 3, 0, 3],
        "the wake-up crash count reached 3; the crash limit is 3",
    );
}

#[test]
fn reason_5_stores_its_step_target_and_miss_and_its_event_holds_the_step_and_miss() {
    assert_three_forms(
        &sample_detail(QuarantineReason::StepNotInDefinitions),
        &[0, 0, 0, 5, 2],
        "step 5 runs the task \"t.unlisted\", which the version's step_definitions do not list",
    );
    assert_three_forms(
        &QuarantineDetail::StepNotInDefinitions {
            step_seq: 1,
            target: DetailTarget::workflow("wf.x"),
            miss: StepDefinitionMiss::NotRegistered,
        },
        &[0, 0, 0, 1, 1],
        "step 1 runs the workflow \"wf.x\", which is not registered",
    );
}

#[test]
fn reason_6_stores_its_step_segment_and_limit_and_its_event_holds_all_three() {
    let mut event = 101_i32.to_be_bytes().to_vec();
    event.extend_from_slice(&2_i32.to_be_bytes());
    event.extend_from_slice(&100_i32.to_be_bytes());
    assert_three_forms(
        &sample_detail(QuarantineReason::SegmentFull),
        &event,
        "step 101: segment 2 reached its step limit of 100",
    );
}

#[test]
fn reason_7_stores_its_record_kind_and_cause_and_its_event_holds_the_record_code() {
    assert_three_forms(
        &sample_detail(QuarantineReason::RecordUnreadable),
        &[3],
        "the outcome of a recorded step did not read: bad codec header",
    );
}

#[test]
fn reason_9_stores_the_wake_up_generation_and_its_event_holds_it() {
    assert_three_forms(
        &sample_detail(QuarantineReason::WakeUpEndNotRecorded),
        &77_i64.to_be_bytes(),
        "the wake-up of generation 77 ended with no recorded end",
    );
}

#[test]
fn reason_10_stores_the_requested_version_and_its_event_holds_it() {
    assert_three_forms(
        &sample_detail(QuarantineReason::NewSegmentVersionNotRegistered),
        &[0, 9],
        "a new segment names version 9, which is not registered",
    );
}

#[test]
fn reason_11_stores_its_problems_and_count_and_its_event_holds_only_the_count() {
    assert_three_forms(
        &sample_detail(QuarantineReason::GraphBuildRefused),
        &1_u32.to_be_bytes(),
        "the graph build has 1 problem(s); GRAPH_CYCLE_DETECTED: GraphCycleDetected",
    );
}

#[test]
fn reason_12_stores_the_suspended_step_and_the_next_call_and_its_event_holds_both() {
    let mut event = 6_i32.to_be_bytes().to_vec();
    event.push(1);
    event.extend_from_slice(&7_i32.to_be_bytes());
    assert_three_forms(
        &sample_detail(QuarantineReason::DurableSuspendSwallowed),
        &event,
        "the body went on after the suspension of step 6: it called step 7",
    );
    let returned = QuarantineDetail::DurableSuspendSwallowed {
        suspended_step: 6,
        next_call: NextCall::BodyReturned,
    };
    let mut event = 6_i32.to_be_bytes().to_vec();
    event.push(2);
    assert_three_forms(
        &returned,
        &event,
        "the body went on after the suspension of step 6: it returned",
    );
}

#[test]
fn reason_13_stores_its_step_and_hook_target_and_its_event_holds_the_step_and_target_kind() {
    assert_three_forms(
        &sample_detail(QuarantineReason::EndHookTargetNotInDefinitions),
        &[0, 0, 0, 8, 3],
        "step 8 declares an end hook on the workflow \"wf.audit\" version 3, which is not registered",
    );
}

#[test]
fn reason_14_stores_its_step_call_and_deploy_code_and_its_event_holds_their_codes() {
    assert_three_forms(
        &sample_detail(QuarantineReason::StepStartDeploymentProblem),
        &[0, 0, 0, 9, 1, 30],
        "step 9 (run_step): END_HOOK_TARGET_MAXIMUM_REACHED",
    );
}

#[test]
fn reason_15_stores_its_step_and_observed_target_and_its_event_holds_the_step() {
    assert_three_forms(
        &sample_detail(QuarantineReason::ObservedRunNotInDefinitions),
        &10_i32.to_be_bytes(),
        "step 10 names a run of the workflow \"wf.peer\", which the version's observed_definitions do not list",
    );
}

#[test]
fn reason_16_stores_its_step_call_and_target_and_its_event_holds_the_step_and_call() {
    assert_three_forms(
        &sample_detail(QuarantineReason::SentRunNotInDefinitions),
        &[0, 0, 0, 11, 1],
        "step 11 (send) names the task \"t.gone\", which is not registered",
    );
}

#[test]
fn reason_17_stores_its_statement_sqlstate_and_server_text_and_its_event_holds_the_sqlstate() {
    assert_three_forms(
        &sample_detail(QuarantineReason::DatabaseStatementRefused),
        b"23514",
        "the database refused the statement `durable_insert_step` of Perennial with 23514: new row \
         violates a check constraint",
    );
    let not_a_code =
        br#"{"reason":"DATABASE_STATEMENT_REFUSED","statement":"s","sqlstate":"x","message":"m"}"#;
    assert!(QuarantineDetail::decode(not_a_code).is_err());
}

#[test]
fn reasons_18_and_19_store_the_requested_version_and_their_events_hold_it() {
    assert_three_forms(
        &sample_detail(QuarantineReason::NewSegmentDropsBufferedSignal),
        &[0, 9],
        "a new segment names version 9, which does not accept the signal `approve` that the run \
         buffers",
    );
    assert_three_forms(
        &sample_detail(QuarantineReason::NewSegmentChangesRunLimit),
        &[0, 9],
        "a new segment names version 9, which has another run limit than the version of the run",
    );
}

#[test]
fn reasons_20_to_23_store_the_text_of_the_return_and_their_events_hold_none() {
    for (reason, text) in [
        (
            QuarantineReason::ReturnTypeMismatch,
            "expected int, got str",
        ),
        (
            QuarantineReason::ReturnNotATaskResult,
            "the body returned int",
        ),
        (
            QuarantineReason::ReturnValueNotStorable,
            "price is not finite",
        ),
        (QuarantineReason::ReturnTextNotJson, "the text is no JSON"),
        (
            QuarantineReason::ResultDoesNotReadBack,
            "size reads back as another value",
        ),
    ] {
        assert_three_forms(&sample_detail(reason), &[], text);
    }
}

/// The detail of a refused end holds the cause as the codec gave it, and its event
/// holds none of it.
#[test]
fn reason_25_stores_what_the_value_codec_did() {
    assert_three_forms(
        &sample_detail(QuarantineReason::ResultRefusedByValueCodec),
        &[],
        &format!(
            "the result is not stored: the value codec refused it: value codec returned a failure \
             during encode for role OUTPUT in run tree {}: the key service is away",
            CodecRoot::workflow_run(uuid::Uuid::nil()),
        ),
    );
}

#[test]
fn each_reason_has_its_own_variant_and_the_reason_is_the_variant() {
    for reason in QuarantineReason::ALL {
        assert_eq!(sample_detail(reason).reason(), reason);
    }
}

#[test]
fn a_text_is_cut_at_its_stored_bound_with_the_marker_and_a_short_text_is_kept() {
    let long = "a".repeat(QUARANTINE_DETAIL_TEXT_MAXIMUM + 10);
    let cut = DetailText::cut(&long);
    assert_eq!(
        cut.as_str().len(),
        QUARANTINE_DETAIL_TEXT_MAXIMUM + DETAIL_TEXT_CUT_MARKER.len()
    );
    assert!(cut.as_str().ends_with(DETAIL_TEXT_CUT_MARKER));
    assert_eq!(DetailText::cut("short").as_str(), "short");
    let quotes = "\"".repeat(QUARANTINE_DETAIL_TEXT_MAXIMUM);
    let cut = DetailText::cut(&quotes);
    let stored = serde_json::to_string(&cut).expect("a text encodes");
    assert!(stored.len() <= QUARANTINE_DETAIL_TEXT_MAXIMUM + DETAIL_TEXT_CUT_MARKER.len() + 2);
}

#[test]
fn a_refused_build_keeps_the_first_problems_with_the_count_of_all_and_fits_the_column() {
    let problems = (0..10_000).map(|n| {
        DetailProblem::new(
            &"C".repeat(QUARANTINE_PROBLEM_CODE_MAXIMUM * 2),
            &format!("{n}{}", "\u{1}".repeat(QUARANTINE_PROBLEM_TEXT_MAXIMUM)),
        )
    });
    let detail = QuarantineDetail::graph_build_refused(problems.collect::<Vec<_>>().into_iter());
    let QuarantineDetail::GraphBuildRefused {
        problem_count,
        problems,
    } = &detail
    else {
        panic!("a refused build detail")
    };
    assert_eq!(*problem_count, 10_000);
    assert_eq!(problems.len(), QUARANTINE_DETAIL_PROBLEMS_KEPT);
    assert!(detail.encode().len() <= QUARANTINE_DETAIL_MAXIMUM);
    assert_eq!(detail.event_data(), 10_000_u32.to_be_bytes());
    assert!(render_quarantine_detail(&detail).ends_with("; and 9900 more"));
}

#[test]
fn the_sql_crash_limit_detail_decodes_as_the_reason_4_variant() {
    let from_sql =
        br#"{"reason" : "WAKE_UP_CRASH_LIMIT_REACHED", "crash_count" : 3, "crash_limit" : 3}"#;
    assert_eq!(
        QuarantineDetail::decode(from_sql),
        Ok(sample_detail(QuarantineReason::WakeUpCrashLimitReached))
    );
    assert!(QuarantineDetail::decode(b"\x04").is_err());
}

/// Each form of what the code does now is stored and read back as it is, and its
/// step kind has the text of the step kinds.
#[test]
fn each_act_of_the_code_at_a_step_is_stored_and_read_back() {
    let acts = [
        CodeAtStep::Returned,
        CodeAtStep::LeftNoRecord {
            call: DetailText::cut("run_step"),
        },
        CodeAtStep::makes(DurableStepKind::Sleep, LiveCallNames::Nothing),
        CodeAtStep::makes(DurableStepKind::QueuedTask, LiveCallNames::name("t.a")),
        CodeAtStep::makes(
            DurableStepKind::ChildWorkflow,
            LiveCallNames::WorkflowVersion {
                name: DetailText::cut("wf.child"),
                version: 2,
            },
        ),
        CodeAtStep::makes(DurableStepKind::StopSteps, LiveCallNames::steps(&[3, 4])),
    ];
    for act in acts {
        let detail = QuarantineDetail::journal_mismatch(3, "differs", act);
        assert_eq!(QuarantineDetail::decode(&detail.encode()), Ok(detail));
    }
    let named = QuarantineDetail::journal_mismatch(
        3,
        "differs",
        CodeAtStep::makes(DurableStepKind::QueuedTask, LiveCallNames::name("t.a")),
    );
    let stored: serde_json::Value = serde_json::from_slice(&named.encode()).expect("JSON");
    assert_eq!(
        stored["code_now"],
        serde_json::json!({
            "does": "MAKES_CALL",
            "call": {"step_kind": "QUEUED_TASK", "names": {"names": "NAME", "name": "t.a"}},
        })
    );
}

/// The longest stop and the longest texts fit the bound of the column: the count
/// holds every step, and the list only the first ones.
#[test]
fn a_mismatch_with_the_longest_texts_and_steps_fits_the_bound_of_the_column() {
    let steps: Vec<i32> = vec![i32::MIN; LIVE_CALL_STEPS_KEPT + 1];
    let names = LiveCallNames::steps(&steps);
    let LiveCallNames::Steps { count, first } = &names else {
        panic!("a stop names steps, not {names:?}");
    };
    assert_eq!(usize::try_from(*count), Ok(LIVE_CALL_STEPS_KEPT + 1));
    assert_eq!(first.len(), LIVE_CALL_STEPS_KEPT);
    let long = "\u{1}".repeat(QUARANTINE_DETAIL_TEXT_MAXIMUM);
    for code_now in [
        CodeAtStep::makes(DurableStepKind::StopSteps, names),
        CodeAtStep::MakesCall {
            call: LiveCall {
                step_kind: DurableStepKind::PublishedValue,
                names: LiveCallNames::name(&long),
            },
        },
    ] {
        let stored = QuarantineDetail::journal_mismatch(3, &long, code_now).encode();
        assert!(
            stored.len() <= QUARANTINE_DETAIL_MAXIMUM,
            "{}",
            stored.len()
        );
    }
}

//! Tests of what a lost call text says, for each of the eight subtags: the
//! runs that it names, and whether its call had a key.

use uuid::Uuid;

use super::{key_of_text, runs_of_text, LostCallKey, LostCallRuns, LostCallSubtag};
use crate::broker::outbox::RunDefinition;
use crate::broker::repeat::{
    LeftOutOptions, OptionsOfLostSend, OutcomeUnknownTaskSend, OutcomeUnknownTaskSendBatch,
    OutcomeUnknownWorkflowStart, OutcomeUnknownWorkflowStartBatch,
};
use crate::broker::workflow_reads::WorkflowRunLocation;
use crate::history::enqueue::{
    prepare_task_send, PrepareSendConfig, PreparedTaskSendBatch, TaskSendDue, TaskSendItem,
};
use crate::history::identity::uuid7::mint_workflow_id;
use crate::history::rerun::{RerunKey, TaskRerunRequest, WorkflowRerunRequest};
use crate::text_forms::signal::OutcomeUnknownSignal;
use crate::text_forms::signal_or_start::OutcomeUnknownSignalOrStart;
use crate::text_forms::task_rerun::OutcomeUnknownTaskRerun;
use crate::text_forms::workflow_rerun::LostWorkflowRerun;
use crate::workflow_engine::signals::{
    prepare_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
};
use crate::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, PreparedWorkflowStart,
    PreparedWorkflowStartBatch, WorkflowStartItem,
};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_model::core::id_texts::{encode_text_form, TextFormError, TextFormKind};
use perennial_core_model::core::SendOnce;
use perennial_core_model::refusal::{TaskRunId, WorkflowRunId};

fn task_send_item(input: &[u8]) -> TaskSendItem {
    TaskSendItem::new("plain_task", 3, input.to_vec())
}

/// The definition of the runs of `workflow_start`, in the form `form`.
fn runs_definition(form: WorkflowForm) -> RunDefinition {
    RunDefinition::Workflow {
        workflow_name: "wf.runs".to_owned(),
        version: 1,
        form,
    }
}

fn workflow_start(input: &[u8]) -> PreparedWorkflowStart {
    let item = WorkflowStartItem::new("wf.runs", Some(1), 2, input.to_vec());
    prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default()).expect("a start prepares")
}

#[test]
fn a_lost_task_send_names_its_run() {
    let send = prepare_task_send(&task_send_item(b"{}"), &PrepareSendConfig::default())
        .expect("a send prepares");
    let run = send.task_run_id;
    let text = OutcomeUnknownTaskSend {
        send,
        options: OptionsOfLostSend::AsTheCallReadThem,
    }
    .to_text()
    .expect("text");
    assert_eq!(
        runs_of_text(&text).expect("runs"),
        LostCallRuns::Task {
            runs: vec![TaskRunId::new(run)],
            task_name: "plain_task".to_owned()
        }
    );
}

#[test]
fn a_lost_task_send_batch_names_its_runs_in_call_order() {
    let config = PrepareSendConfig::default();
    let items: Vec<_> = [b"{\"i\":0}".as_slice(), b"{\"i\":1}", b"{\"i\":2}"]
        .into_iter()
        .map(|input| prepare_task_send(&task_send_item(input), &config).expect("prepares"))
        .collect();
    let ids: Vec<TaskRunId> = items
        .iter()
        .map(|item| TaskRunId::new(item.task_run_id))
        .collect();
    let batch = PreparedTaskSendBatch {
        total_stored_bytes: items.iter().map(|item| item.encoded_input.len()).sum(),
        items,
    };
    let text = OutcomeUnknownTaskSendBatch {
        batch,
        options: OptionsOfLostSend::AsTheCallReadThem,
    }
    .to_text()
    .expect("text");
    assert_eq!(
        runs_of_text(&text).expect("runs"),
        LostCallRuns::Task {
            runs: ids,
            task_name: "plain_task".to_owned()
        }
    );
}

#[test]
fn a_lost_workflow_start_names_its_run() {
    let start = workflow_start(b"{}");
    let run = start.workflow_run_id;
    let text = OutcomeUnknownWorkflowStart {
        start,
        form: perennial_core_model::core::declarations::WorkflowForm::Graph,
        class: LeftOutOptions::AsTheCallReadThem,
    }
    .to_text()
    .expect("text");
    assert_eq!(
        runs_of_text(&text).expect("runs"),
        LostCallRuns::Workflow {
            runs: vec![WorkflowRunId::new(run)],
            definition: runs_definition(WorkflowForm::Graph)
        }
    );
}

#[test]
fn a_lost_workflow_start_batch_names_its_runs_in_call_order() {
    let items = vec![workflow_start(b"{\"i\":0}"), workflow_start(b"{\"i\":1}")];
    let ids: Vec<WorkflowRunId> = items
        .iter()
        .map(|item| WorkflowRunId::new(item.workflow_run_id))
        .collect();
    let batch = PreparedWorkflowStartBatch {
        total_stored_bytes: items.iter().map(|item| item.encoded_input.len()).sum(),
        items,
    };
    let text = OutcomeUnknownWorkflowStartBatch {
        batch,
        form: perennial_core_model::core::declarations::WorkflowForm::Graph,
    }
    .to_text()
    .expect("text");
    assert_eq!(
        runs_of_text(&text).expect("runs"),
        LostCallRuns::Workflow {
            runs: ids,
            definition: runs_definition(WorkflowForm::Graph)
        }
    );
}

fn signal_to(target: Uuid) -> crate::workflow_engine::signals::PreparedSignal {
    signal_with(target, SignalDedup::ByRequestId)
}

fn signal_with(
    target: Uuid,
    dedup: SignalDedup,
) -> crate::workflow_engine::signals::PreparedSignal {
    prepare_signal(
        SignalSendRequest {
            target: WorkflowRunLocation {
                workflow_run_id: target,
                retention_class_id: 3,
            },
            expected: crate::workflow_engine::expected_run::ExpectedWorkflowRun::named(
                "wf.runs".to_owned(),
            ),
            signal_name: "ask".to_owned(),
            payload: b"1".to_vec(),
            match_key: SignalMatchKey::NoKey,
            dedup,
            request_id: mint_workflow_id().expect("an id"),
        },
        SignalSender::Caller,
    )
    .expect("a valid signal")
}

#[test]
fn a_lost_signal_names_the_run_that_it_signaled() {
    let target = mint_workflow_id().expect("an id");
    let text = OutcomeUnknownSignal {
        signal: signal_to(target),
    }
    .to_text()
    .expect("text");
    assert_eq!(
        runs_of_text(&text).expect("runs"),
        LostCallRuns::Workflow {
            runs: vec![WorkflowRunId::new(target)],
            definition: RunDefinition::SignalTarget
        }
    );
}

#[test]
fn a_lost_signal_or_start_names_the_run_of_its_start() {
    let start = workflow_start(b"{}");
    let run = start.workflow_run_id;
    let signal = signal_to(run);
    let text = OutcomeUnknownSignalOrStart {
        start,
        signal,
        form: perennial_core_model::core::declarations::WorkflowForm::Graph,
    }
    .to_text()
    .expect("text");
    assert_eq!(
        runs_of_text(&text).expect("runs"),
        LostCallRuns::Workflow {
            runs: vec![WorkflowRunId::new(run)],
            definition: runs_definition(WorkflowForm::Graph)
        }
    );
}

fn task_rerun_request(command: Option<Uuid>, new_run: Option<Uuid>) -> TaskRerunRequest {
    TaskRerunRequest {
        command_id: command,
        new_task_run_id: new_run,
        source_task_run_id: Uuid::from_u128(3),
        source_retention_class_id: Some(1),
        source_codec_root_override: None,
        retention_class_id: 1,
        operator_reason: "retry".to_owned(),
        input_override: None,
        queue_override: None,
        priority: None,
        max_attempts: None,
        due: TaskSendDue::Immediate,
        deadline: None,
        once: None,
        trace: None,
        sent_at: None,
    }
}

#[test]
fn a_lost_task_rerun_names_its_new_run_and_falls_back_to_its_command_id() {
    let command = Uuid::from_u128(1);
    let new_run = Uuid::from_u128(2);
    let named = OutcomeUnknownTaskRerun {
        request: task_rerun_request(Some(command), Some(new_run)),
        task_name: "billing_task".to_owned(),
    }
    .to_text()
    .expect("text");
    assert_eq!(
        runs_of_text(&named).expect("runs"),
        LostCallRuns::Task {
            runs: vec![TaskRunId::new(new_run)],
            task_name: "billing_task".to_owned()
        }
    );
    let by_command = OutcomeUnknownTaskRerun {
        request: task_rerun_request(Some(command), None),
        task_name: "billing_task".to_owned(),
    }
    .to_text()
    .expect("text");
    assert_eq!(
        runs_of_text(&by_command).expect("runs"),
        LostCallRuns::Task {
            runs: vec![TaskRunId::new(command)],
            task_name: "billing_task".to_owned()
        }
    );
}

#[test]
fn a_lost_task_rerun_text_with_no_id_is_refused() {
    let text = OutcomeUnknownTaskRerun {
        request: task_rerun_request(None, None),
        task_name: "billing_task".to_owned(),
    }
    .to_text()
    .expect("text");
    assert!(matches!(
        runs_of_text(&text),
        Err(TextFormError::Malformed { .. })
    ));
}

#[test]
fn a_lost_workflow_rerun_names_its_new_run() {
    let command = mint_workflow_id().expect("an id");
    let text = LostWorkflowRerun {
        request: WorkflowRerunRequest {
            command_id: command,
            source: WorkflowRunLocation {
                workflow_run_id: Uuid::from_u128(5),
                retention_class_id: 2,
            },
            operator_reason: "retry".to_owned(),
            key: RerunKey::Unkeyed,
            trace: None,
        },
        definition: crate::broker::outbox::WorkflowDefinition {
            workflow_name: "wf.rerun".to_owned(),
            version: 1,
            form: perennial_core_model::core::declarations::WorkflowForm::Graph,
        },
    }
    .to_text()
    .expect("text");
    assert_eq!(
        runs_of_text(&text).expect("runs"),
        LostCallRuns::Workflow {
            runs: vec![WorkflowRunId::new(command)],
            definition: RunDefinition::Workflow {
                workflow_name: "wf.rerun".to_owned(),
                version: 1,
                form: WorkflowForm::Graph
            }
        }
    );
}

#[test]
fn a_text_that_is_no_lost_call_names_no_runs() {
    let other_kind =
        encode_text_form(TextFormKind::HeldCall, &[LostCallSubtag::TaskSend.byte()]).expect("text");
    assert!(runs_of_text(&other_kind).is_err());
    assert!(runs_of_text("ou_").is_err());
}

#[test]
fn a_lost_workflow_start_names_the_form_that_its_text_holds() {
    for form in [WorkflowForm::Graph, WorkflowForm::DurableFunction] {
        let start = workflow_start(b"{}");
        let run = start.workflow_run_id;
        let class = LeftOutOptions::AsTheCallReadThem;
        let text = OutcomeUnknownWorkflowStart { start, form, class }
            .to_text()
            .expect("text");
        assert_eq!(
            runs_of_text(&text).expect("runs"),
            LostCallRuns::Workflow {
                runs: vec![WorkflowRunId::new(run)],
                definition: runs_definition(form),
            }
        );
    }
}

#[test]
fn a_lost_workflow_start_that_names_no_version_is_refused() {
    let item = WorkflowStartItem::new("wf.runs", None, 2, b"{}".to_vec());
    let start = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
        .expect("a start prepares");
    let text = OutcomeUnknownWorkflowStart {
        start,
        form: WorkflowForm::Graph,
        class: LeftOutOptions::AsTheCallReadThem,
    }
    .to_text()
    .expect("text");
    assert!(matches!(
        runs_of_text(&text),
        Err(TextFormError::Malformed { .. })
    ));
}

fn a_key() -> SendOnce {
    SendOnce {
        key: "order-1".to_owned(),
        keep_micros: None,
    }
}

/// The key fact of the texts of a call with the key `once`, one for each
/// subtag that can have a key or not.
fn key_facts(once: Option<SendOnce>) -> Vec<(LostCallSubtag, LostCallKey)> {
    let mut send_item = task_send_item(b"{}");
    send_item.once = once.clone();
    let send = prepare_task_send(&send_item, &PrepareSendConfig::default()).expect("prepares");
    let sends = PreparedTaskSendBatch {
        total_stored_bytes: send.encoded_input.len(),
        items: vec![send.clone()],
    };
    let mut start_item = WorkflowStartItem::new("wf.runs", Some(1), 2, b"{}".to_vec());
    start_item.once = once.clone();
    let start = prepare_workflow_start(&start_item, &PrepareWorkflowStartConfig::default())
        .expect("prepares");
    let starts = PreparedWorkflowStartBatch {
        total_stored_bytes: start.encoded_input.len(),
        items: vec![start.clone()],
    };
    let mut rerun = task_rerun_request(Some(Uuid::from_u128(1)), Some(Uuid::from_u128(2)));
    rerun.once = once.clone();
    let form = WorkflowForm::Graph;
    let texts = [
        OutcomeUnknownTaskSend {
            send,
            options: OptionsOfLostSend::AsTheCallReadThem,
        }
        .to_text(),
        OutcomeUnknownTaskSendBatch {
            batch: sends,
            options: OptionsOfLostSend::AsTheCallReadThem,
        }
        .to_text(),
        OutcomeUnknownWorkflowStart {
            start,
            form,
            class: LeftOutOptions::AsTheCallReadThem,
        }
        .to_text(),
        OutcomeUnknownWorkflowStartBatch {
            batch: starts,
            form,
        }
        .to_text(),
        OutcomeUnknownTaskRerun {
            request: rerun,
            task_name: "billing_task".to_owned(),
        }
        .to_text(),
        workflow_rerun(once.map_or(RerunKey::Unkeyed, RerunKey::Keyed)).to_text(),
    ];
    texts
        .into_iter()
        .map(|text| {
            let text = text.expect("text");
            (
                super::subtag_of_text(&text).expect("a subtag"),
                key_of_text(&text).expect("a key fact"),
            )
        })
        .collect()
}

fn workflow_rerun(key: RerunKey) -> LostWorkflowRerun {
    LostWorkflowRerun {
        request: WorkflowRerunRequest {
            command_id: Uuid::from_u128(4),
            source: WorkflowRunLocation {
                workflow_run_id: Uuid::from_u128(5),
                retention_class_id: 2,
            },
            operator_reason: "retry".to_owned(),
            key,
            trace: None,
        },
        definition: crate::broker::outbox::WorkflowDefinition {
            workflow_name: "wf.rerun".to_owned(),
            version: 1,
            form: WorkflowForm::Graph,
        },
    }
}

#[test]
fn the_text_of_a_lost_call_says_whether_the_call_had_a_key() {
    let subtags = [
        LostCallSubtag::TaskSend,
        LostCallSubtag::TaskSendBatch,
        LostCallSubtag::WorkflowStart,
        LostCallSubtag::WorkflowStartBatch,
        LostCallSubtag::TaskRerun,
        LostCallSubtag::WorkflowRerun,
    ];
    let of_each = |key| subtags.map(|subtag| (subtag, key)).to_vec();
    assert_eq!(key_facts(Some(a_key())), of_each(LostCallKey::Keyed));
    assert_eq!(key_facts(None), of_each(LostCallKey::Unkeyed));
}

#[test]
fn a_lost_signal_has_a_key_when_its_caller_gave_a_dedup_key() {
    let of = |dedup| {
        let signal = signal_with(mint_workflow_id().expect("an id"), dedup);
        let text = OutcomeUnknownSignal { signal }.to_text().expect("text");
        key_of_text(&text).expect("a key fact")
    };
    assert_eq!(of(SignalDedup::ByRequestId), LostCallKey::Unkeyed);
    assert_eq!(of(SignalDedup::ByKey("a".to_owned())), LostCallKey::Keyed);
}

#[test]
fn a_lost_signal_or_start_has_a_key_when_its_caller_gave_a_dedup_key() {
    let of = |dedup| {
        let start = workflow_start(b"{}");
        let signal = signal_with(start.workflow_run_id, dedup);
        let form = WorkflowForm::Graph;
        let lost = OutcomeUnknownSignalOrStart {
            start,
            signal,
            form,
        };
        key_of_text(&lost.to_text().expect("text")).expect("a key fact")
    };
    assert_eq!(of(SignalDedup::ByRequestId), LostCallKey::Unkeyed);
    assert_eq!(of(SignalDedup::ByKey("a".to_owned())), LostCallKey::Keyed);
}

#[test]
fn a_text_that_is_no_lost_call_has_no_key_fact() {
    assert!(key_of_text("ou_").is_err());
}

//! The text of one lost call of each verb that a client repeats, for the fixture of the wire answers. The Rust client
//! repeats a lost call by a text that the core reads, so its test needs real ones.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{json, Value};

use super::answer_fixtures::{at, SAMPLE_TASK_RUN, SAMPLE_WORKFLOW_RUN};
use perennial_core_model::core::declarations::WorkflowForm;
use perennial_core_store::broker::outbox::WorkflowDefinition;
use perennial_core_store::broker::repeat::{
    LeftOutOptions, OptionsOfLostSend, OutcomeUnknownTaskSend, OutcomeUnknownTaskSendBatch,
    OutcomeUnknownWorkflowStart, OutcomeUnknownWorkflowStartBatch,
};
use perennial_core_store::broker::workflow_reads::WorkflowRunLocation;
use perennial_core_store::history::enqueue::{
    prepare_task_send, PrepareSendConfig, PreparedTaskSend, PreparedTaskSendBatch, TaskSendDue,
    TaskSendItem,
};
use perennial_core_store::history::rerun::{RerunKey, TaskRerunRequest, WorkflowRerunRequest};
use perennial_core_store::text_forms::signal::OutcomeUnknownSignal;
use perennial_core_store::text_forms::task_rerun::OutcomeUnknownTaskRerun;
use perennial_core_store::text_forms::workflow_rerun::LostWorkflowRerun;
use perennial_core_store::workflow_engine::signals::{
    prepare_signal, SignalDedup, SignalMatchKey, SignalSendRequest, SignalSender,
};
use perennial_core_store::workflow_engine::start::{
    prepare_workflow_start, PrepareWorkflowStartConfig, PreparedWorkflowStart,
    PreparedWorkflowStartBatch, WorkflowStartItem,
};

const FLOW: &str = "sample_flow";
const TASK: &str = "sample_task";

fn send() -> PreparedTaskSend {
    let item = TaskSendItem::new(TASK, 3, b"1".to_vec());
    let mut send =
        prepare_task_send(&item, &PrepareSendConfig::default()).expect("a send prepares");
    send.task_run_id = SAMPLE_TASK_RUN;
    send.sent_at = at();
    send
}

fn start() -> PreparedWorkflowStart {
    let item = WorkflowStartItem::new(FLOW, Some(1), 2, b"1".to_vec());
    let mut start = prepare_workflow_start(&item, &PrepareWorkflowStartConfig::default())
        .expect("a start prepares");
    start.workflow_run_id = SAMPLE_WORKFLOW_RUN;
    start.started_at = at();
    start
}

fn receiver() -> WorkflowRunLocation {
    WorkflowRunLocation {
        workflow_run_id: SAMPLE_WORKFLOW_RUN,
        retention_class_id: 1,
    }
}

fn signal_text() -> String {
    let request = SignalSendRequest {
        target: receiver(),
        expected: perennial_core_store::workflow_engine::expected_run::ExpectedWorkflowRun::named(
            FLOW.to_owned(),
        ),
        signal_name: "sample_question".to_owned(),
        payload: b"{\"n\":1}".to_vec(),
        match_key: SignalMatchKey::NoKey,
        dedup: SignalDedup::ByRequestId,
        request_id: SAMPLE_TASK_RUN,
    };
    let signal = prepare_signal(request, SignalSender::Caller).expect("a signal prepares");
    OutcomeUnknownSignal { signal }.to_text().expect("a text")
}

fn task_rerun_text() -> String {
    let request = TaskRerunRequest {
        command_id: Some(SAMPLE_TASK_RUN),
        new_task_run_id: Some(SAMPLE_TASK_RUN),
        source_task_run_id: SAMPLE_WORKFLOW_RUN,
        source_retention_class_id: Some(1),
        source_codec_root_override: None,
        retention_class_id: 1,
        operator_reason: "r".to_owned(),
        input_override: None,
        queue_override: None,
        priority: None,
        max_attempts: None,
        due: TaskSendDue::Immediate,
        deadline: None,
        once: None,
        trace: None,
        sent_at: None,
    };
    OutcomeUnknownTaskRerun {
        request,
        task_name: TASK.to_owned(),
    }
    .to_text()
    .expect("a text")
}

fn workflow_rerun_text() -> String {
    let request = WorkflowRerunRequest {
        command_id: SAMPLE_WORKFLOW_RUN,
        source: receiver(),
        operator_reason: "r".to_owned(),
        key: RerunKey::Unkeyed,
        trace: None,
    };
    LostWorkflowRerun {
        request,
        definition: WorkflowDefinition {
            workflow_name: FLOW.to_owned(),
            version: 1,
            form: WorkflowForm::DurableFunction,
        },
    }
    .to_text()
    .expect("a text")
}

/// The text of a lost call by the name of the call of the client that repeats it.
pub(super) fn lost_call_texts() -> Value {
    let form = WorkflowForm::DurableFunction;
    let sends = PreparedTaskSendBatch {
        total_stored_bytes: send().encoded_input.len(),
        items: vec![send()],
    };
    let starts = PreparedWorkflowStartBatch {
        total_stored_bytes: start().encoded_input.len(),
        items: vec![start()],
    };
    let lost_send = OutcomeUnknownTaskSend {
        send: send(),
        options: OptionsOfLostSend::AsTheCallReadThem,
    };
    let lost_sends = OutcomeUnknownTaskSendBatch {
        batch: sends,
        options: OptionsOfLostSend::AsTheCallReadThem,
    };
    let lost_start = OutcomeUnknownWorkflowStart {
        start: start(),
        form,
        class: LeftOutOptions::AsTheCallReadThem,
    };
    json!({
        "send": lost_send.to_text().expect("a text"),
        "send_batch": lost_sends.to_text().expect("a text"),
        "start": lost_start.to_text().expect("a text"),
        "start_batch": OutcomeUnknownWorkflowStartBatch { batch: starts, form }.to_text().expect("a text"),
        "signal": signal_text(),
        "rerun_task": task_rerun_text(),
        "rerun_workflow": workflow_rerun_text(),
    })
}

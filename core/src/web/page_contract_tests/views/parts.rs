//! The examples of the parts of a run detail that the run row does not hold:
//! published values, signals, open waits and end hooks.

use chrono::{DateTime, Utc};

use super::{at_second, run_id};
use crate::web::ops_routes::RunKindView;
use crate::web::run_parts::{
    delivery_text, EndHookOutcomeView, EndHookView, OpenWaitView, PublishedValueView,
    ShownValueView, SignalView,
};
use crate::web::time_text::RunIdView;
use crate::web::view::step_kind_text;
use perennial_core_model::events::feed_codes::HookNotStartedCause;
use perennial_core_store::broker::workflow_reads::WorkflowStepKind;
use perennial_core_store::workflow_engine::signals::SignalDelivery;

fn published(name: &str, publish_count: i32, value: ShownValueView) -> PublishedValueView {
    PublishedValueView {
        name: name.to_owned(),
        publish_count,
        published_at: at_second(12),
        value,
    }
}

/// One published value of each form.
pub(super) fn published_values() -> Vec<PublishedValueView> {
    vec![
        published("customer", 1, ShownValueView::Erased),
        published(
            "report",
            3,
            ShownValueView::TooLargeToShow { bytes: 91_250 },
        ),
        published("score", 1, ShownValueView::Removed),
        published("sealed_note", 1, ShownValueView::Unreadable),
        published(
            "stage",
            2,
            ShownValueView::Shown {
                json: "{\"stage\":\"review\",\"claim\":9007199254740993}".to_owned(),
            },
        ),
    ]
}

/// A signal that waits in the buffer of the run since `second`.
pub(super) fn waiting_signal(name: &str, second: i64) -> SignalView {
    SignalView {
        name: name.to_owned(),
        arrived_at: at_second(second),
        delivery: delivery_text(SignalDelivery::Buffered),
        consumed_by_step_seq: None,
    }
}

/// A signal that the wait of `step_seq` took when it arrived at `second`.
pub(super) fn received_signal(name: &str, second: i64, step_seq: i32) -> SignalView {
    SignalView {
        delivery: delivery_text(SignalDelivery::Delivered),
        consumed_by_step_seq: Some(step_seq),
        ..waiting_signal(name, second)
    }
}

pub(super) fn open_wait(
    step_seq: i32,
    kind: WorkflowStepKind,
    signal_names: &[&str],
    due_at: Option<DateTime<Utc>>,
) -> OpenWaitView {
    OpenWaitView {
        step_seq,
        kind: step_kind_text(kind),
        signal_names: signal_names.iter().map(|&name| name.to_owned()).collect(),
        due_at,
    }
}

/// The task hook of a run that has not ended.
pub(super) fn waiting_hook() -> EndHookView {
    EndHookView {
        hook_index: 1,
        run_kind: RunKindView::TaskRun,
        target_name: "notify_owner".to_owned(),
        workflow_version: None,
        outcome: EndHookOutcomeView::StartsAtTheEnd,
    }
}

/// The hooks of an ended run: one for each thing that a hook does at an end.
pub(super) fn ended_hooks() -> Vec<EndHookView> {
    vec![
        EndHookView {
            outcome: EndHookOutcomeView::Started {
                run_id: RunIdView::Task(run_id(20)),
            },
            ..waiting_hook()
        },
        EndHookView {
            hook_index: 2,
            run_kind: RunKindView::WorkflowRun,
            target_name: "archive_claim".to_owned(),
            workflow_version: Some(4),
            outcome: EndHookOutcomeView::NotStarted {
                cause: HookNotStartedCause::RunLimitFull.as_str(),
            },
        },
        EndHookView {
            hook_index: 3,
            outcome: EndHookOutcomeView::NotRecorded,
            ..waiting_hook()
        },
    ]
}

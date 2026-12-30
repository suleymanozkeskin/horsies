//! The event handlers of a booting worker: the notice pipeline that brings
//! the committed feed events to the event queue, and the handler child that
//! runs the handlers.
//!
//! The pipeline has two sources. A wake-up child that commits feed events
//! sends them to the parent as `notice_events` frames, which the board of the
//! children routes to the forwarder. The events that the parent commits
//! itself (the end of a task, an incident, a scheduler fire, a reaper end)
//! come from the tap of the parent pools. Both end at the forwarder, which
//! decodes them and offers them to the event queue of the handler child.
//!
//! A worker whose app has no event handler runs no pipeline. A worker whose
//! app has no handler but asks for worker-ended spans runs a handler child
//! and no pipeline.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::sync::Arc;

use super::worker_telemetry::{HandlerChildInputs, HandlerChildNeed};
use crate::worker::children::ChildLaunch;
use crate::worker::executor::handler_child::{
    start_notice_forwarder, HandlerChildBounds, HandlerChildConfig, HandlerChildRun,
    HandlerChildState, HandlerChildStopped, HandlerChildView, NoticeDecoder, NoticeForwarder,
    ParentTap, HANDLER_CHILD_PROCESS_NAME,
};
use crate::worker::executor::placement::ChildCpus;
use crate::worker::executor::protocol::{
    ChildKind, InitFrame, NoticeForwarding, StoredValueLimitBytes,
};
use crate::worker::executor::supervisor::notice_route::{FeedBell, NoticeRoute};
use crate::worker::executor::supervisor::{SpawnerHandle, CHILD_KILL_WAIT};
use crate::worker::telemetry::WorkerTelemetry;
use perennial_core_model::client_settings::app_settings::SendsAndStarts;
use perennial_core_model::worker_manifest::{EventHandlers, WorkerEndedSpans};
use perennial_core_store::broker::core_rows::StatementLog;
use perennial_core_store::broker::pools::BrokerPools;

/// The running notice pipeline of a worker.
pub(crate) enum NoticePipeline {
    /// The app has no event handler: nothing is forwarded.
    NoHandlers,
    Running(RunningNotices),
}

/// The parts of a running notice pipeline.
pub(crate) struct RunningNotices {
    forwarder: Arc<NoticeForwarder>,
    _decoder: NoticeDecoder,
    parent_tap: ParentTap,
}

/// What the notice pipeline reads: the handlers of the app and the pools of
/// the parent.
pub(super) struct NoticeStart<'a> {
    pub(super) handlers: &'a EventHandlers,
    pub(super) pools: &'a BrokerPools,
    pub(super) log: StatementLog,
    pub(super) telemetry: &'a WorkerTelemetry,
}

impl NoticePipeline {
    /// Start the pipeline when the app has an event handler.
    ///
    /// # Panics
    ///
    /// When a parent pool already taps its feed events: the pools of a
    /// booting worker are new, so a tap is a defect of the boot.
    pub(super) fn start(start: &NoticeStart<'_>) -> Self {
        match start.handlers {
            EventHandlers::NoHandlers => Self::NoHandlers,
            EventHandlers::Handlers { .. } => {
                let (forwarder, decoder) = start_notice_forwarder(
                    start.pools.main_shared(),
                    start.log,
                    start.telemetry.clone(),
                );
                let pools = [
                    ("main", start.pools.main_shared()),
                    ("session work", start.pools.session_work_shared()),
                ];
                let parent_tap = match ParentTap::start(&pools, Arc::clone(&forwarder)) {
                    Ok(tap) => tap,
                    Err(refused) => panic!("{refused}"),
                };
                Self::Running(RunningNotices {
                    forwarder,
                    _decoder: decoder,
                    parent_tap,
                })
            }
        }
    }

    /// Where the `notice_events` frames of the children go, and the bell
    /// `feed` of their `feed_written` frames.
    pub(super) fn route(&self, feed: Arc<dyn FeedBell>) -> NoticeRoute {
        match self {
            Self::NoHandlers => NoticeRoute::Bell(feed),
            Self::Running(running) => {
                NoticeRoute::SinkAndBell(Arc::clone(&running.forwarder) as _, feed)
            }
        }
    }

    /// Stop the tap of the parent after its last pass. Call it after the
    /// last commit of the parent. The batches that wait for the decoder at
    /// this time may be dropped with the pipeline: delivery to a handler is
    /// at most once.
    pub(super) async fn stop(self) {
        match self {
            Self::NoHandlers => {}
            Self::Running(running) => running.parent_tap.stop().await,
        }
    }
}

/// The handler child of a worker.
pub(crate) enum HandlerChildParts {
    /// The worker runs no handler child.
    NotRun,
    Run(HandlerChildRun),
}

/// What the start of the handler child reads.
pub(super) struct HandlerChildStart<'a> {
    pub(super) need: HandlerChildNeed,
    pub(super) launch: &'a ChildLaunch,
    pub(super) stored_value_limit: StoredValueLimitBytes,
    pub(super) sends_and_starts: SendsAndStarts,
    pub(super) cpus: ChildCpus,
    pub(super) spawner: SpawnerHandle,
}

/// How the handler child of a worker ended its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HandlerChildEnd {
    /// The worker ran no handler child.
    NotRun,
    /// The worker stopped its handler child.
    Stopped(HandlerChildStopped),
}

/// The first frame of the handler child: the launch of the host. The child
/// forwards no feed events: it commits none of a workflow.
fn handler_init(
    launch: &ChildLaunch,
    stored_value_limit: StoredValueLimitBytes,
    sends_and_starts: SendsAndStarts,
    ended_spans: WorkerEndedSpans,
) -> InitFrame {
    InitFrame {
        program: launch.program.clone(),
        log_level: launch.log_level,
        database: Some(launch.database.clone()),
        process_name: HANDLER_CHILD_PROCESS_NAME.to_owned(),
        child_kind: ChildKind::Handler,
        start_hook: launch.start_hook,
        stored_value_limit,
        sends_and_starts,
        notice_forwarding: NoticeForwarding::NotForwarded,
        ended_spans,
        served_app: launch.served_app.clone(),
    }
}

impl HandlerChildParts {
    /// Start the handler child when `start.need` asks for one; otherwise
    /// start nothing. Returns at once: the child boots in the background.
    pub(super) fn start(start: HandlerChildStart<'_>) -> Self {
        match start.need {
            HandlerChildNeed::NotNeeded => Self::NotRun,
            HandlerChildNeed::Needed(inputs) => {
                let HandlerChildInputs {
                    events,
                    spans,
                    metrics,
                    ended_spans_setting,
                } = *inputs;
                let config = HandlerChildConfig {
                    command: start.launch.command.clone(),
                    init: handler_init(
                        start.launch,
                        start.stored_value_limit,
                        start.sends_and_starts,
                        ended_spans_setting,
                    ),
                    cpus: start.cpus,
                    kill_wait: CHILD_KILL_WAIT,
                    bounds: HandlerChildBounds::WORKER,
                };
                Self::Run(HandlerChildRun::start(
                    config,
                    events,
                    spans,
                    metrics,
                    start.spawner,
                ))
            }
        }
    }

    /// Wait for the end of the first boot of the child, at most its ready
    /// bound, and log the state. The worker claims after it in every case.
    pub(super) async fn log_first_boot(&self) {
        match self {
            Self::NotRun => {}
            Self::Run(run) => match run.first_boot().await {
                HandlerChildState::Up { pid } => {
                    tracing::info!("the handler child is up (pid {})", pid.get());
                }
                HandlerChildState::Off => {}
                state @ (HandlerChildState::Starting | HandlerChildState::Down(_)) => {
                    tracing::warn!(
                        "the handler child is not up when the worker starts to claim: {state:?}; \
                         the events wait in the event queue or drop and count"
                    );
                }
            },
        }
    }

    /// A read view of the state of the child: always off for a worker that
    /// runs none.
    pub(super) fn view(&self) -> HandlerChildView {
        match self {
            Self::NotRun => HandlerChildView::off(),
            Self::Run(run) => run.view(),
        }
    }

    /// Stop the child within its stop bound.
    pub(super) async fn stop(self) -> HandlerChildEnd {
        match self {
            Self::NotRun => HandlerChildEnd::NotRun,
            Self::Run(run) => HandlerChildEnd::Stopped(run.stop().await),
        }
    }
}

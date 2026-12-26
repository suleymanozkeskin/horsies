//! The feed calls and the operator calls on the wire (`feed.register`,
//! `feed.unregister`, `feed.acknowledge_and_read`, `feed.current_position`,
//! `ops.list_runs`, `ops.health`, `ops.drain_worker`, `ops.registered_workflow`,
//! `ops.database_time`, `ops.replay_test`, `ops.check_live`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

pub(crate) mod feed;
mod health;
pub(crate) mod kit;
mod ops;
mod runs;

// The requests of the feed and ops calls.
pub use kit::NoArguments;
pub use ops::{
    DrainWorkerRequest, InstallOutboxRequest, ReasonWire, RegisteredWorkflowRequest,
    ReplayTestRequest, VersionWire,
};
pub use runs::ListRunsRequest;

#[cfg(test)]
mod tests;

use std::sync::Arc;

use self::ops::mint_command_id;
use crate::client::ConnectWait;
use crate::operations::feed::{
    ReadFeed, ReadFeedPosition, RegisterFeedReader, UnregisterFeedReader,
};
use crate::operations::ops::check_live::CheckLive;
use crate::operations::ops::install_outbox::InstallOutbox;
use crate::operations::ops::replay_test::ReplayTest;
use crate::operations::ops::{
    DrainWorker, ListRuns, ReadDatabaseTime, ReadHealth, ReadRegisteredWorkflow,
};
use crate::operations::wire::operation::{
    built, BuildContext, BuildFailure, BuildFuture, ReachedFrom, WireCallKind, WireOperation,
};
use crate::operations::CallName;
use crate::refusal::{NameKind, SubjectTarget};

impl WireOperation for RegisterFeedReader {
    const NAME: &'static str = "register_feed_reader";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = Self;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        crate::operations::CoreOperation::target(request)
    }

    fn build<'a>(request: Self, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request)
    }
}

impl WireOperation for UnregisterFeedReader {
    const NAME: &'static str = "unregister_feed_reader";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = Self;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        crate::operations::CoreOperation::target(request)
    }

    fn build<'a>(request: Self, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request)
    }
}

impl WireOperation for ReadFeed {
    const NAME: &'static str = "read_feed";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = Self;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        crate::operations::CoreOperation::target(request)
    }

    /// A read waits for the connect at most as long as it waits for an
    /// event.
    fn connect_wait(request: &Self) -> ConnectWait {
        ConnectWait::of_wait(request.max_wait.get())
    }

    fn build<'a>(request: Self, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request)
    }
}

impl WireOperation for ReadFeedPosition {
    const NAME: &'static str = "read_feed_position";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = Self;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        crate::operations::CoreOperation::target(request)
    }

    fn build<'a>(request: Self, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request)
    }
}

impl WireOperation for ListRuns {
    const NAME: &'static str = "list_runs";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = ListRunsRequest;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(_request: &Self::Request) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    fn build<'a>(
        request: ListRunsRequest,
        _context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        let operation = request
            .page_request()
            .map(|request| ListRuns { request })
            .map_err(BuildFailure::Failed);
        Box::pin(std::future::ready(operation))
    }
}

impl WireOperation for ReadHealth {
    const NAME: &'static str = "read_health";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = NoArguments;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(_request: &Self::Request) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    /// The health read keeps the memory of the sequencer check of its
    /// database for the life of the process.
    fn build<'a>(_request: NoArguments, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(ReadHealth {
            sequencer_watch: Arc::clone(context.connected.sequencer_watch()),
        })
    }
}

impl WireOperation for DrainWorker {
    const NAME: &'static str = "drain_worker";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = DrainWorkerRequest;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(_request: &Self::Request) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    /// Mints the command id of the drain from the clock of the client.
    fn build<'a>(
        request: DrainWorkerRequest,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        Box::pin(async move {
            let command_id = mint_command_id(CallName::DrainWorker, context).await?;
            Ok(DrainWorker {
                worker: request.worker,
                command_id,
                reason: request.reason.0,
            })
        })
    }
}

impl WireOperation for ReadRegisteredWorkflow {
    const NAME: &'static str = "read_registered_workflow";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = RegisteredWorkflowRequest;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        SubjectTarget::named(NameKind::Workflow, &request.name)
    }

    fn build<'a>(
        request: RegisteredWorkflowRequest,
        _context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        built(ReadRegisteredWorkflow {
            name: request.name,
            version: request.version.map(|version| version.0),
        })
    }
}

impl WireOperation for ReadDatabaseTime {
    const NAME: &'static str = "read_database_time";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = Self;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(request: &Self::Request) -> SubjectTarget {
        crate::operations::CoreOperation::target(request)
    }

    fn build<'a>(request: Self, _context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(request)
    }
}

impl WireOperation for ReplayTest {
    const NAME: &'static str = "replay_test";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = ReplayTestRequest;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(_request: &Self::Request) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    /// The replay runs the durable bodies of the code of the client.
    fn build<'a>(
        request: ReplayTestRequest,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        let operation = request
            .max_runs()
            .map(|max_runs| {
                ReplayTest::new(
                    Arc::clone(context.checked().code()),
                    Arc::clone(context.checked().definitions()),
                    max_runs,
                )
            })
            .map_err(BuildFailure::Failed);
        Box::pin(std::future::ready(operation))
    }
}

impl WireOperation for CheckLive {
    const NAME: &'static str = "check_live";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = NoArguments;
    const KIND: WireCallKind = WireCallKind::Read;

    fn target_of(_request: &Self::Request) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    /// The check compares the definitions, the code and the settings of the
    /// client with its database.
    fn build<'a>(_request: NoArguments, context: &'a BuildContext<'a>) -> BuildFuture<'a, Self> {
        built(CheckLive::of_client(context.checked()))
    }
}

impl WireOperation for InstallOutbox {
    const NAME: &'static str = "install_outbox";
    const REACHED_FROM: ReachedFrom = ReachedFrom::AppOnly;
    type Request = InstallOutboxRequest;
    const KIND: WireCallKind = WireCallKind::Write;

    fn target_of(_request: &Self::Request) -> SubjectTarget {
        SubjectTarget::NoTarget
    }

    /// The call resolves the declared separate app database of the client.
    fn build<'a>(
        request: InstallOutboxRequest,
        context: &'a BuildContext<'a>,
    ) -> BuildFuture<'a, Self> {
        let operation = InstallOutbox::of_client(context.checked(), request.database.as_str())
            .map_err(BuildFailure::Failed);
        Box::pin(std::future::ready(operation))
    }
}

crate::wire_family!(
    RegisterFeedReader,
    UnregisterFeedReader,
    ReadFeed,
    ReadFeedPosition,
    ListRuns,
    ReadHealth,
    DrainWorker,
    ReadRegisteredWorkflow,
    ReadDatabaseTime,
    ReplayTest,
    CheckLive,
    InstallOutbox,
);

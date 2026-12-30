//! Task, graph, durable function, and schedule definitions for each [`Instance`] (v0.9.0).

use std::time::Duration;

use chrono_tz::Tz;
use perennial::{Cap, Cluster, Definitions, Schedule, SchedulePattern, ScheduleSet, Task};

use crate::instance::{
    CLUSTER_WIDE_CAP, Instance, SCHEDULE_CATCH_UP, SCHEDULE_CRON_EVERY_MINUTE,
    SCHEDULE_INTERVAL_SECONDS, SCHEDULE_SIMPLE_INTERVAL, SCHEDULE_WITH_ARGS, SCHEDULED_VALUE,
};

pub mod basic;
pub mod cancel;
pub mod classes;
pub mod custom;
pub mod fencing;
pub mod limits;
pub mod problems;
pub mod recovery;
pub mod retry;
pub mod scheduled;
pub mod second_set;
pub mod subworkflow;
pub mod topology;
pub mod workflow;

/// The definitions registered by both producer and worker for `instance`.
pub fn definitions(instance: Instance) -> Definitions {
    match instance {
        Instance::CustomQueues => custom_definitions(),
        Instance::RecoveryQueues => recovery_queue_definitions(),
        Instance::Scheduler => add_scheduler_definitions(default_definitions()),
        Instance::QueuePriorityOutOfBound => Definitions::new().task::<custom::PriorityZeroTask>(),
        Instance::DefinitionProblems => problems::definitions(),
        Instance::ClusterCap => {
            default_definitions().cluster(Cluster::new().cluster_cap(Cap::AtMost(CLUSTER_WIDE_CAP)))
        }
        Instance::Default | Instance::Recovery | Instance::SoftCap | Instance::Handlers => {
            default_definitions()
        }
    }
}

fn default_definitions() -> Definitions {
    Definitions::new()
        // Basic tasks
        .task::<basic::Healthcheck>()
        .task::<basic::Simple>()
        .task::<basic::RefusesItsInput>()
        .task::<basic::Kwargs>()
        .task::<basic::DeliberateErrorTask>()
        .task::<basic::NoRetryTask>()
        .task::<basic::ComplexResultTask>()
        .blocking_task::<basic::Slow>()
        .blocking_task::<basic::TimeoutSleeper>()
        .task::<basic::AsyncTimeoutSleeper>()
        .task::<basic::TimeoutRetrySleeper>()
        .task::<basic::Pid>()
        .task::<basic::Panics>()
        .blocking_task::<basic::Abort>()
        .blocking_task::<basic::CrashMidBody>()
        .blocking_task::<basic::CrashEveryAttempt>()
        .task::<basic::Idempotent>()
        .blocking_task::<basic::SlowIdempotent>()
        .blocking_task::<basic::SlowRetriedOnLoss>()
        .task::<basic::AsyncSends>()
        .task::<basic::Stamp>()
        // Retry tasks
        .task::<retry::RetryExhausted>()
        .task::<retry::RetrySuccess>()
        .task::<retry::Exponential>()
        .task::<retry::RetryErrorCode>()
        .task::<retry::RetryOtherCode>()
        .task::<retry::RetryLongInterval>()
        // Execution class tasks
        .task::<classes::SharedHealthcheck>()
        .blocking_task::<classes::ThreadHealthcheck>()
        .task::<classes::SharedSleep>()
        .task::<classes::SharedHang>()
        .task::<classes::SharedCooperative>()
        .blocking_task::<classes::ThreadSleep>()
        .blocking_task::<classes::ThreadHang>()
        .blocking_task::<classes::ThreadNeighbour>()
        .blocking_task::<classes::ThreadTimeoutRetry>()
        .blocking_task::<classes::OutlivesDrain>()
        // Fencing tasks
        .task::<fencing::FenceIsolatedAsync>()
        .blocking_task::<fencing::FenceIsolatedBlocking>()
        .task::<fencing::FenceSharedAsync>()
        .blocking_task::<fencing::FenceSharedThread>()
        .task::<fencing::FenceRetry>()
        .task::<fencing::FenceChain>()
        // Running-cancel tasks
        .task::<cancel::CancelIsolatedAsync>()
        .blocking_task::<cancel::CancelIsolatedBlocking>()
        .task::<cancel::CancelSharedAsync>()
        .task::<cancel::CancelWaitedShared>()
        .task::<cancel::CancelWaitedIsolated>()
        .blocking_task::<cancel::CancelSharedThread>()
        .blocking_task::<cancel::CancelIgnoredWithGrace>()
        .blocking_task::<cancel::CancelIgnoredLeaveToBody>()
        // Workflow tasks, graphs, and durable functions
        .task::<workflow::StepTask>()
        .task::<workflow::SlowStepTask>()
        .task::<workflow::ProduceIntTask>()
        .task::<workflow::DoubleNodeTask>()
        .task::<workflow::SumTwoTask>()
        .task::<workflow::FanInSummaryTask>()
        .task::<workflow::ProduceDictTask>()
        .task::<workflow::ReceiveDictTask>()
        .task::<workflow::MarkTask>()
        .task::<workflow::RecordHookTask>()
        .graph::<workflow::DiamondGraph>()
        .graph::<workflow::FanOutQuorumGraph>()
        .graph::<workflow::DictDataflowGraph>()
        .graph::<workflow::AnyOfGraph>()
        .graph::<workflow::LinearGraph>()
        .graph::<workflow::FanOutAllGraph>()
        .durable_function::<workflow::DurableApprovalWf>()
        // Sub-workflow tasks, graphs, and durable functions
        .task::<subworkflow::ChildDoubleTask>()
        .graph::<subworkflow::LeafChildGraph>()
        .graph::<subworkflow::ParentGraph>()
        .graph::<subworkflow::GrandparentGraph>()
        .durable_function::<subworkflow::DurableParentWf>()
        // A run limit keyed by an input field, on a send and on a durable step
        .task::<limits::KeyedWork>()
        .durable_function::<limits::KeyedStepFlow>()
        // Quick tasks of each seat kind and tasks that leave work after their body returns
        .task::<second_set::QuickIsolated>()
        .task::<second_set::QuickShared>()
        .blocking_task::<second_set::QuickThread>()
        .task::<second_set::LeftEndsWithinGraceShared>()
        .task::<second_set::LeftEndsWithinGraceIsolated>()
        .task::<second_set::LeftStartsMoreInGraceShared>()
        .task::<second_set::LeftStartsMoreInGraceIsolated>()
        .task::<second_set::LeftAliveAfterGraceShared>()
        .task::<second_set::LeftAliveAfterGraceIsolated>()
        .task::<second_set::LeftSwallowsEveryCancelShared>()
        .task::<second_set::LeftSwallowsEveryCancelIsolated>()
        .task::<second_set::LeftPastTheDeadlineShared>()
        .task::<second_set::LeftPastTheDeadlineIsolated>()
        // The task and graph of the transaction-pooler live test
        .task::<topology::DoubleTask>()
        .graph::<topology::DoubleGraph>()
}

fn custom_definitions() -> Definitions {
    Definitions::new()
        .task::<custom::CustomHealthcheck>()
        .task::<custom::HighTask>()
        .task::<custom::NormalTask>()
        .task::<custom::LowTask>()
        .blocking_task::<custom::SlowHighTask>()
        .blocking_task::<custom::SlowNormalTask>()
        .blocking_task::<custom::SlowLowTask>()
}

fn recovery_queue_definitions() -> Definitions {
    Definitions::new()
        .task::<recovery::RecoveryHealthcheck>()
        .blocking_task::<recovery::RecoveryWfStep>()
}

fn add_scheduler_definitions(defs: Definitions) -> Definitions {
    defs.task::<scheduled::ScheduledSimple>()
        .task::<scheduled::ScheduledWithArgs>()
        .task::<scheduled::CatchUpTask>()
        .task::<scheduled::CronTask>()
        .schedules(
            ScheduleSet::new("test")
                .schedule(Schedule::new(
                    SCHEDULE_SIMPLE_INTERVAL,
                    scheduled::ScheduledSimple::call(()),
                    SchedulePattern::interval(Duration::from_secs(SCHEDULE_INTERVAL_SECONDS)),
                    Tz::UTC,
                    1,
                ))
                .schedule(Schedule::new(
                    SCHEDULE_WITH_ARGS,
                    scheduled::ScheduledWithArgs::call(scheduled::ScheduledArgsInput {
                        value: SCHEDULED_VALUE,
                    }),
                    SchedulePattern::interval(Duration::from_secs(SCHEDULE_INTERVAL_SECONDS)),
                    Tz::UTC,
                    1,
                ))
                .schedule(Schedule::new(
                    SCHEDULE_CATCH_UP,
                    scheduled::CatchUpTask::call(()),
                    SchedulePattern::interval(Duration::from_secs(1)),
                    Tz::UTC,
                    5,
                ))
                .schedule(Schedule::new(
                    SCHEDULE_CRON_EVERY_MINUTE,
                    scheduled::CronTask::call(()),
                    SchedulePattern::cron("* * * * *"),
                    Tz::UTC,
                    1,
                )),
        )
}

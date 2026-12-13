//! Tests of the answers of `serve` for a refused worker start: one case for
//! each class of the v9 answer, and one for each kind of defect.

use std::num::NonZeroU64;
use std::time::Duration;

use crate::broker::connect::ProcessConnectError;
use crate::broker::registries::RegistrationError;
use crate::catalog::{DeployCode, TransientCode};
use crate::core::config::worker_profile::ProfileSelectionRefused;
use crate::operations::{CallName, CallSite, LostReplyRepair, StatementAccess};
use crate::refusal::convert::{Failure, RefusalOf};
use crate::refusal::{ContractDefect, DefectCause, RefusalKind, StoredWhat};
use crate::worker::backoff::DatabaseStartFailed;
use crate::worker::config::ServedQueuesRefused;
use crate::worker::config::ServedQueuesRefused as Served;
use crate::worker::executor::placement::{PlacementRefused, WorkerNotPlaced};
use crate::worker::executor::slots::board::PoolFailure;
use crate::worker::executor::slots::start::ChildrenStartFailed;
use crate::worker::from_manifest::{RegistrationRefused, WorkerStartRefused};
use crate::worker::scheduler::service::SchedulerConfigError;

fn serve_site() -> CallSite {
    CallSite {
        call: CallName::Serve,
        access: StatementAccess::Writes,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

fn kind_of(refused: WorkerStartRefused) -> RefusalKind {
    match refused.failure(&serve_site()) {
        Failure::Refused { kind, .. } => kind,
        Failure::Defect(defect) => panic!("a refusal was expected, not {defect:?}"),
    }
}

fn defect_cause_of(refused: WorkerStartRefused) -> DefectCause {
    match refused.failure(&serve_site()) {
        Failure::Defect(defect) => defect.cause,
        Failure::Refused { kind, .. } => panic!("a defect was expected, not {kind:?}"),
    }
}

#[test]
fn a_registration_that_makes_too_many_end_hook_targets_is_a_deploy_error_with_its_own_code() {
    let refused = WorkerStartRefused::Registration(RegistrationRefused::Refused(
        RegistrationError::EndHookTargetMaximumReached { rows: 99_999 },
    ));
    assert_eq!(
        kind_of(refused),
        RefusalKind::Deploy(DeployCode::EndHookTargetMaximumReached)
    );
}

#[test]
fn a_database_start_that_met_an_empty_database_is_a_deploy_error_by_the_cause_of_the_connect() {
    let refused = WorkerStartRefused::DatabaseStart(DatabaseStartFailed::NotRetryable {
        attempt: NonZeroU64::MIN,
        cause: ProcessConnectError::SchemaMissing,
    });
    assert_eq!(
        kind_of(refused),
        RefusalKind::Deploy(DeployCode::DatabaseSchemaObjectMissing)
    );
}

#[test]
fn a_registration_that_ran_past_its_bound_is_a_transient_error() {
    let refused = WorkerStartRefused::Registration(RegistrationRefused::TimeLimitPassed {
        bound: Duration::from_secs(30),
    });
    assert_eq!(
        kind_of(refused),
        RefusalKind::Transient(TransientCode::DatabaseStatementTimedOut)
    );
}

#[test]
fn a_setting_that_the_check_passes_and_the_start_refuses_is_a_defect() {
    let refused = WorkerStartRefused::Profile(ProfileSelectionRefused::NotGiven {
        defined: Vec::new(),
    });
    assert_eq!(
        defect_cause_of(refused),
        DefectCause::ContractBroken {
            what: ContractDefect::WorkerSettingsRefusedAfterCheck
        }
    );
}

/// The deploy code of a refused start.
fn deploy_code_of(refused: WorkerStartRefused) -> DeployCode {
    let RefusalKind::Deploy(code) = kind_of(refused) else {
        panic!("a deploy error was expected");
    };
    code
}

fn registry(error: RegistrationError) -> WorkerStartRefused {
    WorkerStartRefused::Registration(RegistrationRefused::Refused(error))
}

#[test]
fn each_registry_conflict_with_the_stored_definitions_has_its_own_deploy_code() {
    let conflicts = [
        (
            RegistrationError::RunLimitDefinitionConflict {
                limit_name: "l".to_owned(),
                field: "scope",
                stored: "1".to_owned(),
                declared: "2".to_owned(),
            },
            DeployCode::RunLimitDefinitionConflict,
        ),
        (
            RegistrationError::TaskRunLimitConflict {
                task_name: "t".to_owned(),
                stored_limit_id: None,
                stored_scope: None,
                declared_limit_id: Some(1),
                declared_scope: None,
            },
            DeployCode::TaskRunLimitConflict,
        ),
        (
            RegistrationError::WorkflowFormConflict {
                workflow_name: "w".to_owned(),
                stored: crate::broker::registries::WorkflowForm::Graph,
                declared: crate::broker::registries::WorkflowForm::DurableFunction,
            },
            DeployCode::WorkflowFormConflict,
        ),
        (
            RegistrationError::VersionDefinitionConflict {
                workflow_name: "w".to_owned(),
                version: 1,
                field: "kind",
                detail: "differs".to_owned(),
            },
            DeployCode::VersionDefinitionConflict,
        ),
        (
            RegistrationError::ScheduleNameOwnedByData {
                name: "s".to_owned(),
            },
            DeployCode::ScheduleNameOwnedByData,
        ),
    ];
    for (error, expected) in conflicts {
        assert_eq!(deploy_code_of(registry(error)), expected);
    }
}

#[test]
fn each_registry_refusal_of_the_declarations_has_its_own_deploy_code() {
    let task = || "t".to_owned();
    let cases = [
        (
            RegistrationError::SegmentLimitOnGraphVersion {
                workflow_name: "w".to_owned(),
                version: 1,
            },
            DeployCode::SegmentLimitOnGraphVersion,
        ),
        (
            RegistrationError::SegmentLimitMissing {
                workflow_name: "w".to_owned(),
                version: 1,
            },
            DeployCode::SegmentLimitMissing,
        ),
        (
            RegistrationError::HostNameInvalid {
                bytes: 0,
                maximum: 255,
            },
            DeployCode::WorkerHostNameInvalid,
        ),
        (
            RegistrationError::RegistryIdRangeExhausted {
                table: "horsies_task_names".to_owned(),
                column: "task_name_id".to_owned(),
                next: 40_000,
            },
            DeployCode::RegistryIdRangeExhausted,
        ),
        (
            RegistrationError::WorkflowListedTwice {
                workflow_name: "w".to_owned(),
            },
            DeployCode::WorkflowListedTwice,
        ),
        (
            RegistrationError::QueueNotRegistered {
                queue_name: "q".to_owned(),
            },
            DeployCode::QueueNotRegistered,
        ),
        (
            RegistrationError::QueuedTaskWithoutQueueName { task_name: task() },
            DeployCode::QueuedTaskWithoutQueueName,
        ),
        (
            RegistrationError::QueuedTaskWithoutExecutionMode { task_name: task() },
            DeployCode::QueuedTaskWithoutExecutionMode,
        ),
        (
            RegistrationError::DatabaseStepTaskWithQueueOrExecutionMode { task_name: task() },
            DeployCode::DatabaseStepTaskWithQueueOrExecutionMode,
        ),
        (
            RegistrationError::DatabaseStepTaskWithRunLimit { task_name: task() },
            DeployCode::DatabaseStepTaskWithRunLimit,
        ),
    ];
    for (error, expected) in cases {
        assert_eq!(deploy_code_of(registry(error)), expected);
    }
}

#[test]
fn each_registry_refusal_of_a_task_or_schedule_declaration_has_its_own_deploy_code() {
    let task = || "t".to_owned();
    let cases = [
        (
            RegistrationError::EndHookTargetNotQueuedTask { task_name: task() },
            DeployCode::EndHookTargetNotQueuedTask,
        ),
        (
            RegistrationError::ScheduleTargetNotQueuedTask {
                schedule_name: "s".to_owned(),
                task_name: task(),
            },
            DeployCode::ScheduleTargetNotQueuedTask,
        ),
        (
            RegistrationError::TaskScheduleRetentionClassNotOfTasks {
                schedule_name: "s".to_owned(),
            },
            DeployCode::TaskScheduleRetentionClassNotOfTasks,
        ),
        (
            RegistrationError::WorkflowScheduleRetentionClassNotOfWorkflows {
                schedule_name: "s".to_owned(),
            },
            DeployCode::WorkflowScheduleRetentionClassNotOfWorkflows,
        ),
        (
            RegistrationError::SchedulePriorityOutOfRange {
                schedule_name: "s".to_owned(),
                priority: 9_999,
            },
            DeployCode::SchedulePriorityOutOfRange,
        ),
        (
            RegistrationError::GraphVersionDeclaresObservedOrSentRuns {
                workflow_name: "w".to_owned(),
                version: 1,
            },
            DeployCode::GraphVersionDeclaresObservedOrSentRuns,
        ),
    ];
    for (error, expected) in cases {
        assert_eq!(deploy_code_of(registry(error)), expected);
    }
}

#[test]
fn a_registry_refusal_that_the_check_prevents_is_the_defect_of_a_setting_after_the_check() {
    let refused = [
        RegistrationError::InvalidDeclaration("a name is empty".to_owned()),
        RegistrationError::RunLimitBindingScopeConflict {
            owner: "task `t`".to_owned(),
            limit_name: "l".to_owned(),
            limit_scope: crate::broker::registries::RunLimitScope::WholeLimit,
            binding_scope: crate::broker::registries::RunLimitScope::CreatingRun,
        },
    ];
    for error in refused {
        assert_eq!(
            defect_cause_of(registry(error)),
            DefectCause::ContractBroken {
                what: ContractDefect::WorkerSettingsRefusedAfterCheck
            }
        );
    }
}

#[test]
fn a_registry_failure_that_no_deployment_causes_is_a_defect_with_its_own_cause() {
    let takeover = registry(RegistrationError::WorkerNotLive { worker_id: 1 });
    assert_eq!(
        defect_cause_of(takeover),
        DefectCause::ContractBroken {
            what: ContractDefect::TakeoverRefusedAtRegistration
        }
    );
    let invariant = registry(RegistrationError::InvariantBroken(
        crate::broker::registries::RegistryInvariant::PermitPoolWithoutQueue,
    ));
    assert_eq!(
        defect_cause_of(invariant),
        DefectCause::ContractBroken {
            what: ContractDefect::RegistryInvariantBroken
        }
    );
    let stored = registry(RegistrationError::StoredCodeUnexpected {
        column: "task kind",
        code: 9,
    });
    assert_eq!(
        defect_cause_of(stored),
        DefectCause::StoredValueCorrupt {
            what: StoredWhat::RegistryCode
        }
    );
}

#[test]
fn a_statement_of_the_registration_goes_through_the_database_failure_rule() {
    let lost = registry(RegistrationError::Statement(
        crate::db::StatementFailure::NotSent {
            statement: "registry transaction",
            cause: crate::db::NotSentCause::ConnectionClosed,
        },
    ));
    assert_eq!(
        kind_of(lost),
        RefusalKind::Transient(TransientCode::DatabaseConnectionLost)
    );
}

#[test]
fn each_cause_of_the_served_queues_has_its_own_deploy_code_and_a_repeat_is_a_check_defect() {
    let cases = [
        (Served::NoQueue, DeployCode::WorkerServesNoQueue),
        (
            Served::NameEmpty { position: 0 },
            DeployCode::ServedQueueNameEmpty,
        ),
        (
            Served::NameTooLong {
                position: 1,
                bytes: 300,
            },
            DeployCode::ServedQueueNameTooLong,
        ),
        (
            Served::CapOfZero {
                queue: "q".to_owned(),
            },
            DeployCode::ServedQueueCapOfZero,
        ),
    ];
    for (cause, expected) in cases {
        assert_eq!(
            deploy_code_of(WorkerStartRefused::ServedQueues(cause)),
            expected
        );
    }
    let repeated = WorkerStartRefused::ServedQueues(Served::NameRepeated {
        position: 1,
        name: "q".to_owned(),
    });
    assert_eq!(
        defect_cause_of(repeated),
        DefectCause::ContractBroken {
            what: ContractDefect::WorkerSettingsRefusedAfterCheck
        }
    );
}

#[test]
fn a_scheduler_setting_outside_its_bounds_is_a_defect_because_the_manifest_bounds_it() {
    let refused =
        WorkerStartRefused::Scheduler(SchedulerConfigError::CheckIntervalOutOfRange { seconds: 0 });
    assert_eq!(
        defect_cause_of(refused),
        DefectCause::ContractBroken {
            what: ContractDefect::WorkerSettingsRefusedAfterCheck
        }
    );
}

#[test]
fn each_cause_of_a_refused_placement_has_its_own_deploy_code() {
    let cases = [
        (
            PlacementRefused::NotLinux { platform: "macos" },
            DeployCode::WorkerPlacementNotOnLinux,
        ),
        (
            PlacementRefused::AllowedUnreadable {
                cause: "no affinity".to_owned(),
            },
            DeployCode::WorkerAllowedCpusUnreadable,
        ),
        (
            PlacementRefused::TooFewCores(crate::worker::executor::placement::TooFewCores {
                allowed: crate::worker::executor::placement::CpuIds::new(
                    std::collections::BTreeSet::from([0]),
                )
                .expect("cpu 0 is in bounds"),
                cores: 1,
            }),
            DeployCode::WorkerTooFewCoresForOwnCore,
        ),
        (
            PlacementRefused::TopologyUnreadable(
                crate::worker::executor::placement::TopologyUnreadable {
                    cpu: 0,
                    cause: "no sysfs".to_owned(),
                },
            ),
            DeployCode::WorkerCpuTopologyUnreadable,
        ),
    ];
    for (cause, expected) in cases {
        assert_eq!(
            deploy_code_of(WorkerStartRefused::Placement(cause)),
            expected
        );
    }
}

#[test]
fn each_cause_of_a_failed_children_start_has_its_own_deploy_code() {
    let cases = [
        (
            ChildrenStartFailed::WorkerNotPlaced(WorkerNotPlaced::ThreadsUnlisted {
                dir: "/proc/self/task".to_owned(),
                cause: "denied".to_owned(),
            }),
            DeployCode::WorkerThreadsUnlisted,
        ),
        (
            ChildrenStartFailed::WorkerNotPlaced(WorkerNotPlaced::TooManyThreads),
            DeployCode::WorkerThreadsAboveMaximum,
        ),
        (
            ChildrenStartFailed::WorkerNotPlaced(WorkerNotPlaced::ThreadRefused {
                thread_id: 7,
                cause: "denied".to_owned(),
            }),
            DeployCode::WorkerThreadCpusRefused,
        ),
        (
            ChildrenStartFailed::Pool(PoolFailure::ChildHookFailed),
            DeployCode::ChildStartHookFailed,
        ),
    ];
    for (cause, expected) in cases {
        assert_eq!(
            deploy_code_of(WorkerStartRefused::ChildrenStart(cause)),
            expected
        );
    }
}

#[test]
fn a_child_slot_that_used_its_boot_attempts_or_met_defects_again_has_its_own_deploy_code() {
    use crate::worker::executor::supervisor::{BootFailure, BootFailureCause};
    let failure = || BootFailure::new(BootFailureCause::AppLoadFailed, "no module `app`");
    let exhausted = ChildrenStartFailed::Pool(PoolFailure::BootAttemptsExhausted {
        attempts: 3,
        last: failure(),
    });
    assert_eq!(
        deploy_code_of(WorkerStartRefused::ChildrenStart(exhausted)),
        DeployCode::ChildBootAttemptsExhausted
    );
    let repeated = ChildrenStartFailed::Pool(PoolFailure::SlotDefectsRepeated {
        slot: 0,
        detail: failure().detail,
    });
    assert_eq!(
        deploy_code_of(WorkerStartRefused::ChildrenStart(repeated)),
        DeployCode::ChildSlotDefectsRepeated
    );
}

#[test]
fn a_child_baseline_over_its_memory_limit_has_its_own_deploy_code() {
    let over = ChildrenStartFailed::BaselineOverLimit(
        crate::worker::executor::slots::start::BaselineOverLimit {
            class: crate::worker::executor::slots::dispatch::ExecutionClass::Isolated,
            baseline_mb: 900.0,
            limit_mb: NonZeroU64::new(512).expect("a limit"),
        },
    );
    assert_eq!(
        deploy_code_of(WorkerStartRefused::ChildrenStart(over)),
        DeployCode::ChildBaselineOverLimit
    );
}

#[test]
fn a_session_url_that_keeps_no_session_state_has_its_own_deploy_code() {
    use crate::broker::process_listener::SessionCheckFailure;
    use crate::db::MaskedUrl;
    let refused = ProcessConnectError::SessionCheck(SessionCheckFailure::NotCapable {
        session_url: MaskedUrl::for_tests("postgresql://u:***@h/db"),
        waited: Duration::from_secs(5),
    });
    let refused = WorkerStartRefused::DatabaseStart(DatabaseStartFailed::NotRetryable {
        attempt: NonZeroU64::MIN,
        cause: refused,
    });
    assert_eq!(
        deploy_code_of(refused),
        DeployCode::SessionUrlKeepsNoSessionState
    );
}

fn kind_of_error(error: impl RefusalOf) -> RefusalKind {
    match error.failure(&serve_site()) {
        Failure::Refused { kind, .. } => kind,
        Failure::Defect(defect) => panic!("a refusal was expected, not {defect:?}"),
    }
}

#[test]
fn an_app_relay_whose_listen_never_got_its_notify_has_its_own_deploy_code() {
    use crate::db::MaskedUrl;
    use crate::worker::relay::AppOutboxRelayRefusal;
    let not_delivered = AppOutboxRelayRefusal::ListenNotDelivered {
        listen_url: MaskedUrl::for_tests("postgresql://u:***@h/app"),
        waited: Duration::from_secs(5),
    };
    assert_eq!(
        kind_of_error(not_delivered),
        RefusalKind::Deploy(DeployCode::AppDatabaseRelayListenNotDelivered)
    );
}

fn subscription_refused(cause: crate::db::SubscribeError) -> impl RefusalOf {
    use crate::broker::process_listener::{ChannelSubscriptionRefused, ListenError};
    ChannelSubscriptionRefused {
        channel: crate::db::ChannelName::parse("horsies_test").expect("a channel name"),
        cause: ListenError::Subscribe(cause),
    }
}

#[test]
fn a_listener_that_holds_its_most_subscriptions_has_its_own_deploy_code() {
    let refused =
        subscription_refused(crate::db::SubscribeError::SubscriptionLimit { limit: 4_096 });
    assert_eq!(
        kind_of_error(refused),
        RefusalKind::Deploy(DeployCode::ListenerSubscriptionLimitReached)
    );
}

#[test]
fn a_listener_that_stopped_or_timed_out_is_a_transient_error() {
    let stopped = subscription_refused(crate::db::SubscribeError::ListenerStopped);
    assert_eq!(
        kind_of_error(stopped),
        RefusalKind::Transient(TransientCode::DatabaseConnectionLost)
    );
    let timed_out = subscription_refused(crate::db::SubscribeError::TimedOut {
        bound: Duration::from_secs(5),
    });
    assert_eq!(
        kind_of_error(timed_out),
        RefusalKind::Transient(TransientCode::DatabaseStatementTimedOut)
    );
}

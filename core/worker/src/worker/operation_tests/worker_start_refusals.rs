//! Tests of the answers of `serve` for a refused worker start: one case for
//! each class of the v9 answer, and one for each kind of defect.

use std::num::NonZeroU64;
use std::time::Duration;

use crate::worker::backoff::DatabaseStartFailed;
use crate::worker::config::ServedQueuesRefused as Served;
use crate::worker::executor::placement::{PlacementRefused, WorkerNotPlaced};
use crate::worker::executor::slots::board::PoolFailure;
use crate::worker::executor::slots::start::{
    BaselineOverLimit, ChildrenServeFailed, ChildrenStartFailed,
};
use crate::worker::executor::supervisor::boot::BootFailureDetail;
use crate::worker::from_manifest::{RegistrationRefused, WorkerStartRefused};
use crate::worker::scheduler::service::SchedulerConfigError;
use perennial_core_model::catalog::{DeployCode, TransientCode};
use perennial_core_model::check_words::problem_code::CheckProblemCode;
use perennial_core_model::core::config::worker_profile::ProfileSelectionRefused;
use perennial_core_model::refusal::{
    ContractDefect, DefectCause, DefectCauseCode, RefusalKind, StoredWhat,
};
use perennial_core_operations::client_calls::refusal_of::{Failure, RefusalOf};
use perennial_core_operations::operations::{CallName, CallSite, LostReplyRepair, StatementAccess};
use perennial_core_store::broker::connect::ProcessConnectError;
use perennial_core_store::broker::registries::RegistrationError;

fn serve_site() -> CallSite {
    CallSite {
        call: CallName::Serve,
        access: StatementAccess::Writes,
        lost_reply: LostReplyRepair::ReadOnly,
    }
}

/// The failure of the children after a start hook of a child failed.
fn hook_failed() -> PoolFailure {
    PoolFailure::ChildHookFailed {
        detail: BootFailureDetail::cut("it panicked: no cache"),
    }
}

fn kind_of(refused: WorkerStartRefused) -> RefusalKind {
    match refused.failure(&serve_site()) {
        Failure::Refused { kind, .. } => kind,
        Failure::Defect(defect) => panic!("a refusal was expected, not {defect:?}"),
    }
}

/// The cause that the step of the start gives, before the answer of `serve`
/// puts the text of the refusal in it.
fn defect_cause_of(refused: WorkerStartRefused) -> DefectCause {
    cause_in(crate::worker::start_refusals::start_failure(
        refused,
        &serve_site(),
    ))
}

fn cause_in(failure: Failure) -> DefectCause {
    match failure {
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
fn a_separate_app_database_that_is_the_perennial_database_is_a_deploy_error_with_its_own_code() {
    let refused = WorkerStartRefused::SeparateAppDatabaseIsEngineDatabase {
        database: perennial_core_model::core::config::app_databases::AppDatabaseName::parse(
            "orders",
        )
        .expect("a name"),
        installation_id: perennial_core_store::broker::installation::InstallationId::from_uuid(
            uuid::Uuid::nil(),
        ),
    };
    assert_eq!(
        deploy_code_of(refused),
        DeployCode::AppDatabaseIsEngineDatabase
    );
}

#[test]
fn an_outbox_of_another_installation_is_a_deploy_error_with_its_own_code() {
    let refused = WorkerStartRefused::AppOutboxOfAnotherInstallation {
        database: perennial_core_model::core::config::app_databases::AppDatabaseName::parse(
            "orders",
        )
        .expect("a name"),
        detail: "the outbox belongs to another installation".to_owned(),
    };
    assert_eq!(
        deploy_code_of(refused),
        DeployCode::AppDatabaseOutboxOfAnotherInstallation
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

/// The defect that `serve` raises names what refused the start. A cause of the
/// database keeps its own name.
#[test]
fn the_defect_of_a_refused_start_has_the_text_of_the_refusal() {
    let refused = WorkerStartRefused::BeatThreads(std::io::Error::other("no more threads"));
    let cause = cause_in(refused.failure(&serve_site()));
    assert_eq!(cause.code(), DefectCauseCode::WorkerStartRefused);
    let text = cause.text();
    assert!(text.starts_with("the worker did not start: "), "{text}");
    assert!(text.contains("no more threads"), "{text}");
    let corrupt = registry(RegistrationError::StoredCodeUnexpected {
        column: "task kind",
        code: 9,
    });
    assert_eq!(
        cause_in(corrupt.failure(&serve_site())),
        DefectCause::StoredValueCorrupt {
            what: StoredWhat::RegistryCode
        }
    );
}

#[test]
fn the_text_of_a_refused_start_is_logged_when_its_answer_is_a_defect_and_only_then() {
    let capture = perennial_core_store::test_support::LogCapture::new();
    let _guard = capture.set_default();
    let cases = [
        (
            registry(RegistrationError::InvalidDeclaration(
                "schedule `s` invalid pattern".to_owned(),
            )),
            "schedule `s` invalid pattern",
        ),
        (
            WorkerStartRefused::Scheduler(SchedulerConfigError::CheckIntervalOutOfRange {
                seconds: 0,
            }),
            "check_interval_seconds must be within",
        ),
        (
            WorkerStartRefused::BeatThreads(std::io::Error::other("no more threads")),
            "no more threads",
        ),
    ];
    let expected: Vec<&str> = cases.iter().map(|(_, text)| *text).collect();
    for (refused, _) in cases {
        let _defect = cause_in(refused.failure(&serve_site()));
    }
    let _code = deploy_code_of(registry(RegistrationError::HostNameInvalid {
        bytes: 0,
        maximum: 255,
    }));
    let records = capture.events();
    assert_eq!(records.len(), expected.len(), "{records:?}");
    for (record, text) in records.iter().zip(expected) {
        assert_eq!(record.level, tracing::Level::ERROR);
        let cause = record.field("cause").expect("the record has the cause");
        assert!(cause.contains(text), "{cause}");
    }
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
            RegistrationError::RunLimitWaitCycle {
                cycle: "l1 -> l2; l2 -> l1".to_owned(),
            },
            DeployCode::RunLimitWaitCycleWithAnotherBuild,
        ),
        (
            RegistrationError::WorkflowFormConflict {
                workflow_name: "w".to_owned(),
                stored: perennial_core_model::core::declarations::WorkflowForm::Graph,
                declared: perennial_core_model::core::declarations::WorkflowForm::DurableFunction,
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
        (
            RegistrationError::ScheduleNameOwnedByOtherSet {
                name: "s".to_owned(),
                declared_set: "a".to_owned(),
                owner_set: "b".to_owned(),
            },
            DeployCode::ScheduleNameOwnedByOtherSet,
        ),
    ];
    for (error, expected) in conflicts {
        assert_eq!(deploy_code_of(registry(error)), expected);
    }
}

#[test]
fn each_registry_refusal_of_the_declarations_has_its_own_deploy_code() {
    let cases = [
        (
            RegistrationError::HostNameInvalid {
                bytes: 0,
                maximum: 255,
            },
            DeployCode::WorkerHostNameInvalid,
        ),
        (
            RegistrationError::RegistryIdRangeExhausted {
                table: "perennial_task_names".to_owned(),
                column: "task_name_id".to_owned(),
                next: 40_000,
            },
            DeployCode::RegistryIdRangeExhausted,
        ),
        (
            RegistrationError::ScheduleInputOverLimit {
                name: "s".to_owned(),
                actual_bytes: 1_025,
                limit_bytes: 1_024,
            },
            DeployCode::ValueOverRegisteredLimit,
        ),
        (
            RegistrationError::QueueNotRegistered {
                queue_name: "q".to_owned(),
            },
            DeployCode::QueueNotRegistered,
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
        RegistrationError::RefusedByCheckRule {
            rule: CheckProblemCode::EndHookTargetNotQueuedTask,
            detail: "hook target task `t` must be a queued task".to_owned(),
        },
        RegistrationError::RefusedByCheckRule {
            rule: CheckProblemCode::WorkflowNameRepeated,
            detail: "workflow `w` is declared twice".to_owned(),
        },
        RegistrationError::RefusedByCheckRule {
            rule: CheckProblemCode::WorkflowFormMismatch,
            detail: "workflow `w` is a graph and its version is a durable function".to_owned(),
        },
        RegistrationError::RefusedByCheckRule {
            rule: CheckProblemCode::ScheduleTargetNotQueuedTask,
            detail: "schedule `s` targets a database step task".to_owned(),
        },
        RegistrationError::RefusedByCheckRule {
            rule: CheckProblemCode::ValueOutOfBound,
            detail: "schedule `s` priority 9999 is outside 1..=100".to_owned(),
        },
        RegistrationError::RunLimitBindingScopeConflict {
            owner: "task `t`".to_owned(),
            limit_name: "l".to_owned(),
            limit_scope: perennial_core_model::core::declarations::RunLimitScope::WholeLimit,
            binding_scope: perennial_core_model::core::declarations::RunLimitScope::CreatingRun,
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
        perennial_core_store::broker::registries::RegistryInvariant::PermitPoolWithoutQueue,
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
        perennial_core_db::db::StatementFailure::NotSent {
            statement: "registry transaction",
            cause: perennial_core_db::db::NotSentCause::ConnectionClosed,
        },
    ));
    assert_eq!(
        kind_of(lost),
        RefusalKind::Transient(TransientCode::DatabaseConnectionClosed)
    );
}

/// A statement of the registration that the server refuses with a SQLSTATE that does not clear (`42501`, permission
/// denied) is the deploy refusal of that code, as every failed statement of the core is: the worker ends with 3, and
/// no retry of its start sends it again.
#[tokio::test]
async fn a_statement_of_the_registration_that_does_not_clear_is_the_deploy_refusal_of_its_sqlstate()
{
    use perennial_core_db::db::{RefusalCause, StatementFailure};
    let server =
        perennial_core_db::db_test_support::errors::raised_server_error("42501", "refused").await;
    let refused = registry(RegistrationError::Statement(
        StatementFailure::StatementRefused {
            statement: "registry transaction",
            cause: RefusalCause::Server(Box::new(server)),
        },
    ));
    assert_eq!(
        kind_of(refused),
        RefusalKind::Deploy(DeployCode::DatabasePermissionDenied)
    );
}

#[test]
fn each_cause_of_the_served_queues_is_a_check_defect() {
    let causes = [
        Served::NoQueue,
        Served::NameEmpty { position: 0 },
        Served::NameTooLong {
            position: 1,
            bytes: 300,
        },
        Served::NameRepeated {
            position: 1,
            name: "q".to_owned(),
        },
        Served::CapOfZero {
            queue: "q".to_owned(),
        },
    ];
    for cause in causes {
        assert_eq!(
            defect_cause_of(WorkerStartRefused::ServedQueues(cause)),
            DefectCause::ContractBroken {
                what: ContractDefect::WorkerSettingsRefusedAfterCheck
            }
        );
    }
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
            ChildrenStartFailed::Pool(hook_failed()),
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

/// The refusal of a worker whose children cannot share the app names the cause.
#[test]
fn an_app_that_the_children_cannot_share_is_its_own_deploy_code_with_its_cause() {
    let refused = WorkerStartRefused::PreloadOfTheApp {
        reason: "the import started a thread".to_owned(),
    };
    match refused.failure(&serve_site()) {
        Failure::Refused { kind, detail, .. } => {
            assert_eq!(kind, RefusalKind::Deploy(DeployCode::AppPreloadRefused));
            assert!(
                detail.as_str().contains("the import started a thread"),
                "{}",
                detail.as_str()
            );
        }
        Failure::Defect(defect) => panic!("a refusal was expected, not {defect:?}"),
    }
}

/// The refusal of a worker whose start hook failed names the cause of the
/// hook, so the reader needs no log of the child.
#[test]
fn the_refusal_of_a_failed_start_hook_names_the_cause_of_the_hook() {
    let refused = WorkerStartRefused::ChildrenStart(ChildrenStartFailed::Pool(hook_failed()));
    match refused.failure(&serve_site()) {
        Failure::Refused { detail, .. } => assert_eq!(
            detail.as_str(),
            "the child_process_start hook failed: it panicked: no cache"
        ),
        Failure::Defect(defect) => panic!("a refusal was expected, not {defect:?}"),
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
        defect_cause_of(WorkerStartRefused::ChildrenStart(repeated)),
        DefectCause::ContractBroken {
            what: ContractDefect::WorkerServiceLoopDied
        },
        "a fault of the engine is no deployment problem"
    );
}

#[test]
fn a_child_baseline_over_its_memory_limit_has_its_own_deploy_code() {
    let over = ChildrenStartFailed::BaselineOverLimit(
        crate::worker::executor::slots::start::BaselineOverLimit {
            class: perennial_core_model::core::task::execution::ExecutionMode::Isolated,
            baseline_bytes: 900 * 1_048_576,
            limit_bytes: NonZeroU64::new(512 * 1_048_576).expect("a limit"),
        },
    );
    assert_eq!(
        deploy_code_of(WorkerStartRefused::ChildrenStart(over)),
        DeployCode::ChildBaselineOverLimit
    );
}

/// The children of a serving worker that cannot serve on answer the code
/// that the same cause has at a start.
#[test]
fn a_failure_of_the_children_while_the_worker_serves_has_the_deploy_code_of_its_cause() {
    use crate::worker::executor::supervisor::{BootFailure, BootFailureCause};
    let last = BootFailure::new(BootFailureCause::AppLoadFailed, "no module `app`");
    let cases = [
        (
            ChildrenServeFailed::Pool(hook_failed()),
            DeployCode::ChildStartHookFailed,
        ),
        (
            ChildrenServeFailed::Pool(PoolFailure::BootAttemptsExhausted { attempts: 3, last }),
            DeployCode::ChildBootAttemptsExhausted,
        ),
        (
            ChildrenServeFailed::BaselineOverLimit(BaselineOverLimit {
                class: perennial_core_model::core::task::execution::ExecutionMode::SharedAsync,
                baseline_bytes: 900 * 1_048_576,
                limit_bytes: NonZeroU64::new(512 * 1_048_576).expect("a limit"),
            }),
            DeployCode::ChildBaselineOverLimit,
        ),
    ];
    for (cause, expected) in cases {
        match cause.failure(&serve_site()) {
            Failure::Refused { kind, .. } => assert_eq!(kind, RefusalKind::Deploy(expected)),
            Failure::Defect(defect) => panic!("a refusal was expected, not {defect:?}"),
        }
    }
}

/// A slot task that panicked is a defect of Perennial, as a service loop that
/// died: no deploy code names it.
#[test]
fn a_panic_of_a_slot_task_is_a_defect_of_the_worker() {
    use crate::worker::executor::supervisor::{BootFailure, BootFailureCause};
    let panicked = ChildrenServeFailed::Pool(PoolFailure::SlotTaskPanicked {
        slot: 1,
        detail: BootFailure::new(BootFailureCause::SpawnFailed, "the slot is broken").detail,
    });
    match panicked.failure(&serve_site()) {
        Failure::Defect(defect) => assert_eq!(
            defect.cause,
            DefectCause::ContractBroken {
                what: ContractDefect::WorkerServiceLoopDied
            }
        ),
        Failure::Refused { kind, .. } => panic!("a defect was expected, not {kind:?}"),
    }
}

#[test]
fn a_session_url_that_keeps_no_session_state_has_its_own_deploy_code() {
    use perennial_core_db::db::MaskedUrl;
    use perennial_core_store::broker::process_listener::SessionCheckFailure;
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
    use crate::worker::relay::AppOutboxRelayRefusal;
    use perennial_core_db::db::MaskedUrl;
    let not_delivered = AppOutboxRelayRefusal::ListenNotDelivered {
        listen_url: MaskedUrl::for_tests("postgresql://u:***@h/app"),
        waited: Duration::from_secs(5),
    };
    assert_eq!(
        kind_of_error(not_delivered),
        RefusalKind::Deploy(DeployCode::AppDatabaseRelayListenNotDelivered)
    );
}

fn subscription_refused(cause: perennial_core_db::db::SubscribeError) -> impl RefusalOf {
    use perennial_core_store::broker::process_listener::{ChannelSubscriptionRefused, ListenError};
    ChannelSubscriptionRefused {
        channel: perennial_core_db::db::ChannelName::parse("perennial_test")
            .expect("a channel name"),
        cause: ListenError::Subscribe(cause),
    }
}

#[test]
fn a_listener_that_holds_its_most_subscriptions_has_its_own_deploy_code() {
    let refused = subscription_refused(perennial_core_db::db::SubscribeError::SubscriptionLimit {
        limit: 4_096,
    });
    assert_eq!(
        kind_of_error(refused),
        RefusalKind::Deploy(DeployCode::ListenerSubscriptionLimitReached)
    );
}

#[test]
fn a_listener_that_stopped_or_timed_out_is_a_transient_error() {
    let stopped = subscription_refused(perennial_core_db::db::SubscribeError::ListenerStopped);
    assert_eq!(
        kind_of_error(stopped),
        RefusalKind::Transient(TransientCode::DatabaseConnectionLost)
    );
    let timed_out = subscription_refused(perennial_core_db::db::SubscribeError::TimedOut {
        bound: Duration::from_secs(5),
    });
    assert_eq!(
        kind_of_error(timed_out),
        RefusalKind::Transient(TransientCode::DatabaseStatementTimedOut)
    );
}

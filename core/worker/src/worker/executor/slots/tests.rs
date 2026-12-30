//! Tests of the slots: routes, budgets, the writes of each end, the answer
//! of each task, and isolated slots driven by scripted children.

use std::num::NonZeroUsize;
use std::time::Duration;

use chrono::{TimeZone, Utc};
use uuid::Uuid;

use super::pool::Answer;
use super::scripted::{drop_bytes, exit_at_stop, take_init, ScriptCount, Shown};
use super::*;
use crate::worker::cancel_router::LiveDispatches;
use crate::worker::executor::placement::ChildCpus;
use crate::worker::executor::protocol::{
    encode_child_frame, encode_parent_frame, BodyEnd, CancelGraceMicros, ChildFrame, ChildKind,
    ChildLogLevel, ChildPool, ChildProgram, FailureDetail, InitFrame, IsolatedChild, IsolatedWork,
    NoLeftWork, ParentFrame, PoolMaxSize, PoolMinSize, ProcessId, ReadyFrame, ReportedResult,
    ResultFrame, RunEnd, RunFrame, SharedWork, StoredOptionsRefusal, TaskInputText,
    TaskTimeoutMicros,
};
use crate::worker::executor::supervisor::{Spawner, CHILD_KILL_WAIT};
use perennial_core_durable::host::running_body::wake_up_report::ChildAfterFrame;
use perennial_core_model::core::child_command::ChildCommand;
use perennial_core_model::core::reported_work::RssReading;
use perennial_core_model::core::task::retry::{read_stored_options, StoredOptions};

const TASK: &str = "0190f5a2-7b1c-7d3e-8f00-0000000000aa";

fn options(text: &str) -> StoredOptions {
    read_stored_options(Some(text))
}

fn task(execution: ExecutionMode, stored: &str) -> ClaimedTask {
    ClaimedTask {
        task_id: Uuid::parse_str(TASK).unwrap(),
        tree_root: perennial_core_model::core::value_codec::CodecRoot::task_run(
            Uuid::parse_str(TASK).unwrap(),
        ),
        key: perennial_core_store::broker::terminalization::RunKey::NotRead,
        operation_chain_root: Uuid::parse_str(TASK).unwrap(),
        lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
        task_name: "app.tasks.work".to_owned(),
        queue_name: "default".to_owned(),
        claimed_at: Utc.with_ymd_and_hms(2026, 11, 16, 9, 30, 0).unwrap(),
        claim_generation: 1,
        begun_at: chrono::DateTime::<Utc>::UNIX_EPOCH,
        retention_class_id: 1,
        origin: 1,
        execution,
        workflow: RunWorkflow::NotInWorkflow,
        retry: RetryFacts {
            retry_count: 0,
            max_retries: 2,
        },
        options: options(stored),
        trace: perennial_core_model::events::RunTrace::NoCarrier,
        trace_id: perennial_core_model::core::trace_carrier::StoredTraceId::NoTraceId,
    }
}

mod deadline_tests;
mod settle_tests;

const RETRY_ON_TIMEOUT: &str = r#"{"timeout_micros": 1000000, "retry_policy": {"max_retries": 2,
    "intervals_micros": [5000000, 5000000], "backoff_strategy": "fixed", "jitter_percent": 0,
    "max_delay_micros": null, "retry_for": ["TASK_TIMEOUT"]}}"#;

// ---------------------------------------------------------------------------
// Claim plan and routes
// ---------------------------------------------------------------------------

#[test]
fn a_worker_with_only_isolated_children_claims_every_class_into_isolated() {
    let plan = ClaimPlan::for_children(4, 0, 0);
    for class in ExecutionMode::ALL {
        assert_eq!(
            plan.route(class),
            ClaimRoute::ServedBy(ExecutionMode::Isolated)
        );
    }
    assert_eq!(plan.budgets(), vec![ExecutionMode::Isolated]);
    assert_eq!(
        plan.served_by(ExecutionMode::Isolated),
        ExecutionMode::ALL.to_vec()
    );
}

#[test]
fn a_shared_class_with_children_of_its_own_keeps_its_budget() {
    let plan = ClaimPlan::for_children(2, 1, 0);
    assert_eq!(
        plan.route(ExecutionMode::SharedAsync),
        ClaimRoute::ServedBy(ExecutionMode::SharedAsync)
    );
    assert_eq!(
        plan.route(ExecutionMode::SharedThread),
        ClaimRoute::ServedBy(ExecutionMode::Isolated)
    );
}

#[test]
fn a_worker_without_isolated_children_serves_no_other_class() {
    let plan = ClaimPlan::for_children(0, 1, 0);
    assert_eq!(plan.route(ExecutionMode::Isolated), ClaimRoute::NotServed);
    assert_eq!(
        plan.route(ExecutionMode::SharedThread),
        ClaimRoute::NotServed
    );
    assert_eq!(
        dispatch_route(
            ExecutionMode::SharedThread,
            plan,
            &options(r#"{"timeout_micros": 2000000}"#)
        ),
        Err(UnservedClass {
            class: ExecutionMode::SharedThread
        })
    );
}

#[test]
fn an_isolated_row_runs_with_its_stored_deadline_or_none() {
    let plan = ClaimPlan::for_children(1, 0, 0);
    assert_eq!(
        dispatch_route(
            ExecutionMode::Isolated,
            plan,
            &options(r#"{"timeout_micros": 2000000}"#)
        ),
        Ok(DispatchRoute::Isolated {
            work: IsolatedWork::Run {
                cancel_grace_micros: CancelGraceMicros::new(
                    perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                )
                .unwrap(),
            },
            deadline: IsolatedDeadline::After(TaskTimeoutMicros::new(2_000_000).unwrap()),
            cancel_stop: IsolatedCancelStop::CooperativeOnly,
        })
    );
    assert_eq!(
        dispatch_route(ExecutionMode::Isolated, plan, &options("{}")),
        Ok(DispatchRoute::Isolated {
            work: IsolatedWork::Run {
                cancel_grace_micros: CancelGraceMicros::new(
                    perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                )
                .unwrap(),
            },
            deadline: IsolatedDeadline::NoDeadline,
            cancel_stop: IsolatedCancelStop::CooperativeOnly,
        })
    );
    assert!(matches!(
        dispatch_route(ExecutionMode::Isolated, plan, &options("{")),
        Ok(DispatchRoute::Isolated {
            work: IsolatedWork::Refusal(StoredOptionsRefusal::OptionsUnreadable(_)),
            deadline: IsolatedDeadline::NoDeadline,
            cancel_stop: IsolatedCancelStop::CooperativeOnly,
        })
    ));
    assert!(matches!(
        dispatch_route(
            ExecutionMode::Isolated,
            plan,
            &options(r#"{"timeout_micros": 5000}"#)
        ),
        Ok(DispatchRoute::Isolated {
            work: IsolatedWork::Refusal(StoredOptionsRefusal::TimeoutValueInvalid(_)),
            ..
        })
    ));
}

#[test]
fn a_shared_async_row_needs_a_timeout_and_a_cancel_grace() {
    let plan = ClaimPlan::for_children(1, 1, 0);
    assert_eq!(
        dispatch_route(
            ExecutionMode::SharedAsync,
            plan,
            &options(r#"{"timeout_micros": 3000000, "cancel_grace_micros": 500000}"#)
        ),
        Ok(DispatchRoute::SharedAsync(SharedWork::AsyncTask {
            timeout_micros: TaskTimeoutMicros::new(3_000_000).unwrap(),
            cancel_grace_micros: CancelGraceMicros::new(500_000).unwrap(),
        }))
    );
    match dispatch_route(
        ExecutionMode::SharedAsync,
        plan,
        &options(r#"{"timeout_micros": 3000000}"#),
    ) {
        Ok(DispatchRoute::SharedAsync(SharedWork::Refusal(
            StoredOptionsRefusal::CancelGraceInvalid(reason),
        ))) => assert_eq!(
            reason.as_str(),
            "stored cancel_grace_micros is absent for execution SHARED_ASYNC"
        ),
        other => panic!("expected a grace refusal, got {other:?}"),
    }
    match dispatch_route(ExecutionMode::SharedAsync, plan, &options("{}")) {
        Ok(DispatchRoute::SharedAsync(SharedWork::Refusal(
            StoredOptionsRefusal::TimeoutValueInvalid(reason),
        ))) => assert_eq!(
            reason.as_str(),
            "stored timeout_micros is absent for execution SHARED_ASYNC"
        ),
        other => panic!("expected a timeout refusal, got {other:?}"),
    }
}

/// A shared row on the isolated budget gets the timeout or the refusal of
/// its seat work, so its outcome does not depend on the child kind.
#[test]
fn a_shared_row_on_the_isolated_budget_keeps_its_seat_rules() {
    let plan = ClaimPlan::for_children(1, 0, 0);
    assert_eq!(
        dispatch_route(
            ExecutionMode::SharedAsync,
            plan,
            &options(r#"{"timeout_micros": 3000000, "cancel_grace_micros": 500000}"#)
        ),
        Ok(DispatchRoute::Isolated {
            work: IsolatedWork::Run {
                cancel_grace_micros: CancelGraceMicros::new(500_000).unwrap(),
            },
            deadline: IsolatedDeadline::After(TaskTimeoutMicros::new(3_000_000).unwrap()),
            cancel_stop: IsolatedCancelStop::KillAfterGrace(
                CancelGraceMicros::new(500_000).unwrap()
            ),
        })
    );
    assert!(matches!(
        dispatch_route(ExecutionMode::SharedThread, plan, &options("{}")),
        Ok(DispatchRoute::Isolated {
            work: IsolatedWork::Refusal(StoredOptionsRefusal::TimeoutValueInvalid(_)),
            deadline: IsolatedDeadline::NoDeadline,
            cancel_stop: IsolatedCancelStop::CooperativeOnly,
        })
    ));
    assert_eq!(
        dispatch_route(
            ExecutionMode::SharedThread,
            plan,
            &options(r#"{"timeout_micros": 3000000}"#)
        ),
        Ok(DispatchRoute::Isolated {
            work: IsolatedWork::Run {
                cancel_grace_micros: CancelGraceMicros::new(
                    perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                )
                .unwrap(),
            },
            deadline: IsolatedDeadline::After(TaskTimeoutMicros::new(3_000_000).unwrap()),
            cancel_stop: IsolatedCancelStop::CooperativeOnly,
        })
    );
}

/// An `ISOLATED` row with a stored cancel grace is killed that long after
/// an operator cancel; with none it is cooperative only; a grace outside
/// its bounds refuses the run, after the timeout.
#[test]
fn an_isolated_row_takes_its_stored_cancel_grace_as_its_hard_stop() {
    let plan = ClaimPlan::for_children(1, 0, 0);
    assert_eq!(
        dispatch_route(
            ExecutionMode::Isolated,
            plan,
            &options(r#"{"timeout_micros": 2000000, "cancel_grace_micros": 750000}"#)
        ),
        Ok(DispatchRoute::Isolated {
            work: IsolatedWork::Run {
                cancel_grace_micros: CancelGraceMicros::new(750_000).unwrap(),
            },
            deadline: IsolatedDeadline::After(TaskTimeoutMicros::new(2_000_000).unwrap()),
            cancel_stop: IsolatedCancelStop::KillAfterGrace(
                CancelGraceMicros::new(750_000).unwrap()
            ),
        })
    );
    assert_eq!(
        dispatch_route(
            ExecutionMode::Isolated,
            plan,
            &options(r#"{"cancel_grace_micros": null}"#)
        ),
        Ok(DispatchRoute::Isolated {
            work: IsolatedWork::Run {
                cancel_grace_micros: CancelGraceMicros::new(
                    perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                )
                .unwrap(),
            },
            deadline: IsolatedDeadline::NoDeadline,
            cancel_stop: IsolatedCancelStop::CooperativeOnly,
        })
    );
    assert!(matches!(
        dispatch_route(
            ExecutionMode::Isolated,
            plan,
            &options(r#"{"cancel_grace_micros": 0}"#)
        ),
        Ok(DispatchRoute::Isolated {
            work: IsolatedWork::Refusal(StoredOptionsRefusal::CancelGraceInvalid(_)),
            deadline: IsolatedDeadline::NoDeadline,
            cancel_stop: IsolatedCancelStop::CooperativeOnly,
        })
    ));
    assert!(matches!(
        dispatch_route(
            ExecutionMode::Isolated,
            plan,
            &options(r#"{"timeout_micros": 5000, "cancel_grace_micros": 5000}"#)
        ),
        Ok(DispatchRoute::Isolated {
            work: IsolatedWork::Refusal(StoredOptionsRefusal::TimeoutValueInvalid(_)),
            ..
        })
    ));
}

// ---------------------------------------------------------------------------
// Budgets
// ---------------------------------------------------------------------------

#[test]
fn capacity_counts_what_can_serve() {
    assert_eq!(
        isolated_capacity(&[
            SlotService::Booting,
            SlotService::InService,
            SlotService::Retiring,
            SlotService::Down,
        ]),
        3
    );
    let shared = |service, seats| SharedSlotService {
        service,
        seats,
        draining: DrainingSeats::NoDrainingChild,
    };
    assert_eq!(
        shared_capacity(&[
            shared(SlotService::InService, 10),
            shared(SlotService::Booting, 10),
            shared(SlotService::Closing { runs: 3 }, 10),
            shared(SlotService::Down, 10),
        ]),
        23
    );
    let beside = |service, runs| SharedSlotService {
        service,
        seats: 10,
        draining: DrainingSeats::Draining { runs },
    };
    assert_eq!(
        shared_capacity(&[
            beside(SlotService::Booting, 2),
            beside(SlotService::InService, 1),
            beside(SlotService::Down, 3),
        ]),
        26,
        "a draining child counts its runs beside the seats of its slot's child"
    );
    let pool = PoolService {
        isolated: vec![SlotService::InService, SlotService::Down],
        shared_async: vec![shared(SlotService::InService, 50)],
        shared_thread: Vec::new(),
    };
    assert_eq!(
        pool.capacities(),
        vec![
            BudgetCapacity {
                budget: ExecutionMode::Isolated,
                in_service: 1
            },
            BudgetCapacity {
                budget: ExecutionMode::SharedAsync,
                in_service: 50
            },
        ]
    );
    assert_eq!(pool.total_capacity(), 51);
}

// ---------------------------------------------------------------------------
// The budgets and routes of a claim pass
// ---------------------------------------------------------------------------

fn claim_classes_of(
    budgets: &[(ExecutionMode, u32)],
    routes: &[(ExecutionMode, ExecutionMode)],
) -> ClaimClasses {
    ClaimClasses::new(
        budgets.iter().copied().collect(),
        routes.iter().copied().collect(),
    )
    .expect("every expected route names a held budget")
}

fn booting_shared(count: usize, seats: u32) -> Vec<SharedSlotService> {
    vec![
        SharedSlotService {
            service: SlotService::Booting,
            seats,
            draining: DrainingSeats::NoDrainingChild,
        };
        count
    ]
}

/// Python `test_claim_plan.py::TestEncodings::test_routes_name_only_served_classes`:
/// a worker of shared async children routes only its own class; a worker
/// of isolated children routes every class into the `ISOLATED` budget.
#[test]
fn the_routes_of_a_pass_name_only_the_served_classes() {
    let shared_async_only = PoolService {
        isolated: Vec::new(),
        shared_async: booting_shared(1, 10),
        shared_thread: Vec::new(),
    };
    assert_eq!(
        shared_async_only.claim_classes(),
        claim_classes_of(
            &[(ExecutionMode::SharedAsync, 10)],
            &[(ExecutionMode::SharedAsync, ExecutionMode::SharedAsync)],
        )
    );

    let isolated_only = PoolService {
        isolated: vec![SlotService::Booting; 2],
        shared_async: Vec::new(),
        shared_thread: Vec::new(),
    };
    assert_eq!(
        isolated_only.claim_classes(),
        claim_classes_of(
            &[(ExecutionMode::Isolated, 2)],
            &[
                (ExecutionMode::Isolated, ExecutionMode::Isolated),
                (ExecutionMode::SharedAsync, ExecutionMode::Isolated),
                (ExecutionMode::SharedThread, ExecutionMode::Isolated),
            ],
        )
    );
}

/// Python `test_claim_plan.py::TestEncodings::test_budgets_and_worker_state_capacity`
/// (the budgets): the budget of each class is its capacity in service.
#[test]
fn the_budgets_of_a_pass_are_the_capacity_in_service() {
    let pool = PoolService {
        isolated: vec![SlotService::InService; 3],
        shared_async: vec![SharedSlotService {
            service: SlotService::InService,
            seats: 40,
            draining: DrainingSeats::NoDrainingChild,
        }],
        shared_thread: Vec::new(),
    };
    assert_eq!(
        pool.claim_classes(),
        claim_classes_of(
            &[
                (ExecutionMode::Isolated, 3),
                (ExecutionMode::SharedAsync, 40)
            ],
            &[
                (ExecutionMode::Isolated, ExecutionMode::Isolated),
                (ExecutionMode::SharedAsync, ExecutionMode::SharedAsync),
                (ExecutionMode::SharedThread, ExecutionMode::Isolated),
            ],
        )
    );
}

/// A down isolated slot leaves the `ISOLATED` budget; before the boot every
/// seat counts. Every slot of a kind down leaves its budget at 0 and keeps
/// its route: the plan follows the children the worker runs, not their
/// state.
#[test]
fn a_down_slot_leaves_its_budget_and_keeps_the_routes() {
    let pool = PoolService {
        isolated: vec![SlotService::Down, SlotService::Booting],
        shared_async: Vec::new(),
        shared_thread: vec![SharedSlotService {
            service: SlotService::Down,
            seats: 4,
            draining: DrainingSeats::NoDrainingChild,
        }],
    };
    assert_eq!(
        pool.claim_classes(),
        claim_classes_of(
            &[
                (ExecutionMode::Isolated, 1),
                (ExecutionMode::SharedThread, 0)
            ],
            &[
                (ExecutionMode::Isolated, ExecutionMode::Isolated),
                (ExecutionMode::SharedAsync, ExecutionMode::Isolated),
                (ExecutionMode::SharedThread, ExecutionMode::SharedThread),
            ],
        )
    );
}

/// Python `test_claim_plan.py::TestRoutes::test_a_worker_without_children_serves_nothing`:
/// no budget and no route.
#[test]
fn a_worker_without_children_sends_no_budget_and_no_route() {
    assert_eq!(
        PoolService::default().claim_classes(),
        claim_classes_of(&[], &[])
    );
}

/// Python `test_claim_plan.py::TestEncodings::test_the_log_line_names_each_route`.
#[test]
fn the_log_line_names_each_route() {
    assert_eq!(
        describe_claim_plan(ClaimPlan::for_children(0, 1, 0)),
        "ISOLATED -> not served, SHARED_ASYNC -> SHARED_ASYNC budget, SHARED_THREAD -> not served"
    );
}

/// Python `test_claim_plan.py::TestStartLog::test_unserved_classes_get_one_line`
/// and `::test_a_worker_that_serves_every_class_logs_no_such_line` (the
/// lines; the core tests have no log capture, so the worker start that logs
/// them is checked by its source in `worker::worker::tests`).
#[test]
fn unserved_classes_get_one_line_and_a_full_plan_none() {
    assert_eq!(
        unserved_classes_line(ClaimPlan::for_children(0, 1, 0)).as_deref(),
        Some(
            "This worker claims no rows of class ISOLATED, SHARED_THREAD: it runs no children \
             that can run them"
        )
    );
    assert_eq!(
        unserved_classes_line(ClaimPlan::for_children(1, 0, 0)),
        None
    );
    assert!(describe_claim_plan(ClaimPlan::for_children(1, 0, 0))
        .starts_with("ISOLATED -> ISOLATED budget"));
}

// ---------------------------------------------------------------------------
// The writes of each end
// ---------------------------------------------------------------------------

#[test]
fn every_task_gets_exactly_one_answer() {
    let (sender, mut receiver) = tokio::sync::oneshot::channel();
    drop(Answer::new(sender));
    assert_eq!(
        receiver.try_recv().unwrap(),
        AttemptEnd::NotDispatched(NotRunCause::PoolStopping)
    );
    let (sender, mut receiver) = tokio::sync::oneshot::channel();
    let mut answer = Answer::new(sender);
    answer.child_took_it(ProcessId::new(77).unwrap());
    drop(answer);
    assert_eq!(
        receiver.try_recv().unwrap(),
        AttemptEnd::EndUnknown {
            pid: ProcessId::new(77).unwrap()
        }
    );
    let (sender, mut receiver) = tokio::sync::oneshot::channel();
    Answer::new(sender).send(AttemptEnd::NotDispatched(NotRunCause::QueueFull));
    assert_eq!(
        receiver.try_recv().unwrap(),
        AttemptEnd::NotDispatched(NotRunCause::QueueFull)
    );
}

// ---------------------------------------------------------------------------
// Isolated slots with scripted children
// ---------------------------------------------------------------------------

fn init_frame() -> InitFrame {
    InitFrame {
        program: ChildProgram::Host,
        log_level: ChildLogLevel::Info,
        database: None,
        process_name: "perennial-test-child".to_owned(),
        start_hook: crate::worker::executor::protocol::StartHookLimit::NoStartHook,
        stored_value_limit: crate::worker::executor::protocol::StoredValueLimitBytes::new(
            1_048_576,
        )
        .expect("1 MiB is a stored value limit"),
        sends_and_starts:
            perennial_core_model::client_settings::app_settings::SendsAndStarts::Allowed,
        child_kind: ChildKind::Isolated(IsolatedChild {
            pool: ChildPool {
                min_size: PoolMinSize::new(0).unwrap(),
                max_size: PoolMaxSize::new(1).unwrap(),
                check: true,
            },
        }),
        notice_forwarding: crate::worker::executor::protocol::NoticeForwarding::NotForwarded,
        ended_spans: perennial_core_model::worker_manifest::WorkerEndedSpans::NoSpans,
        served_app: perennial_core_model::core::served_app::ServedApp::NoClient,
    }
}

/// `printf` text that writes `bytes`: one octal escape per byte.
fn printf_bytes(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("\\{byte:03o}")).collect()
}

fn run_frame_bytes(claimed: &ClaimedTask) -> Vec<u8> {
    encode_parent_frame(&ParentFrame::Run {
        run: RunFrame {
            task_id: claimed.task_id,
            task_name: claimed.task_name.clone(),
            queue_name: perennial_core_model::events::QueueName::cut(&claimed.queue_name),
            attempt: claimed.retry.attempt(),
            max_retries: claimed.retry.max_retries_allowed(),
            worker_id: 1,
            claim_generation: claimed.claim_generation,
            begun_at: claimed.begun_at,
            retention_class_id: claimed.retention_class_id,
            tree_root: claimed.tree_root.uuid(),
            operation_chain_root: claimed.tree_root.uuid(),
            lineage: perennial_core_model::core::task::AttemptLineage::of_plain_send(),
            origin: claimed.origin,
            workflow: claimed.workflow,
            work: IsolatedWork::Run {
                cancel_grace_micros: CancelGraceMicros::new(
                    perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
                )
                .unwrap(),
            },
            input: TaskInputText::new("{}".to_owned()),
            trace: perennial_core_model::events::RunTrace::NoCarrier,
        },
        run_lease: crate::worker::executor::protocol::RunLease::NotEnforced,
    })
    .unwrap()
    .to_bytes()
}

/// A child script: take the init frame, send ready, take the run frame,
/// then do `after_run`.
fn scripted_child(claimed: &ClaimedTask, after_run: &str) -> ChildCommand {
    let ready = encode_child_frame(&ChildFrame::Ready(ReadyFrame {
        pid: ProcessId::new(1).unwrap(),
        rss: RssReading::Unreadable,
    }))
    .unwrap()
    .to_bytes();
    let script = format!(
        r#"{init}printf '{ready}' >&"$0"; {run}{after_run}"#,
        init = take_init(),
        ready = printf_bytes(&ready),
        run = drop_bytes(ScriptCount::Known(run_frame_bytes(claimed).len())),
    );
    ChildCommand {
        program: perennial_core_store::test_support::SCRIPT_SHELL.into(),
        args: vec!["-c".into(), script.into()],
    }
}

fn pool_config(command: ChildCommand) -> IsolatedPoolConfig {
    IsolatedPoolConfig {
        command,
        init: init_frame(),
        worker_id: 1,
        pending_limit: NonZeroUsize::new(4).unwrap(),
        tasks_per_child: TaskLimit::Off,
        memory_per_child: MemoryLimit::Off,
        child_cpus: ChildCpus::Inherited,
        kill_wait: CHILD_KILL_WAIT,
    }
}

async fn run_through_pool(after_run: &str, deadline: IsolatedDeadline) -> AttemptEnd {
    let claimed = task(ExecutionMode::Isolated, "{}");
    let spawner = Spawner::start().unwrap();
    let board = std::sync::Arc::new(PoolBoard::new(ChildLayout {
        isolated: 1,
        shared_async: 0,
        shared_thread: 0,
    }));
    let pool = IsolatedPool::start(
        pool_config(scripted_child(&claimed, after_run)),
        board,
        spawner.handle(),
        LiveDispatches::default(),
    );
    let receiver = match pool.submit(
        &claimed,
        TaskInputText::new("{}".to_owned()),
        IsolatedWork::Run {
            cancel_grace_micros: CancelGraceMicros::new(
                perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
            )
            .unwrap(),
        },
        deadline,
    ) {
        Submitted::Queued(receiver) => receiver,
        Submitted::NotDispatched(cause) => panic!("not dispatched: {cause}"),
    };
    let end = tokio::time::timeout(Duration::from_secs(30), receiver)
        .await
        .unwrap()
        .unwrap();
    let _ = pool.stop(Duration::from_secs(5)).await;
    let _ = spawner.stop(Duration::from_secs(10));
    end
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_isolated_slot_reports_the_result_of_its_child() {
    let claimed = task(ExecutionMode::Isolated, "{}");
    let result = encode_child_frame(&ChildFrame::Result(ResultFrame {
        task_id: claimed.task_id,
        end: RunEnd::Result(ReportedResult::of_envelope_text(
            r#"{"__h_task_result__":true,"ok":3,"err":null}"#,
        )),
        started_at: perennial_core_model::events::AttemptStart::Reported {
            started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
        },
        rss: RssReading::Unreadable,
        task_loop: NoLeftWork::NoTaskLoop,
        child: ChildAfterFrame::ServesOn,
    }))
    .unwrap()
    .to_bytes();
    let after_run = format!(
        r#"printf '{}' >&"$0"; {}"#,
        printf_bytes(&result),
        exit_at_stop(),
    );
    assert_eq!(
        run_through_pool(&after_run, IsolatedDeadline::NoDeadline).await,
        AttemptEnd::Result {
            result: ReportedResult::of_envelope_text(
                r#"{"__h_task_result__":true,"ok":3,"err":null}"#
            ),
            start: perennial_core_model::events::AttemptStart::Reported {
                started_at: chrono::DateTime::<chrono::Utc>::UNIX_EPOCH,
            },
        }
    );
}

/// The end of a result frame keeps the start of the frame; a worker
/// failure that the child reports is a seat defect, with its detail.
#[test]
fn a_reported_end_keeps_the_start_of_its_frame() {
    let started_at = Utc.with_ymd_and_hms(2026, 11, 16, 9, 30, 1).unwrap();
    let start = perennial_core_model::events::AttemptStart::Reported { started_at };
    let envelope =
        ReportedResult::of_envelope_text(r#"{"__h_task_result__":true,"ok":3,"err":null}"#);
    let detail = FailureDetail::cut("the OS refused a seat thread");
    let cases = [
        (
            RunEnd::Result(envelope.clone()),
            start,
            ReportedEnd::Attempt(AttemptEnd::Result {
                result: envelope,
                start,
            }),
        ),
        (
            RunEnd::WorkerFailure(detail.clone()),
            perennial_core_model::events::AttemptStart::NotReported,
            ReportedEnd::SeatDefect(detail),
        ),
    ];
    for (end, frame_start, expected) in cases {
        assert_eq!(AttemptEnd::reported(end, frame_start), expected);
    }
}

/// What a body returned ends the attempt with the start of its frame; a
/// worker failure in its place is a seat defect, with its detail.
#[test]
fn a_returned_body_ends_with_the_start_of_its_frame() {
    let started_at = Utc.with_ymd_and_hms(2026, 11, 16, 9, 30, 1).unwrap();
    let start = perennial_core_model::events::AttemptStart::Reported { started_at };
    let envelope =
        ReportedResult::of_envelope_text(r#"{"__h_task_result__":true,"ok":3,"err":null}"#);
    let detail = FailureDetail::cut("the task loop failed");
    let cases = [
        (
            BodyEnd::Result(envelope.clone()),
            ReportedEnd::Attempt(AttemptEnd::Result {
                result: envelope,
                start,
            }),
        ),
        (
            BodyEnd::WorkerFailure(detail.clone()),
            ReportedEnd::SeatDefect(detail),
        ),
    ];
    for (end, expected) in cases {
        let returned = super::dispatch::BodyReturn { end, started_at };
        assert_eq!(AttemptEnd::returned(returned), expected);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_deadline_kills_the_child_and_ends_the_task_as_timed_out() {
    let timeout = TaskTimeoutMicros::new(1_000_000).unwrap();
    assert_eq!(
        run_through_pool("exec sleep 60", IsolatedDeadline::After(timeout)).await,
        AttemptEnd::TimedOut {
            timeout,
            retry: RetryPlacement::SameClass,
            cancel: TimeoutCancel::NoSignal,
            seen: crate::worker::executor::slots::TimeoutSeen::AtKill,
        }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_child_that_dies_with_a_task_takes_the_crash_path() {
    match run_through_pool("exit 3", IsolatedDeadline::NoDeadline).await {
        AttemptEnd::LostWithChild(share) => {
            let reason = share.exit().loss.clone();
            assert!(reason.as_str().contains("exit code 3"), "{reason}");
        }
        other => panic!("expected the crash path, got {other:?}"),
    }
}

/// The free slots of an isolated pool, for the soft-cap start check: a ready child that waits for
/// a task is one free slot; a submitted task takes it at once, before the
/// slot takes the task from the queue; a stopping pool has none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_child_is_a_free_slot_until_a_task_takes_it() {
    let claimed = task(ExecutionMode::Isolated, "{}");
    let spawner = Spawner::start().unwrap();
    let board = std::sync::Arc::new(PoolBoard::new(ChildLayout {
        isolated: 1,
        shared_async: 0,
        shared_thread: 0,
    }));
    let live = LiveDispatches::default();
    let pool = IsolatedPool::start(
        pool_config(scripted_child(&claimed, "exec sleep 60")),
        std::sync::Arc::clone(&board),
        spawner.handle(),
        live.clone(),
    );
    super::scripted::until(
        "the child waits for a task",
        Duration::from_secs(30),
        &[Shown::Board(&board)],
        || pool.free_slots() == 1,
    )
    .await;

    let submitted = pool.submit(
        &claimed,
        TaskInputText::new("{}".to_owned()),
        IsolatedWork::Run {
            cancel_grace_micros: CancelGraceMicros::new(
                perennial_core_model::core::task::DEFAULT_CANCEL_GRACE_MICROS,
            )
            .unwrap(),
        },
        IsolatedDeadline::NoDeadline,
    );
    assert!(matches!(submitted, Submitted::Queued(_)));
    assert_eq!(
        pool.free_slots(),
        0,
        "the submitted task holds the idle slot"
    );
    super::scripted::until(
        "the child holds the task",
        Duration::from_secs(30),
        &[Shown::Board(&board)],
        || live.held_task_ids() == vec![claimed.task_id],
    )
    .await;
    assert_eq!(pool.free_slots(), 0, "the busy child is no free slot");

    board.begin_stop();
    assert_eq!(pool.free_slots(), 0, "a stopping pool has no free slot");
    let _ = pool.stop(Duration::from_secs(1)).await;
    let _ = spawner.stop(Duration::from_secs(10));
}

#[test]
fn the_retry_delay_of_an_end_is_the_one_delay_form_of_the_retry_rule() {
    let claimed = task(ExecutionMode::Isolated, RETRY_ON_TIMEOUT);
    assert_eq!(
        super::outcome::compute_retry_delay(&claimed, Some("TASK_TIMEOUT")),
        Some(Duration::from_secs(5)),
        "a fixed interval of 5 seconds"
    );
    assert_eq!(
        super::outcome::compute_retry_delay(&claimed, Some("NOT_LISTED")),
        None,
        "a code that the policy does not name admits no retry"
    );
    let exponential = r#"{"retry_policy": {"max_retries": 3, "intervals_micros": [2000000],
        "backoff_strategy": "exponential", "jitter_percent": 0, "max_delay_micros": null,
        "retry_for": ["TASK_TIMEOUT"]}}"#;
    let mut second = task(ExecutionMode::Isolated, exponential);
    second.retry.retry_count = 1;
    assert_eq!(
        super::outcome::compute_retry_delay(&second, Some("TASK_TIMEOUT")),
        Some(Duration::from_secs(4)),
        "the second retry of an exponential backoff from 2 seconds"
    );
}

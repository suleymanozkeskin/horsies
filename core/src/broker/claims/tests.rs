//! Row contracts and argument rules of the claim, the start and the
//! release. Ports of Python `clients/python/tests/unit/test_worker_helpers.py`
//! `TestReadClaimRows` (the claimed rows, the short take, rows the claim
//! never returns) and of the encodings of `clients/python/tests/unit/test_claim_plan.py`
//! `TestEncodings`. The statements run in
//! `broker::lifecycle_tests::claim_start_release`.

use crate::worker::executor::protocol::TaskOrigin;
use chrono::TimeZone;

use super::*;

fn instant() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 11, 16, 9, 0, 0)
        .single()
        .expect("test instant")
}

fn task(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

/// The read of the claim results of these tests.
fn read() -> ClaimRead {
    ClaimRead {
        at: tokio::time::Instant::now(),
        wall: instant(),
    }
}

/// The time a claimed row of these tests was due: a minute before its claim.
fn due() -> DateTime<Utc> {
    instant() - chrono::Duration::minutes(1)
}

fn claimed_wire(n: u128) -> ClaimWireRow {
    ClaimWireRow {
        row_kind: "CLAIMED".to_owned(),
        id: Some(task(n)),
        task_name: Some("task_a".to_owned()),
        queue_name: Some("q1".to_owned()),
        input: Some("{}".to_owned()),
        task_options: None,
        execution: Some("SHARED_ASYNC".to_owned()),
        task_origin: Some("PLAIN".to_owned()),
        claimed_at: Some(instant()),
        retry_count: Some(1),
        max_retries: Some(3),
        trace_carrier: None,
        trace_id: None,
        priority: Some(40),
        enqueued_at: Some(due()),
        short_by: None,
    }
}

fn short_wire(short_by: i32) -> ClaimWireRow {
    ClaimWireRow {
        row_kind: "SHORT".to_owned(),
        short_by: Some(short_by),
        ..ClaimWireRow::default()
    }
}

// --- claim pass rows ----------------------------------------------------------

#[test]
fn claimed_rows_come_in_claim_order_with_no_short_take() {
    let read = read();
    let pass = decode_claim_pass(vec![claimed_wire(2), claimed_wire(1)], read).unwrap();
    assert_eq!(pass.take, ClaimTake::Full);
    assert_eq!(
        pass.claimed.iter().map(|row| row.id).collect::<Vec<_>>(),
        vec![task(2), task(1)]
    );
    assert_eq!(
        pass.claimed[0],
        ClaimedRow {
            id: task(2),
            task_name: "task_a".to_owned(),
            queue_name: "q1".to_owned(),
            input: "{}".to_owned(),
            task_options: None,
            execution: Execution::SharedAsync,
            task_origin: TaskOrigin::Plain,
            claimed_at: instant(),
            retry_count: 1,
            max_retries: 3,
            trace: crate::events::TaskTrace::NoCarrier,
            trace_id: crate::telemetry::trace_carrier::StoredTraceId::NoTraceId,
            priority: Priority::try_from(40).unwrap(),
            enqueued_at: due(),
            read,
        }
    );
}

#[test]
fn a_short_row_is_counted_and_is_not_a_task() {
    let pass = decode_claim_pass(vec![claimed_wire(1), short_wire(2)], read()).unwrap();
    assert_eq!(pass.claimed.len(), 1);
    assert_eq!(
        pass.take,
        ClaimTake::Short {
            short_by: NonZeroU32::new(2).expect("positive")
        }
    );
}

#[test]
fn an_empty_pass_is_full() {
    let pass = decode_claim_pass(Vec::new(), read()).unwrap();
    assert!(pass.claimed.is_empty());
    assert_eq!(pass.take, ClaimTake::Full);
}

#[test]
fn rows_the_claim_never_returns_are_a_defect() {
    let cases: Vec<(&str, Vec<ClaimWireRow>)> = vec![
        ("second_short_row", vec![short_wire(1), short_wire(1)]),
        (
            "unknown_row_kind",
            vec![ClaimWireRow {
                row_kind: "TAKEN".to_owned(),
                ..claimed_wire(1)
            }],
        ),
        (
            "claimed_with_short_by",
            vec![ClaimWireRow {
                short_by: Some(1),
                ..claimed_wire(1)
            }],
        ),
        (
            "claimed_without_retry_count",
            vec![ClaimWireRow {
                retry_count: None,
                ..claimed_wire(1)
            }],
        ),
        (
            "claimed_without_generation",
            vec![ClaimWireRow {
                claimed_at: None,
                ..claimed_wire(1)
            }],
        ),
        (
            "claimed_with_a_negative_retry_count",
            vec![ClaimWireRow {
                retry_count: Some(-1),
                ..claimed_wire(1)
            }],
        ),
        (
            "claimed_without_priority",
            vec![ClaimWireRow {
                priority: None,
                ..claimed_wire(1)
            }],
        ),
        (
            "claimed_with_priority_zero",
            vec![ClaimWireRow {
                priority: Some(0),
                ..claimed_wire(1)
            }],
        ),
        (
            "claimed_with_priority_above_100",
            vec![ClaimWireRow {
                priority: Some(101),
                ..claimed_wire(1)
            }],
        ),
        (
            "claimed_without_due_time",
            vec![ClaimWireRow {
                enqueued_at: None,
                ..claimed_wire(1)
            }],
        ),
        (
            "claimed_of_an_unknown_class",
            vec![ClaimWireRow {
                execution: Some("SHARED".to_owned()),
                ..claimed_wire(1)
            }],
        ),
        (
            "short_with_a_task_column",
            vec![ClaimWireRow {
                id: Some(task(1)),
                ..short_wire(1)
            }],
        ),
        (
            "short_with_a_trace_id",
            vec![ClaimWireRow {
                trace_id: Some(vec![7; 16]),
                ..short_wire(1)
            }],
        ),
        (
            "short_with_a_priority",
            vec![ClaimWireRow {
                priority: Some(1),
                ..short_wire(1)
            }],
        ),
        (
            "short_with_a_due_time",
            vec![ClaimWireRow {
                enqueued_at: Some(due()),
                ..short_wire(1)
            }],
        ),
        (
            "short_with_a_trace_carrier",
            vec![ClaimWireRow {
                trace_carrier: Some(CARRIER_TEXT.to_owned()),
                ..short_wire(1)
            }],
        ),
        ("short_by_zero", vec![short_wire(0)]),
        ("short_by_negative", vec![short_wire(-1)]),
        (
            "short_without_a_count",
            vec![ClaimWireRow {
                short_by: None,
                ..short_wire(1)
            }],
        ),
    ];
    for (name, rows) in cases {
        assert!(
            decode_claim_pass(rows, read()).is_err(),
            "{name} must fail closed"
        );
    }
}

/// Python `test_claim_plan.py::TestRowClass::test_the_stored_class_parses`:
/// the stored `execution` of a claimed row reads as its class, for each of
/// the three values.
#[test]
fn the_stored_class_of_a_claimed_row_parses() {
    for (stored, class) in [
        ("ISOLATED", Execution::Isolated),
        ("SHARED_ASYNC", Execution::SharedAsync),
        ("SHARED_THREAD", Execution::SharedThread),
    ] {
        let pass = decode_claim_pass(
            vec![ClaimWireRow {
                execution: Some(stored.to_owned()),
                ..claimed_wire(1)
            }],
            read(),
        )
        .expect("a claimed row of a stored class reads");

        assert_eq!(pass.claimed.len(), 1, "{stored}");
        assert_eq!(pass.claimed[0].execution, class, "{stored}");
    }
}

/// Python `test_claim_plan.py::TestRowClass::test_a_value_outside_the_enum_is_a_defect`:
/// a claimed row whose `execution` is not an `Execution` value breaks the
/// row contract of the claim, and the refusal names the task and the value.
#[test]
fn a_claimed_row_of_a_class_outside_the_enum_is_refused_with_its_task() {
    let refused = decode_claim_pass(
        vec![ClaimWireRow {
            execution: Some("SHARED_GPU".to_owned()),
            ..claimed_wire(1)
        }],
        read(),
    )
    .expect_err("a class outside the enum breaks the row contract");

    assert!(
        refused.contains(&format!(
            "claimed task {} has execution \"SHARED_GPU\"",
            task(1)
        )),
        "{refused}"
    );
}

/// A stored carrier of the send, as the core's encoder writes it.
const CARRIER_TEXT: &str =
    r#"{"traceparent":"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"}"#;

/// The stored carrier of a claimed row reaches the claimed row as its text;
/// a row with no carrier (`NULL`) claims with no carrier.
#[test]
fn a_claimed_row_carries_its_stored_trace_carrier() {
    let pass = decode_claim_pass(
        vec![
            ClaimWireRow {
                trace_carrier: Some(CARRIER_TEXT.to_owned()),
                ..claimed_wire(1)
            },
            claimed_wire(2),
        ],
        read(),
    )
    .expect("claimed rows with and without a carrier read");

    assert_eq!(
        pass.claimed[0].trace,
        TaskTrace::Carrier {
            text: TraceCarrierText::new(CARRIER_TEXT.to_owned()).expect("a short carrier"),
        }
    );
    assert_eq!(pass.claimed[1].trace, TaskTrace::NoCarrier);
}

/// A stored text over the carrier bound was not written by a send. It does
/// not fail the claim: the row claims with no carrier.
#[test]
fn a_stored_carrier_over_its_bound_claims_with_no_carrier() {
    let over = format!(
        r#"{{"k":"{}"}}"#,
        "v".repeat(crate::events::MAX_EVENT_TRACE_CARRIER_CHARS)
    );
    let pass = decode_claim_pass(
        vec![ClaimWireRow {
            trace_carrier: Some(over),
            ..claimed_wire(1)
        }],
        read(),
    )
    .expect("a carrier over its bound does not fail the claim");

    assert_eq!(pass.claimed.len(), 1);
    assert_eq!(pass.claimed[0].trace, TaskTrace::NoCarrier);
}

// --- claim pass arguments -----------------------------------------------------

#[test]
fn the_budgets_and_routes_encode_by_class_name() {
    let classes = ClaimClasses::new(
        HashMap::from([(Execution::Isolated, 2), (Execution::SharedAsync, 8)]),
        HashMap::from([
            (Execution::Isolated, Execution::Isolated),
            (Execution::SharedThread, Execution::Isolated),
            (Execution::SharedAsync, Execution::SharedAsync),
        ]),
    )
    .expect("every route has its budget");
    assert_eq!(
        classes.budgets_json(),
        serde_json::json!({"ISOLATED": 2, "SHARED_ASYNC": 8})
    );
    assert_eq!(
        classes.routes_json(),
        serde_json::json!({
            "ISOLATED": "ISOLATED",
            "SHARED_THREAD": "ISOLATED",
            "SHARED_ASYNC": "SHARED_ASYNC",
        })
    );
}

#[test]
fn a_worker_that_serves_nothing_sends_empty_maps() {
    let classes = ClaimClasses::new(HashMap::new(), HashMap::new()).expect("empty plan");
    assert_eq!(classes.budgets_json(), serde_json::json!({}));
    assert_eq!(classes.routes_json(), serde_json::json!({}));
}

#[test]
fn a_route_to_a_budget_the_pass_does_not_hold_is_refused() {
    assert_eq!(
        ClaimClasses::new(
            HashMap::from([(Execution::Isolated, 1)]),
            HashMap::from([(Execution::SharedThread, Execution::SharedThread)]),
        ),
        Err(UnheldBudget {
            row_class: Execution::SharedThread,
            budget_class: Execution::SharedThread,
        })
    );
}

#[test]
fn a_count_above_the_integer_range_is_refused() {
    assert!(matches!(
        claim_integer("max_claim_batch", u32::MAX),
        Err(BrokerError::InvalidClaimArgument(_))
    ));
    assert_eq!(
        claim_integer("max_claim_batch", 2_147_483_647).ok(),
        Some(i32::MAX)
    );
}

// --- what is taken on the claiming worker -----------------------------------------

/// The taken slots or seats go out as one count per budget of the pass: a
/// budget with none taken sends 0, and a kind of child that the pass has
/// no budget for is not sent.
#[test]
fn the_local_use_encodes_one_count_per_budget_of_the_pass() {
    let classes = ClaimClasses::new(
        HashMap::from([(Execution::Isolated, 2), (Execution::SharedAsync, 8)]),
        HashMap::from([
            (Execution::Isolated, Execution::Isolated),
            (Execution::SharedAsync, Execution::SharedAsync),
        ]),
    )
    .expect("every route has its budget");
    let runs = LocalTaken::of_children(
        TakenPerBudget {
            isolated: 2,
            shared_async: 0,
            shared_thread: 5,
        },
        [task(1)],
    )
    .expect("one live task");
    assert_eq!(
        runs.taken_json(&classes),
        serde_json::json!({"ISOLATED": 2, "SHARED_ASYNC": 0})
    );
    assert_eq!(
        LocalTaken::none().taken_json(&classes),
        serde_json::json!({"ISOLATED": 0, "SHARED_ASYNC": 0})
    );
}

/// The live tasks go out once each, in their first order; a caller with no
/// run sends none.
#[test]
fn the_live_tasks_are_distinct_in_their_first_order() {
    let runs = LocalTaken::of_children(TakenPerBudget::default(), [task(2), task(1), task(2)])
        .expect("two live tasks");
    assert_eq!(runs.live_task_ids(), [task(2), task(1)]);
    assert_eq!(runs.taken(), TakenPerBudget::default());
    assert!(LocalTaken::none().live_task_ids().is_empty());
}

/// The bound of the live tasks is the most seats of one worker profile;
/// one distinct task more is refused, repeats of one task are not.
#[test]
fn more_live_tasks_than_the_seats_of_one_worker_are_refused() {
    assert_eq!(MAX_LIVE_TASK_IDS, 1_287_168);
    let at_bound = (1..=MAX_LIVE_TASK_IDS as u128).map(task);
    assert_eq!(
        LocalTaken::of_children(TakenPerBudget::default(), at_bound)
            .expect("the bound itself is allowed")
            .live_task_ids()
            .len(),
        MAX_LIVE_TASK_IDS
    );
    let above = (1..=MAX_LIVE_TASK_IDS as u128 + 1).map(task);
    assert_eq!(
        LocalTaken::of_children(TakenPerBudget::default(), above),
        Err(TooManyLiveTasks {
            given: MAX_LIVE_TASK_IDS + 1
        })
    );
    let repeated = std::iter::repeat_n(task(1), MAX_LIVE_TASK_IDS + 1);
    assert_eq!(
        LocalTaken::of_children(TakenPerBudget::default(), repeated)
            .expect("one distinct task")
            .live_task_ids(),
        [task(1)]
    );
}

// --- start --------------------------------------------------------------------

#[test]
fn a_started_row_carries_its_start() {
    assert_eq!(
        decode_start(
            "STARTED",
            None,
            Some(instant()),
            StartWorkflowColumns::default()
        ),
        Ok(StartOutcome::Started {
            started_at: instant(),
            workflow: RunWorkflow::NotInWorkflow,
        })
    );
}

/// The workflow of the started tasks of these tests.
const WORKFLOW_ID: Uuid = Uuid::from_u128(0xf004);
/// The root workflow of [`WORKFLOW_ID`].
const ROOT_WORKFLOW_ID: Uuid = Uuid::from_u128(0xf001);

/// The workflow columns of a started task of node `node_index` of
/// [`WORKFLOW_ID`], whose tree has the root [`ROOT_WORKFLOW_ID`].
fn node_columns(node_index: i32) -> StartWorkflowColumns {
    StartWorkflowColumns {
        workflow_id: Some(WORKFLOW_ID),
        workflow_task_index: Some(node_index),
        root_workflow_id: Some(ROOT_WORKFLOW_ID),
    }
}

/// A started workflow task carries its workflow, the index of its node,
/// the largest index included, and the root of its tree.
#[test]
fn a_started_workflow_task_carries_its_node_and_its_root() {
    let largest = i32::try_from(MAX_WORKFLOW_NODE_INDEX).expect("the bound fits an i32");
    for (stored, node_index) in [(3, 3), (largest, MAX_WORKFLOW_NODE_INDEX)] {
        assert_eq!(
            decode_start("STARTED", None, Some(instant()), node_columns(stored)),
            Ok(StartOutcome::Started {
                started_at: instant(),
                workflow: RunWorkflow::InWorkflow {
                    workflow_id: WORKFLOW_ID,
                    node_index: WorkflowNodeIndex::try_from(node_index).expect("a node index"),
                    root_workflow_id: ROOT_WORKFLOW_ID,
                },
            }),
            "{stored}"
        );
    }
}

/// Workflow columns that the start never returns are a breach of its row
/// contract: some set and others NULL, a node index outside its bound, and
/// any of them on a miss.
#[test]
fn workflow_columns_the_start_never_returns_fail_closed() {
    let past_the_largest =
        i32::try_from(MAX_WORKFLOW_NODE_INDEX + 1).expect("the bound fits an i32");
    let started_cases = [
        (
            "workflow_id_alone",
            StartWorkflowColumns {
                workflow_id: Some(WORKFLOW_ID),
                ..StartWorkflowColumns::default()
            },
        ),
        (
            "node_index_alone",
            StartWorkflowColumns {
                workflow_task_index: Some(0),
                ..StartWorkflowColumns::default()
            },
        ),
        (
            "no_root",
            StartWorkflowColumns {
                root_workflow_id: None,
                ..node_columns(0)
            },
        ),
        ("negative_node_index", node_columns(-1)),
        (
            "node_index_past_the_spec_bound",
            node_columns(past_the_largest),
        ),
    ];
    for (name, columns) in started_cases {
        assert!(
            decode_start("STARTED", None, Some(instant()), columns).is_err(),
            "{name} must fail closed"
        );
    }
    assert!(
        decode_start("MISSED", Some("NOT_HELD"), None, node_columns(0)).is_err(),
        "a miss with workflow columns must fail closed"
    );
}

#[test]
fn each_miss_reason_decodes() {
    for (wire, miss) in [
        ("DEADLINE_PASSED", StartMiss::DeadlinePassed),
        ("NOT_HELD", StartMiss::NotHeld),
        ("LEASE_EXPIRED", StartMiss::LeaseExpired),
        ("RUN_PAUSED", StartMiss::RunPaused),
        ("RUN_CANCELLED", StartMiss::RunCancelled),
        ("RUN_EXPIRED", StartMiss::RunExpired),
        ("NODE_NOT_LINKED", StartMiss::NodeNotLinked),
    ] {
        assert_eq!(
            decode_start("MISSED", Some(wire), None, StartWorkflowColumns::default()),
            Ok(StartOutcome::Missed(miss)),
            "{wire}"
        );
    }
}

/// A start row case: name, outcome, reason, start time.
type StartRowCase = (
    &'static str,
    &'static str,
    Option<&'static str>,
    Option<DateTime<Utc>>,
);

#[test]
fn a_start_row_against_its_outcome_fails_closed() {
    let cases: [StartRowCase; 5] = [
        ("started_without_a_start", "STARTED", None, None),
        (
            "started_with_a_reason",
            "STARTED",
            Some("NOT_HELD"),
            Some(instant()),
        ),
        (
            "missed_with_a_start",
            "MISSED",
            Some("NOT_HELD"),
            Some(instant()),
        ),
        (
            "missed_with_an_unknown_reason",
            "MISSED",
            Some("PAUSED"),
            None,
        ),
        ("unknown_outcome", "SKIPPED", None, None),
    ];
    for (name, outcome, reason, started_at) in cases {
        assert!(
            decode_start(outcome, reason, started_at, StartWorkflowColumns::default()).is_err(),
            "{name} must fail closed"
        );
    }
}

// --- release ------------------------------------------------------------------

#[test]
fn a_release_batch_takes_up_to_its_bound() {
    let claims: Vec<(Uuid, DateTime<Utc>)> = (0..MAX_RELEASED_CLAIMS as u128)
        .map(|n| (task(n), instant()))
        .collect();
    assert!(ReleaseBatch::new(&claims).is_ok());
    assert!(ReleaseBatch::new(&[]).is_ok());
}

#[test]
fn a_release_batch_over_its_bound_is_refused() {
    let claims: Vec<(Uuid, DateTime<Utc>)> = (0..=MAX_RELEASED_CLAIMS as u128)
        .map(|n| (task(n), instant()))
        .collect();
    assert_eq!(
        ReleaseBatch::new(&claims),
        Err(ReleaseBatchError::TooManyRows {
            count: MAX_RELEASED_CLAIMS + 1
        })
    );
}

#[test]
fn a_task_twice_in_a_release_is_refused() {
    assert_eq!(
        ReleaseBatch::new(&[(task(1), instant()), (task(1), instant())]),
        Err(ReleaseBatchError::RepeatedTask { task_id: task(1) })
    );
}

#[test]
fn release_outcomes_follow_the_input_order() {
    let input = [task(5), task(3)];
    let rows = vec![
        (2, task(3), "NOT_HELD".to_owned()),
        (1, task(5), "RELEASED".to_owned()),
    ];
    assert_eq!(
        decode_release(&input, rows),
        Ok(vec![
            (task(5), ReleaseOutcome::Released),
            (task(3), ReleaseOutcome::NotHeld),
        ])
    );
}

/// A release case: name and the rows (ordinal, task id, status).
type ReleaseRowsCase = (&'static str, Vec<(i64, Uuid, String)>);

#[test]
fn release_rows_that_break_the_contract_fail_closed() {
    let input = [task(1), task(2)];
    let cases: Vec<ReleaseRowsCase> = vec![
        ("missing_row", vec![(1, task(1), "RELEASED".to_owned())]),
        (
            "row_answered_twice",
            vec![
                (1, task(1), "RELEASED".to_owned()),
                (1, task(1), "RELEASED".to_owned()),
                (2, task(2), "RELEASED".to_owned()),
            ],
        ),
        (
            "wrong_task_at_its_position",
            vec![
                (1, task(2), "RELEASED".to_owned()),
                (2, task(1), "RELEASED".to_owned()),
            ],
        ),
        (
            "ordinality_out_of_range",
            vec![
                (0, task(1), "RELEASED".to_owned()),
                (2, task(2), "RELEASED".to_owned()),
            ],
        ),
        (
            "unknown_outcome",
            vec![
                (1, task(1), "KEPT".to_owned()),
                (2, task(2), "RELEASED".to_owned()),
            ],
        ),
    ];
    for (name, rows) in cases {
        assert!(
            decode_release(&input, rows).is_err(),
            "{name} must fail closed"
        );
    }
}

// ---------------------------------------------------------------------------
// Return of unregistered claims
// ---------------------------------------------------------------------------

/// A row of the return of unregistered claims as the statement answers it:
/// its position, its task and its outcome columns.
type UnregisteredRow = (i64, Uuid, UnregisteredWire);

/// A row of the return of unregistered claims as the statement answers it.
fn unregistered(
    ordinality: i64,
    task_id: Uuid,
    outcome: &str,
    awaiting_since: Option<DateTime<Utc>>,
) -> UnregisteredRow {
    (
        ordinality,
        task_id,
        UnregisteredWire {
            outcome: outcome.to_owned(),
            awaiting_since,
        },
    )
}

fn since() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 3, 9, 0, 0)
        .single()
        .expect("test instant")
}

#[test]
fn unregistered_return_outcomes_follow_the_input_order() {
    let input = [task(5), task(3), task(4), task(6)];
    let rows = vec![
        unregistered(3, task(4), "NOT_HELD", None),
        unregistered(4, task(6), "AWAITING_CAPABLE_WORKER", Some(since())),
        unregistered(2, task(3), "NO_CAPABLE_WORKER", None),
        unregistered(1, task(5), "RELEASED", None),
    ];
    assert_eq!(
        decode_unregistered_return(&input, rows),
        Ok(vec![
            (task(5), UnregisteredReturn::Released),
            (task(3), UnregisteredReturn::NoCapableWorker),
            (task(4), UnregisteredReturn::NotHeld),
            (
                task(6),
                UnregisteredReturn::AwaitingCapableWorker { since: since() }
            ),
        ])
    );
}

#[test]
fn unregistered_return_rows_that_break_the_contract_fail_closed() {
    let input = [task(1), task(2)];
    let cases: Vec<(&str, Vec<UnregisteredRow>)> = vec![
        (
            "missing_row",
            vec![unregistered(1, task(1), "RELEASED", None)],
        ),
        (
            "unknown_outcome",
            vec![
                unregistered(1, task(1), "RELEASED_CLAIMED", None),
                unregistered(2, task(2), "RELEASED", None),
            ],
        ),
        (
            "wrong_task_at_its_position",
            vec![
                unregistered(1, task(2), "RELEASED", None),
                unregistered(2, task(1), "NO_CAPABLE_WORKER", None),
            ],
        ),
        (
            "awaiting_without_its_time",
            vec![
                unregistered(1, task(1), "AWAITING_CAPABLE_WORKER", None),
                unregistered(2, task(2), "RELEASED", None),
            ],
        ),
        (
            "released_with_a_time",
            vec![
                unregistered(1, task(1), "RELEASED", Some(since())),
                unregistered(2, task(2), "RELEASED", None),
            ],
        ),
        (
            "no_capable_worker_with_a_time",
            vec![
                unregistered(1, task(1), "NO_CAPABLE_WORKER", Some(since())),
                unregistered(2, task(2), "RELEASED", None),
            ],
        ),
        (
            "not_held_with_a_time",
            vec![
                unregistered(1, task(1), "NOT_HELD", Some(since())),
                unregistered(2, task(2), "RELEASED", None),
            ],
        ),
    ];
    for (name, rows) in cases {
        assert!(
            decode_unregistered_return(&input, rows).is_err(),
            "{name} must fail closed"
        );
    }
}

/// The cap of the wait of a row that waits for a capable worker is the
/// skip span, in milliseconds as the statement takes it.
#[test]
fn the_awaiting_return_delay_cap_is_the_skip_span() {
    assert_eq!(AWAITING_RETURN_DELAY_CAP, SKIP_SPAN);
    assert_eq!(AWAITING_RETURN_DELAY_CAP_MS, 30_000);
}

/// The wait of a returned row runs from the floor to the floor plus the
/// jitter: one to two seconds.
#[test]
fn the_reclaim_delay_of_a_returned_row_is_the_floor_plus_its_share_of_the_jitter() {
    assert_eq!(unregistered_reclaim_delay_seconds(0.0), 1.0);
    assert_eq!(unregistered_reclaim_delay_seconds(0.5), 1.5);
    assert_eq!(unregistered_reclaim_delay_seconds(1.0), 2.0);
}

#[test]
#[should_panic(expected = "outside 0..=1")]
fn a_jitter_fraction_outside_its_range_is_a_defect() {
    let _delay = unregistered_reclaim_delay_seconds(1.5);
}

// ---------------------------------------------------------------------------
// Start check
// ---------------------------------------------------------------------------

fn queues(names: &[&str]) -> Vec<String> {
    names.iter().map(|name| (*name).to_owned()).collect()
}

/// Python `test_count_is_running_plus_started_not_running`.
#[test]
fn the_count_of_a_queue_is_running_plus_started_not_running() {
    let starts = decode_queue_starts(
        &queues(&["a", "b"]),
        vec![("a".to_owned(), 2, 1), ("b".to_owned(), 0, 3)],
    )
    .expect("a valid count");
    assert_eq!(starts.of("a"), 3);
    assert_eq!(starts.of("b"), 3);
}

/// Python `test_no_row_is_no_count`.
#[test]
fn a_queue_with_no_row_counts_0() {
    let starts = decode_queue_starts(&queues(&["a"]), Vec::new()).expect("a valid count");
    assert_eq!(starts, QueueStarts::default());
    assert_eq!(starts.of("a"), 0);
}

/// A count case: name and the rows (queue, running, started).
type CountRowsCase = (&'static str, Vec<(String, i64, i64)>);

/// Python `test_a_queue_counted_twice_is_a_defect`, and the other rows
/// the statement never returns.
#[test]
fn count_rows_that_break_the_contract_fail_closed() {
    let cases: Vec<CountRowsCase> = vec![
        (
            "queue_counted_twice",
            vec![("a".to_owned(), 1, 0), ("a".to_owned(), 1, 0)],
        ),
        ("queue_not_named", vec![("c".to_owned(), 1, 0)]),
        ("negative_running", vec![("a".to_owned(), -1, 0)]),
        ("negative_started", vec![("a".to_owned(), 0, -1)]),
    ];
    for (name, rows) in cases {
        assert!(
            decode_queue_starts(&queues(&["a", "b"]), rows).is_err(),
            "{name} must fail closed"
        );
    }
}

/// The start names its process by its pid: the process name
/// `worker-<pid>`.
#[test]
fn a_start_names_its_process_by_its_pid() {
    let start = StartAttempt::of_process(
        task(1),
        OwnedClaim {
            worker_id: "worker-a".to_owned(),
            claimed_at: instant(),
        },
        4242,
        "host-1".to_owned(),
    );
    assert_eq!(start.worker_pid, 4242);
    assert_eq!(start.worker_hostname, "host-1");
    assert_eq!(start.worker_process_name, "worker-4242");
}

/// Each miss reason reads back from its own text.
#[test]
fn each_miss_reason_reads_back_from_its_text() {
    for miss in [
        StartMiss::DeadlinePassed,
        StartMiss::NotHeld,
        StartMiss::LeaseExpired,
        StartMiss::RunPaused,
        StartMiss::RunCancelled,
        StartMiss::RunExpired,
        StartMiss::NodeNotLinked,
    ] {
        assert_eq!(StartMiss::from_wire(miss.as_str()), Some(miss));
    }
}

/// The stored trace id of a claimed row reaches the claimed row as its 16
/// bytes; `NULL` claims with no trace id; another length was not written by
/// a send and claims with no trace id.
#[test]
fn a_claimed_row_carries_its_stored_trace_id() {
    let pass = decode_claim_pass(
        vec![
            ClaimWireRow {
                trace_id: Some((1..=16).collect()),
                ..claimed_wire(1)
            },
            claimed_wire(2),
            ClaimWireRow {
                trace_id: Some(vec![1; 15]),
                ..claimed_wire(3)
            },
        ],
        read(),
    )
    .expect("claimed rows with and without a trace id read");

    let mut expected = [0_u8; 16];
    for (byte, value) in expected.iter_mut().zip(1_u8..) {
        *byte = value;
    }
    assert_eq!(pass.claimed[0].trace_id, StoredTraceId::TraceId(expected));
    assert_eq!(pass.claimed[1].trace_id, StoredTraceId::NoTraceId);
    assert_eq!(pass.claimed[2].trace_id, StoredTraceId::NoTraceId);
    assert_eq!(
        pass.claimed[0]
            .trace_id
            .log_field()
            .map(|field| format!("{field}")),
        Some("0102030405060708090a0b0c0d0e0f10".to_owned())
    );
    assert!(pass.claimed[1].trace_id.log_field().is_none());
}

/// Each known answer of `horsies_release_unstarted_attempt` decodes to its
/// variant.
#[test]
fn each_answer_of_the_unstarted_release_decodes() {
    let answers = [
        (
            "RELEASED_CLAIMED",
            UnstartedRelease::Released(UnstartedReleased::FromClaimed),
        ),
        (
            "RELEASED_STARTED",
            UnstartedRelease::Released(UnstartedReleased::FromRunning),
        ),
        ("NOT_HELD", UnstartedRelease::NotHeld),
    ];
    for (text, expected) in answers {
        assert_eq!(
            decode_unstarted_release(task(1), &[text.to_owned()]),
            Ok(expected),
            "{text}"
        );
    }
    for released in [
        UnstartedReleased::FromClaimed,
        UnstartedReleased::FromRunning,
    ] {
        assert_eq!(
            decode_unstarted_release(task(1), &[released.answer().to_owned()]),
            Ok(UnstartedRelease::Released(released))
        );
    }
}

/// An unknown answer, no row and two rows break the row contract of the
/// release; each names the task.
#[test]
fn an_unstarted_release_that_breaks_its_row_contract_is_refused() {
    let refused = [
        vec!["RELEASED".to_owned()],
        vec![],
        vec!["NOT_HELD".to_owned(), "NOT_HELD".to_owned()],
    ];
    for answers in refused {
        let error = decode_unstarted_release(task(7), &answers)
            .expect_err("a broken row contract is refused");
        assert!(error.contains(&task(7).to_string()), "{error}");
    }
}

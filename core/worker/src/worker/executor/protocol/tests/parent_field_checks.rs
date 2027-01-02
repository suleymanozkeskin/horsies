//! Each field of the parent frames that start a child and its runs: the init
//! frame with its child kind, pool, program and connection, and the two run
//! frames with their work, begin time and refusals. A field that is out of
//! its form is refused as malformed with its path, never read with a guessed
//! value.

use serde_json::{json, Value};

use super::version_three::{malformed_parent_meta, run_meta, shared_run_meta, with_field};
use super::*;
use perennial_core_model::core::task::retry::{MAX_TASK_TIMEOUT_MICROS, MIN_TASK_TIMEOUT_MICROS};

fn missing(field: &str) -> MalformedFrame {
    MalformedFrame::MissingField {
        field: field.to_owned(),
    }
}

fn out_of_bounds(field: &str) -> MalformedFrame {
    MalformedFrame::OutOfBounds {
        field: field.to_owned(),
    }
}

fn wrong_type(field: &str, expected: ExpectedType) -> MalformedFrame {
    MalformedFrame::WrongType {
        field: field.to_owned(),
        expected,
    }
}

/// The `pool` member of a child kind, as it is sent.
fn pool_json(min_size: u64, max_size: u64) -> Value {
    json!({"min_size": min_size, "max_size": max_size, "check": true})
}

/// The `database` member of an init frame, as it is sent.
fn database_json() -> Value {
    json!({
        "database_url": "postgresql://u@h/db",
        "connection": {
            "tcp_keepalives": {"kind": "on", "idle_seconds": 30, "interval_seconds": 10, "probes": 3},
            "tcp_user_timeout": {"kind": "after", "microseconds": 30_000_000},
            "pool_idle_close": {"kind": "never"},
            "server_sessions": {"kind": "kept"},
            "statement_log": "off",
        },
    })
}

fn isolated_kind_json() -> Value {
    json!({"kind": "isolated", "pool": pool_json(0, 2)})
}

fn shared_async_kind_json() -> Value {
    json!({
        "kind": "shared_async",
        "seats": 100,
        "pool": pool_json(0, 2),
        "executor_threads": 32,
        "max_drain_time_micros": 15_000_000,
        "database_step_connections": 0,
    })
}

fn shared_thread_kind_json() -> Value {
    json!({
        "kind": "shared_thread",
        "seats": 4,
        "pool": pool_json(0, 2),
        "recycle_above": {"kind": "off"},
        "max_drain_time_micros": 15_000_000,
        "database_step_connections": 0,
    })
}

/// The metadata of an init frame of a Rust child of the kind `child_kind`.
fn init_meta(child_kind: &Value) -> Value {
    json!({
        "kind": "init",
        "protocol": PROTOCOL_VERSION,
        "program": {"kind": "host"},
        "log_level": "info",
        "database": database_json(),
        "process_name": "perennial-child",
        "child_kind": child_kind,
        "start_hook": {"kind": "no_start_hook"},
        "stored_value_limit_bytes": 1_048_576,
        "sends_and_starts": "allowed",
        "notice_forwarding": "not_forwarded",
        "ended_spans": {"kind": "no_spans"},
        "served_app": {"kind": "no_client"},
    })
}

/// The init frame that `meta` decodes to.
fn decoded_init(meta: &Value) -> InitFrame {
    match decode_parent_bytes(&framed(&meta.to_string(), b"")) {
        Ok(ParentFrame::Init(init)) => init,
        other => panic!("expected an init frame, got {other:?}"),
    }
}

/// `child_kind` with `key` set to `value`, or left out for `None`.
fn kind_with(child_kind: &Value, key: &str, value: Option<Value>) -> Value {
    with_field(child_kind, key, value)
}

/// `child_kind` with the member `pool` replaced by `pool`.
fn kind_with_pool(child_kind: &Value, pool: Option<Value>) -> Value {
    kind_with(child_kind, "pool", pool)
}

fn assert_init_refused(child_kind: &Value, expected: &MalformedFrame) {
    assert_eq!(
        &malformed_parent_meta(&init_meta(child_kind), b""),
        expected,
        "{child_kind}"
    );
}

fn the_pool() -> ChildPool {
    ChildPool {
        min_size: PoolMinSize::new(0).unwrap(),
        max_size: PoolMaxSize::new(2).unwrap(),
        check: true,
    }
}

// ---------------------------------------------------------------------------
// The child kind of an init frame
// ---------------------------------------------------------------------------

#[test]
fn a_complete_kind_decodes_for_each_child_kind_with_its_pool() {
    assert_eq!(
        decoded_init(&init_meta(&isolated_kind_json())).child_kind,
        ChildKind::Isolated(IsolatedChild { pool: the_pool() }),
    );
    assert_eq!(
        decoded_init(&init_meta(&shared_async_kind_json())).child_kind,
        ChildKind::SharedAsync(SharedAsyncChild {
            seats: AsyncSeats::new(100).unwrap(),
            pool: the_pool(),
            executor_threads: ExecutorThreads::new(32).unwrap(),
            max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(15_000_000)
                .unwrap(),
            database_step_connections:
                crate::worker::executor::protocol::DatabaseStepConnections::new(0).unwrap(),
        }),
    );
    assert_eq!(
        decoded_init(&init_meta(&shared_thread_kind_json())).child_kind,
        ChildKind::SharedThread(SharedThreadChild {
            seats: ThreadSeats::new(4).unwrap(),
            pool: the_pool(),
            recycle_above: MemoryLimit::Off,
            max_drain_time: crate::worker::executor::protocol::MaxDrainTimeMicros::new(15_000_000)
                .unwrap(),
            database_step_connections:
                crate::worker::executor::protocol::DatabaseStepConnections::new(0).unwrap(),
        }),
    );
}

#[test]
fn a_python_init_names_its_program_and_the_pool_and_seats_of_a_shared_async_kind() {
    let mut meta = init_meta(&shared_async_kind_json());
    meta = with_field(
        &meta,
        "program",
        Some(json!({
            "kind": "python",
            "app_locator": "app:app",
            "imports": ["app.tasks"],
            "sys_path_roots": ["/srv"],
            "parent_sys_path": ["/srv", "/usr/lib"],
            "parent_argv": ["perennial", "worker"],
        })),
    );
    let init = decoded_init(&meta);
    assert_eq!(
        init.program,
        ChildProgram::Python(PythonProgram {
            app_locator: "app:app".to_owned(),
            imports: vec!["app.tasks".to_owned()],
            sys_path_roots: vec!["/srv".to_owned()],
            parent_sys_path: vec!["/srv".to_owned(), "/usr/lib".to_owned()],
            parent_argv: vec!["perennial".to_owned(), "worker".to_owned()],
        }),
    );
    let ChildKind::SharedAsync(shared) = init.child_kind else {
        panic!("expected a shared async kind, got {:?}", init.child_kind);
    };
    assert_eq!(shared.seats, AsyncSeats::new(100).unwrap());
    assert_eq!(shared.pool, the_pool());
}

#[test]
fn the_child_kind_that_is_not_an_object_or_not_known_is_refused() {
    let kind = |value: Value| with_field(&init_meta(&Value::Null), "child_kind", Some(value));
    for (value, expected) in [
        (Value::Null, wrong_type("child_kind", ExpectedType::Object)),
        (
            json!("isolated"),
            wrong_type("child_kind", ExpectedType::Object),
        ),
        (
            json!({"kind": "dance"}),
            MalformedFrame::UnknownKind {
                field: "child_kind.kind".to_owned(),
                kind: BoundedText::cut("dance"),
            },
        ),
    ] {
        assert_eq!(
            malformed_parent_meta(&kind(value.clone()), b""),
            expected,
            "{value}"
        );
    }
}

#[test]
fn the_seats_of_a_shared_async_kind_are_checked() {
    let kind = shared_async_kind_json();
    let past_the_most = MAX_SEATS_PER_SHARED_ASYNC_CHILD + 1;
    for (seats, expected) in [
        (None, missing("child_kind.seats")),
        (Some(json!(0)), out_of_bounds("child_kind.seats")),
        (
            Some(json!(past_the_most)),
            out_of_bounds("child_kind.seats"),
        ),
        (
            Some(json!(true)),
            wrong_type("child_kind.seats", ExpectedType::WholeNumber),
        ),
        (
            Some(json!("4")),
            wrong_type("child_kind.seats", ExpectedType::WholeNumber),
        ),
    ] {
        assert_init_refused(&kind_with(&kind, "seats", seats), &expected);
    }
}

#[test]
fn the_seats_of_a_shared_thread_kind_are_checked() {
    let kind = shared_thread_kind_json();
    let past_the_most = MAX_SEATS_PER_SHARED_THREAD_CHILD + 1;
    for (seats, expected) in [
        (None, missing("child_kind.seats")),
        (Some(json!(0)), out_of_bounds("child_kind.seats")),
        (
            Some(json!(past_the_most)),
            out_of_bounds("child_kind.seats"),
        ),
        (
            Some(json!("4")),
            wrong_type("child_kind.seats", ExpectedType::WholeNumber),
        ),
    ] {
        assert_init_refused(&kind_with(&kind, "seats", seats), &expected);
    }
}

#[test]
fn the_pool_of_each_child_kind_is_checked() {
    let over = MAX_CHILD_POOL_CONNECTIONS + 1;
    let pools: Vec<(Option<Value>, MalformedFrame)> = vec![
        (None, missing("child_kind.pool")),
        (
            Some(Value::Null),
            wrong_type("child_kind.pool", ExpectedType::Object),
        ),
        (
            Some(json!("pool")),
            wrong_type("child_kind.pool", ExpectedType::Object),
        ),
        (
            Some(json!({"max_size": 2, "check": true})),
            missing("child_kind.pool.min_size"),
        ),
        (
            Some(json!({"min_size": 0, "check": true})),
            missing("child_kind.pool.max_size"),
        ),
        (
            Some(json!({"min_size": -1, "max_size": 2, "check": true})),
            out_of_bounds("child_kind.pool.min_size"),
        ),
        (
            Some(json!({"min_size": over, "max_size": 2, "check": true})),
            out_of_bounds("child_kind.pool.min_size"),
        ),
        (
            Some(json!({"min_size": 0, "max_size": 0, "check": true})),
            out_of_bounds("child_kind.pool.max_size"),
        ),
        (
            Some(json!({"min_size": 0, "max_size": over, "check": true})),
            out_of_bounds("child_kind.pool.max_size"),
        ),
        (
            Some(json!({"min_size": "0", "max_size": 2, "check": true})),
            wrong_type("child_kind.pool.min_size", ExpectedType::WholeNumber),
        ),
        (
            Some(json!({"min_size": 0, "max_size": 2, "check": "yes"})),
            wrong_type("child_kind.pool.check", ExpectedType::Flag),
        ),
    ];
    for kind in [
        isolated_kind_json(),
        shared_async_kind_json(),
        shared_thread_kind_json(),
    ] {
        for (pool, expected) in &pools {
            assert_init_refused(&kind_with_pool(&kind, pool.clone()), expected);
        }
    }
}

#[test]
fn a_pool_min_size_above_its_max_size_decodes_as_sent() {
    let kind = kind_with_pool(&isolated_kind_json(), Some(pool_json(2, 1)));
    assert_eq!(
        decoded_init(&init_meta(&kind)).child_kind,
        ChildKind::Isolated(IsolatedChild {
            pool: ChildPool {
                min_size: PoolMinSize::new(2).unwrap(),
                max_size: PoolMaxSize::new(1).unwrap(),
                check: true,
            },
        }),
    );
}

#[test]
fn the_executor_threads_of_a_shared_async_kind_are_checked() {
    let kind = shared_async_kind_json();
    let past_the_most = MAX_EXECUTOR_THREADS + 1;
    for (threads, expected) in [
        (None, missing("child_kind.executor_threads")),
        (
            Some(Value::Null),
            wrong_type("child_kind.executor_threads", ExpectedType::WholeNumber),
        ),
        (Some(json!(0)), out_of_bounds("child_kind.executor_threads")),
        (
            Some(json!(past_the_most)),
            out_of_bounds("child_kind.executor_threads"),
        ),
        (
            Some(json!("4")),
            wrong_type("child_kind.executor_threads", ExpectedType::WholeNumber),
        ),
        (
            Some(json!(true)),
            wrong_type("child_kind.executor_threads", ExpectedType::WholeNumber),
        ),
    ] {
        assert_init_refused(&kind_with(&kind, "executor_threads", threads), &expected);
    }
}

#[test]
fn the_least_and_the_most_executor_threads_are_accepted() {
    for threads in [1, MAX_EXECUTOR_THREADS] {
        let kind = kind_with(
            &shared_async_kind_json(),
            "executor_threads",
            Some(json!(threads)),
        );
        let ChildKind::SharedAsync(shared) = decoded_init(&init_meta(&kind)).child_kind else {
            panic!("expected a shared async kind");
        };
        assert_eq!(
            shared.executor_threads,
            ExecutorThreads::new(threads).unwrap()
        );
    }
}

// ---------------------------------------------------------------------------
// The program and the connection of an init frame
// ---------------------------------------------------------------------------

#[test]
fn every_program_field_is_checked() {
    let program = json!({
        "kind": "python",
        "app_locator": "app:app",
        "imports": ["app.tasks"],
        "sys_path_roots": ["/srv"],
        "parent_sys_path": ["/srv"],
        "parent_argv": ["perennial"],
    });
    for (key, value, expected) in [
        (
            "app_locator",
            json!(5),
            wrong_type("program.app_locator", ExpectedType::Text),
        ),
        (
            "imports",
            json!("app.tasks"),
            wrong_type("program.imports", ExpectedType::ListOfText),
        ),
        (
            "imports",
            json!([1]),
            wrong_type("program.imports", ExpectedType::ListOfText),
        ),
        (
            "sys_path_roots",
            json!("/srv"),
            wrong_type("program.sys_path_roots", ExpectedType::ListOfText),
        ),
        (
            "parent_sys_path",
            json!(null),
            wrong_type("program.parent_sys_path", ExpectedType::ListOfText),
        ),
        (
            "parent_argv",
            json!([1]),
            wrong_type("program.parent_argv", ExpectedType::ListOfText),
        ),
    ] {
        let meta = with_field(
            &init_meta(&isolated_kind_json()),
            "program",
            Some(with_field(&program, key, Some(value.clone()))),
        );
        assert_eq!(
            malformed_parent_meta(&meta, b""),
            expected,
            "{key} = {value}"
        );
    }
}

#[test]
fn every_init_field_is_checked() {
    let base = init_meta(&isolated_kind_json());
    let database = |member: &str, value: Value| {
        with_field(
            &base,
            "database",
            Some(with_field(&database_json(), member, Some(value))),
        )
    };
    let cases: Vec<(Value, MalformedFrame)> = vec![
        (
            with_field(&base, "log_level", Some(json!("10"))),
            MalformedFrame::BrokenRule {
                field: "log_level".to_owned(),
                rule: "is not one of debug, info, warning, error, critical",
            },
        ),
        (
            database("database_url", Value::Null),
            wrong_type("database.database_url", ExpectedType::Text),
        ),
        (
            database("connection", json!([])),
            wrong_type("database.connection", ExpectedType::Object),
        ),
        (
            with_field(&base, "process_name", Some(Value::Null)),
            wrong_type("process_name", ExpectedType::Text),
        ),
    ];
    for (meta, expected) in cases {
        assert_eq!(malformed_parent_meta(&meta, b""), expected, "{meta}");
    }
}

// ---------------------------------------------------------------------------
// The two run frames
// ---------------------------------------------------------------------------

/// A shared run frame whose `work` is `work`.
fn shared_run_with_work(work: Value) -> Value {
    with_field(&shared_run_meta(), "work", Some(work))
}

#[test]
fn the_work_of_a_thread_task_is_checked() {
    let below = MIN_TASK_TIMEOUT_MICROS - 1;
    let above = MAX_TASK_TIMEOUT_MICROS + 1;
    let field = "work.timeout_micros";
    for (timeout, expected) in [
        (Some(json!(below)), out_of_bounds(field)),
        (Some(json!(above)), out_of_bounds(field)),
        (
            Some(Value::Null),
            wrong_type(field, ExpectedType::WholeNumber),
        ),
        (
            Some(json!(true)),
            wrong_type(field, ExpectedType::WholeNumber),
        ),
        (None, missing(field)),
    ] {
        let work = with_field(
            &json!({"kind": "thread_task", "timeout_micros": MIN_TASK_TIMEOUT_MICROS}),
            "timeout_micros",
            timeout.clone(),
        );
        assert_eq!(
            malformed_parent_meta(&shared_run_with_work(work), b"{}"),
            expected,
            "{timeout:?}"
        );
    }
}

#[test]
fn every_shared_run_field_is_checked() {
    let meta = shared_run_meta();
    let cases: Vec<(&str, Option<Value>, MalformedFrame)> = vec![
        ("dispatch", None, missing("dispatch")),
        ("dispatch", Some(json!(0)), out_of_bounds("dispatch")),
        ("dispatch", Some(json!(-1)), out_of_bounds("dispatch")),
        ("work", None, missing("work")),
        (
            "work",
            Some(Value::Null),
            wrong_type("work", ExpectedType::Object),
        ),
        (
            "task_id",
            Some(json!("not an id")),
            wrong_type("task_id", ExpectedType::TaskId),
        ),
        (
            "task_id",
            Some(json!(5)),
            wrong_type("task_id", ExpectedType::Text),
        ),
        ("task_id", None, missing("task_id")),
    ];
    for (key, value, expected) in cases {
        assert_eq!(
            malformed_parent_meta(&with_field(&meta, key, value.clone()), b"{}"),
            expected,
            "{key} = {value:?}"
        );
    }
}

#[test]
fn every_run_field_of_both_run_frames_is_checked() {
    let cases: Vec<(&str, Option<Value>, MalformedFrame)> = vec![
        (
            "task_id",
            Some(json!(5)),
            wrong_type("task_id", ExpectedType::Text),
        ),
        (
            "task_name",
            Some(json!(5)),
            wrong_type("task_name", ExpectedType::Text),
        ),
        ("task_name", None, missing("task_name")),
        ("worker_id", Some(json!(0)), out_of_bounds("worker_id")),
        (
            "claim_generation",
            Some(json!(0)),
            out_of_bounds("claim_generation"),
        ),
        (
            "retention_class_id",
            Some(json!(0)),
            out_of_bounds("retention_class_id"),
        ),
        ("origin", Some(json!(0)), out_of_bounds("origin")),
        ("origin", Some(json!(9)), out_of_bounds("origin")),
        (
            "tree_root",
            Some(json!("x")),
            wrong_type("tree_root", ExpectedType::TaskId),
        ),
        (
            "operation_chain_root",
            Some(json!("x")),
            wrong_type("operation_chain_root", ExpectedType::TaskId),
        ),
        (
            "work",
            Some(Value::Null),
            wrong_type("work", ExpectedType::Object),
        ),
        ("run_lease", None, missing("run_lease")),
    ];
    for (key, value, expected) in &cases {
        for meta in [run_meta(), shared_run_meta()] {
            assert_eq!(
                &malformed_parent_meta(&with_field(&meta, key, value.clone()), b"{}"),
                expected,
                "{key} = {value:?} in {}",
                meta["kind"]
            );
        }
    }
}

#[test]
fn a_member_that_the_run_frames_do_not_have_is_refused_as_outside_the_frame() {
    for key in [
        "claimed_at",
        "orphan_self_heal",
        "args_bytes",
        "kwargs_bytes",
        "is_workflow_task",
        "timeout",
    ] {
        for meta in [run_meta(), shared_run_meta()] {
            assert_eq!(
                malformed_parent_meta(&with_field(&meta, key, Some(json!(1))), b"{}"),
                MalformedFrame::UnknownField {
                    field: key.to_owned(),
                },
                "{key} in {}",
                meta["kind"]
            );
        }
    }
}

#[test]
fn a_null_or_missing_begin_time_is_refused_on_each_run_frame() {
    for meta in [run_meta(), shared_run_meta()] {
        assert_eq!(
            malformed_parent_meta(&with_field(&meta, "begun_at", Some(Value::Null)), b"{}"),
            wrong_type("begun_at", ExpectedType::Text),
            "null in {}",
            meta["kind"]
        );
        assert_eq!(
            malformed_parent_meta(&with_field(&meta, "begun_at", None), b"{}"),
            missing("begun_at"),
            "missing in {}",
            meta["kind"]
        );
        assert_eq!(
            malformed_parent_meta(
                &with_field(&meta, "begun_at", Some(json!("yesterday"))),
                b"{}"
            ),
            wrong_type("begun_at", ExpectedType::Rfc3339Time),
            "text in {}",
            meta["kind"]
        );
    }
}

#[test]
fn a_null_attempt_and_a_null_queue_name_are_refused_on_each_run_frame() {
    for meta in [run_meta(), shared_run_meta()] {
        assert_eq!(
            malformed_parent_meta(&with_field(&meta, "attempt", Some(Value::Null)), b"{}"),
            wrong_type("attempt", ExpectedType::WholeNumber),
            "attempt in {}",
            meta["kind"]
        );
        assert_eq!(
            malformed_parent_meta(&with_field(&meta, "queue_name", Some(Value::Null)), b"{}"),
            wrong_type("queue_name", ExpectedType::Text),
            "queue_name in {}",
            meta["kind"]
        );
    }
}

#[test]
fn a_trace_that_is_the_text_no_carrier_is_refused_on_each_run_frame() {
    for meta in [run_meta(), shared_run_meta()] {
        assert_eq!(
            malformed_parent_meta(
                &with_field(&meta, "trace", Some(json!("no_carrier"))),
                b"{}"
            ),
            wrong_type("trace", ExpectedType::Object),
            "{}",
            meta["kind"]
        );
    }
}

#[test]
fn a_malformed_trace_is_refused_on_the_shared_run_frame_as_on_the_isolated_one() {
    let cases: Vec<(Value, MalformedFrame)> = vec![
        (Value::Null, wrong_type("trace", ExpectedType::Object)),
        (
            json!({"kind": "remote"}),
            MalformedFrame::UnknownKind {
                field: "trace.kind".to_owned(),
                kind: BoundedText::cut("remote"),
            },
        ),
        (json!({"kind": "carrier"}), missing("trace.text")),
        (
            json!({"kind": "carrier", "text": 5}),
            wrong_type("trace.text", ExpectedType::Text),
        ),
        (
            json!({"kind": "no_carrier", "text": "{}"}),
            MalformedFrame::UnknownField {
                field: "trace.text".to_owned(),
            },
        ),
        (
            json!({"kind": "carrier", "text": r#"{"a":1}"#}),
            MalformedFrame::BrokenRule {
                field: "trace.text".to_owned(),
                rule: "is not one JSON object of texts",
            },
        ),
    ];
    for (trace, expected) in cases {
        assert_eq!(
            malformed_parent_meta(
                &with_field(&shared_run_meta(), "trace", Some(trace.clone())),
                b"{}"
            ),
            expected,
            "{trace}"
        );
    }
}

/// The three refusals of stored options and the wire kind of each.
fn refusal_cases() -> Vec<(&'static str, &'static str, StoredOptionsRefusal)> {
    let reason = |text: &str| RefusalReason::new(text.to_owned()).unwrap();
    vec![
        (
            "options_unreadable",
            "options are not JSON",
            StoredOptionsRefusal::OptionsUnreadable(reason("options are not JSON")),
        ),
        (
            "value_invalid",
            "timeout_micros is below 1000",
            StoredOptionsRefusal::TimeoutValueInvalid(reason("timeout_micros is below 1000")),
        ),
        (
            "grace_invalid",
            "cancel_grace_micros is not a number",
            StoredOptionsRefusal::CancelGraceInvalid(reason("cancel_grace_micros is not a number")),
        ),
    ]
}

#[test]
fn an_isolated_run_whose_work_is_a_refusal_is_that_refusal_for_each_cause() {
    for (kind, reason, expected) in refusal_cases() {
        let meta = with_field(
            &run_meta(),
            "work",
            Some(json!({"kind": "refusal", "refusal": {"kind": kind, "reason": reason}})),
        );
        match decode_parent_bytes(&framed(&meta.to_string(), b"{}")) {
            Ok(ParentFrame::Run { run, .. }) => {
                assert_eq!(run.work, IsolatedWork::Refusal(expected), "{kind}");
            }
            other => panic!("{kind}: expected a run frame, got {other:?}"),
        }
    }
}

#[test]
fn a_shared_run_whose_work_is_a_refusal_is_that_refusal_for_each_cause() {
    for (kind, reason, expected) in refusal_cases() {
        let meta = shared_run_with_work(
            json!({"kind": "refusal", "refusal": {"kind": kind, "reason": reason}}),
        );
        match decode_parent_bytes(&framed(&meta.to_string(), b"{}")) {
            Ok(ParentFrame::SharedRun { run, .. }) => {
                assert_eq!(run.work, SharedWork::Refusal(expected), "{kind}");
            }
            other => panic!("{kind}: expected a shared run frame, got {other:?}"),
        }
    }
}

// ---------------------------------------------------------------------------
// Frames that are not for the parent decoder, and frames outside their rules
// ---------------------------------------------------------------------------

#[test]
fn a_child_frame_is_refused_by_the_parent_decoder() {
    let ready = encode_child_frame(&ChildFrame::Ready(ReadyFrame {
        pid: ProcessId::new(4242).unwrap(),
        rss: rss(27.25),
    }))
    .unwrap()
    .to_bytes();
    assert_eq!(
        malformed_parent(&ready),
        MalformedFrame::UnknownKind {
            field: "kind".to_owned(),
            kind: BoundedText::cut("ready"),
        },
    );
}

#[test]
fn a_stop_frame_with_a_start_member_is_refused_as_outside_the_frame() {
    assert_eq!(
        malformed_parent(&framed(
            r#"{"kind":"stop","started_at":{"kind":"not_reported"}}"#,
            b""
        )),
        MalformedFrame::UnknownField {
            field: "started_at".to_owned(),
        },
    );
}

#[test]
fn a_result_frame_without_its_start_is_refused() {
    let result = format!(
        r#"{{"kind":"result","task_id":"{T1}","end":{{"kind":"worker_failure","detail":"boom"}},"rss_mb":null,"task_loop":{{"kind":"none"}},"child":"serves_on"}}"#
    );
    assert_eq!(
        malformed_child(&framed(&result, b"")),
        missing("started_at"),
    );
    let shared = format!(
        r#"{{"kind":"shared_result","dispatch":1,"task_id":"{T1}","end":{{"kind":"timed_out"}},"rss_mb":null,"child":"serves_on"}}"#
    );
    assert_eq!(
        malformed_child(&framed(&shared, b"")),
        missing("started_at"),
    );
}

// ---------------------------------------------------------------------------
// The read of a stream of frames
// ---------------------------------------------------------------------------

/// Every frame that `reader` yields for `bytes` read `read_size` bytes at a
/// time, then the end of the stream.
fn frames_at_read_size(bytes: &[u8], read_size: usize) -> Vec<ParentFrame> {
    let mut reader = FrameReader::new();
    let mut frames = Vec::new();
    let mut at = 0;
    loop {
        while let Some(raw) = reader
            .next_frame()
            .expect("the headers are inside the bounds")
        {
            frames.push(decode_parent_frame(&raw.meta, raw.body).expect("a frame decodes"));
        }
        if at == bytes.len() {
            break;
        }
        let count = read_size
            .min(bytes.len() - at)
            .min(reader.read_space().len());
        reader.read_space()[..count].copy_from_slice(&bytes[at..at + count]);
        reader.arrived(count);
        at += count;
    }
    assert!(
        !reader.has_partial_frame(),
        "no byte of a frame is left over"
    );
    frames
}

#[test]
fn an_init_a_run_and_a_stop_frame_come_whole_and_in_order_at_any_read_size() {
    let init = ParentFrame::Init(super::version_three::handler_init());
    let input = r#"{"a":1,"b":[2,3]}"#;
    let mut bytes = encode_parent_frame(&init).unwrap().to_bytes();
    bytes.extend(framed(&run_meta().to_string(), input.as_bytes()));
    bytes.extend(encode_parent_frame(&ParentFrame::Stop).unwrap().to_bytes());
    for read_size in [1, 7, bytes.len()] {
        let frames = frames_at_read_size(&bytes, read_size);
        assert_eq!(frames.len(), 3, "read size {read_size}");
        assert_eq!(frames[0], init, "read size {read_size}");
        match &frames[1] {
            ParentFrame::Run { run, .. } => {
                assert_eq!(run.input.as_str(), input, "read size {read_size}");
            }
            other => panic!("read size {read_size}: expected a run frame, got {other:?}"),
        }
        assert_eq!(frames[2], ParentFrame::Stop, "read size {read_size}");
    }
}

/// The workflow-owned origins (4, 5, 6) root their tree at a workflow run, the
/// other five at a task run. A code outside `1..=8` is a defect, never a task
/// root.
#[test]
fn the_codec_root_of_a_run_frame_follows_the_owner_of_its_origin() {
    use super::super::parent_frames::codec_root_of_origin;
    use perennial_core_model::core::value_codec::CodecRoot;

    let tree = Uuid::from_u128(11);
    for origin in [1, 2, 3, 7, 8] {
        assert_eq!(
            codec_root_of_origin(origin, tree),
            CodecRoot::task_run(tree)
        );
    }
    for origin in [4, 5, 6] {
        assert_eq!(
            codec_root_of_origin(origin, tree),
            CodecRoot::workflow_run(tree)
        );
    }
}

#[test]
#[should_panic(expected = "a run frame has the origin 9, outside 1 to 8")]
fn the_codec_root_of_an_origin_outside_the_stored_codes_is_a_defect() {
    let _root = super::super::parent_frames::codec_root_of_origin(9, Uuid::from_u128(11));
}

/// The metadata of an init frame whose worker serves the one definition
/// `definition`.
fn init_that_serves(definition: &Value) -> Value {
    with_field(
        &init_meta(&shared_thread_kind_json()),
        "served_app",
        Some(json!({"kind": "of_client", "definitions": [definition]})),
    )
}

#[test]
fn a_served_definition_of_each_kind_reads_and_writes_the_same_frame() {
    let fields = json!({"timeout": "0123456789abcdef", "wait targets": "ffffffffffffffff"});
    for definition in [
        json!({"kind": "task", "name": "app.echo", "fields": fields}),
        json!({"kind": "workflow", "name": "order", "fields": fields}),
        json!({"kind": "workflow_version", "name": "order", "version": 2, "fields": fields}),
        json!({"kind": "schedule", "name": "nightly", "fields": {}}),
    ] {
        let init = decoded_init(&init_that_serves(&definition));
        let bytes = encode_parent_frame(&ParentFrame::Init(init.clone()))
            .expect("the frame encodes")
            .to_bytes();
        assert_eq!(decode_parent_bytes(&bytes), Ok(ParentFrame::Init(init)));
        let sent: Value = serde_json::from_slice(&split(&bytes).0).expect("the metadata is JSON");
        assert_eq!(sent["served_app"]["definitions"], json!([definition]));
    }
}

#[test]
fn each_part_of_a_served_definition_is_checked() {
    let task = json!({"kind": "task", "name": "app.echo", "fields": {}});
    let version = json!({"kind": "workflow_version", "name": "order", "version": 1, "fields": {}});
    let broken = |field: &str, rule: &'static str| MalformedFrame::BrokenRule {
        field: field.to_owned(),
        rule,
    };
    let path = |member: &str| format!("served_app.definitions[0].{member}");
    let cases = [
        (with_field(&task, "name", None), missing(&path("name"))),
        (with_field(&task, "fields", None), missing(&path("fields"))),
        (
            with_field(&task, "version", Some(json!(1))),
            MalformedFrame::UnknownField {
                field: path("version"),
            },
        ),
        (
            with_field(&version, "version", Some(json!(32_768))),
            out_of_bounds(&path("version")),
        ),
        (
            with_field(
                &task,
                "fields",
                Some(json!({"worker_name": "0123456789abcdef"})),
            ),
            broken(&path("fields.worker_name"), "is no field of a definition"),
        ),
        (
            with_field(&task, "fields", Some(json!({"timeout": "0123"}))),
            broken(&path("fields.timeout"), "is not 16 hexadecimal digits"),
        ),
    ];
    for (definition, expected) in cases {
        assert_eq!(
            malformed_parent_meta(&init_that_serves(&definition), b""),
            expected,
            "{definition}"
        );
    }
}

#[test]
fn a_definition_that_the_frame_names_twice_is_refused() {
    let task = json!({"kind": "task", "name": "app.echo", "fields": {}});
    let meta = with_field(
        &init_meta(&shared_thread_kind_json()),
        "served_app",
        Some(json!({"kind": "of_client", "definitions": [task, task]})),
    );
    assert_eq!(
        malformed_parent_meta(&meta, b""),
        MalformedFrame::BrokenRule {
            field: "served_app.definitions[1].name".to_owned(),
            rule: "names a definition twice",
        }
    );
}

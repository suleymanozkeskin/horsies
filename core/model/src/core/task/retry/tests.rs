//! Pins of the retry rule.

use super::*;
use crate::catalog::BuiltInCode;
use crate::core::task::options::TaskOptions;
use crate::core::task::TaskOutputLimit;

/// A stored options text with this retry policy object.
fn options_with_policy(policy: &str) -> String {
    format!(r#"{{"task_name": "t", "retry_policy": {policy}}}"#)
}

fn fixed_policy(intervals_micros: &str, retries: u32, jitter_percent: u8) -> String {
    format!(
        r#"{{"max_retries": {retries}, "intervals_micros": {intervals_micros}, "backoff_strategy": "fixed",
            "jitter_percent": {jitter_percent}, "max_delay_micros": null, "retry_for": ["TRANSIENT"]}}"#
    )
}

fn rule_of(policy: &str) -> RetryRule {
    match read_stored_options(Some(&options_with_policy(policy))) {
        StoredOptions::Readable {
            retry: StoredRetry::Policy(rule),
            ..
        } => rule,
        other => panic!("expected a valid policy, got {other:?}"),
    }
}

fn retry_of(options: &str) -> StoredRetry {
    read_stored_options(Some(options)).retry().clone()
}

// --- the codes that a policy retries ---------------------------------------

/// `create` refuses these codes in a policy. A policy that is stored with one
/// of them does not retry it.
#[test]
fn a_stored_policy_retries_no_built_in_code_that_no_policy_can_name() {
    let naming = |code: &str| {
        rule_of(&fixed_policy("[1000000]", 1, 0).replace("TRANSIENT", code)).names_code(code)
    };

    for code in BuiltInCode::ALL {
        assert_eq!(
            naming(code.as_str()),
            code.is_retryable_by_policy(),
            "{code:?}"
        );
    }
    assert!(naming("TRANSIENT"));
}

// --- stored options -------------------------------------------------------

#[test]
fn no_options_read_as_no_timeout_and_no_policy() {
    assert_eq!(
        read_stored_options(None),
        StoredOptions::Readable {
            timeout: StoredTimeout::NoTimeout,
            cancel_grace: StoredCancelGrace::NotStored,
            retry: StoredRetry::NoPolicy,
            output_limit: OutputLimit::OF_NO_DECLARATION,
        }
    );
}

/// No writer stores an empty options text, so a stored one is corrupt data,
/// not "no options". Python `read_stored_timeout` and
/// `read_stored_retry_policy` refuse it with this reason (`loads_json`
/// refuses an empty text).
#[test]
fn an_empty_text_is_unreadable_and_refuses_the_run_with_python_s_reason() {
    let reason = "stored task_options do not parse: JSON parse failed: the text is empty";

    let options = read_stored_options(Some(""));

    assert_eq!(
        options,
        StoredOptions::Unreadable {
            reason: reason.to_owned()
        }
    );
    assert_eq!(options.run_permit(), RunPermit::Refuse(reason.to_owned()));
    assert_eq!(options.retry(), &StoredRetry::NoPolicy);
    assert_eq!(options.cancel_grace(), StoredCancelGrace::NotStored);
}

#[test]
fn text_that_does_not_parse_is_unreadable_and_refuses_the_run() {
    let options = read_stored_options(Some("{"));
    assert!(matches!(options, StoredOptions::Unreadable { .. }));
    assert!(matches!(options.run_permit(), RunPermit::Refuse(_)));
    assert_eq!(options.retry(), &StoredRetry::NoPolicy);
}

#[test]
fn text_that_is_not_an_object_is_unreadable() {
    for text in ["[]", "3", "\"x\"", "null", "true"] {
        assert!(
            matches!(
                read_stored_options(Some(text)),
                StoredOptions::Unreadable { .. }
            ),
            "{text} must be unreadable"
        );
    }
}

#[test]
fn a_timeout_inside_the_bounds_is_the_run_limit() {
    // 1_000_500 is a length with a part below one millisecond: it is valid.
    for micros in [
        MIN_TASK_TIMEOUT_MICROS,
        1_000_500,
        2_000_000,
        MAX_TASK_TIMEOUT_MICROS,
    ] {
        let options = read_stored_options(Some(&format!(r#"{{"timeout_micros": {micros}}}"#)));
        assert_eq!(
            options.run_permit(),
            RunPermit::RunWithTimeout(Duration::from_micros(micros))
        );
    }
}

#[test]
fn a_missing_or_null_timeout_runs_without_a_limit() {
    for text in [r#"{"task_name": "t"}"#, r#"{"timeout_micros": null}"#] {
        assert_eq!(
            read_stored_options(Some(text)).run_permit(),
            RunPermit::RunWithoutTimeout
        );
    }
}

fn not_an_int(found: NotAnInt) -> TimeoutRefusal {
    TimeoutRefusal::NotAnInteger { found }
}

#[test]
fn a_timeout_outside_its_rule_refuses_the_run() {
    let cases = [
        (
            r#"{"timeout_micros": 999999}"#,
            TimeoutRefusal::BelowMinimum,
        ),
        (r#"{"timeout_micros": -1}"#, TimeoutRefusal::BelowMinimum),
        (
            r#"{"timeout_micros": 4294967295001}"#,
            TimeoutRefusal::AboveMaximum,
        ),
        (r#"{"timeout_micros": 2000.5}"#, not_an_int(NotAnInt::Float)),
        (r#"{"timeout_micros": 2000.0}"#, not_an_int(NotAnInt::Float)),
        (r#"{"timeout_micros": 1e3}"#, not_an_int(NotAnInt::Float)),
        (r#"{"timeout_micros": "2000"}"#, not_an_int(NotAnInt::Str)),
        (r#"{"timeout_micros": true}"#, not_an_int(NotAnInt::Bool)),
        (r#"{"timeout_micros": [2000]}"#, not_an_int(NotAnInt::List)),
        (r#"{"timeout_micros": {}}"#, not_an_int(NotAnInt::Dict)),
        // An int of any size is compared with the bounds, as Python compares it.
        (
            r#"{"timeout_micros": 18446744073709551616}"#,
            TimeoutRefusal::AboveMaximum,
        ),
        (
            r#"{"timeout_micros": -18446744073709551616}"#,
            TimeoutRefusal::BelowMinimum,
        ),
    ];
    for (text, refusal) in cases {
        let options = read_stored_options(Some(text));
        assert_eq!(
            options,
            StoredOptions::Readable {
                timeout: StoredTimeout::Invalid(refusal),
                cancel_grace: StoredCancelGrace::NotStored,
                retry: StoredRetry::NoPolicy,
                output_limit: OutputLimit::OF_NO_DECLARATION,
            },
            "{text}"
        );
        assert!(
            matches!(options.run_permit(), RunPermit::Refuse(_)),
            "{text}"
        );
    }
}

/// Python `_timeout_value`: the text of each timeout refusal.
#[test]
fn each_timeout_refusal_has_python_s_text() {
    let cases = [
        (
            not_an_int(NotAnInt::Float),
            "stored timeout_micros is a float, not an int",
        ),
        (
            not_an_int(NotAnInt::Bool),
            "stored timeout_micros is a bool, not an int",
        ),
        (
            not_an_int(NotAnInt::Str),
            "stored timeout_micros is a str, not an int",
        ),
        (
            not_an_int(NotAnInt::List),
            "stored timeout_micros is a list, not an int",
        ),
        (
            not_an_int(NotAnInt::Dict),
            "stored timeout_micros is a dict, not an int",
        ),
        (
            TimeoutRefusal::BelowMinimum,
            "stored timeout_micros is below 1000000 microseconds",
        ),
        (
            TimeoutRefusal::AboveMaximum,
            "stored timeout_micros is above the limit of 4294967295000 microseconds (about 49.7 days)",
        ),
    ];
    for (refusal, text) in cases {
        assert_eq!(timeout_refusal_message(refusal), text);
    }
}

/// Python `read_stored_timeout` and `read_stored_retry_policy`: the reason of
/// a text that `loads_json` refuses, and of a JSON value that is not an
/// object. The texts after `JSON parse failed: ` are those of `loads_json`
/// (`core::codec::python_loads`). The dispatch read and the retry limit of
/// enqueue give one reason for each text, an empty text included.
#[test]
fn an_unreadable_text_has_python_s_reason() {
    let cases = [
        (
            "",
            "stored task_options do not parse: JSON parse failed: the text is empty",
        ),
        (
            "{",
            "stored task_options do not parse: JSON parse failed: Expecting property name \
             enclosed in double quotes: line 1 column 2 (char 1)",
        ),
        (
            " ",
            "stored task_options do not parse: JSON parse failed: Expecting value: line 1 \
             column 2 (char 1)",
        ),
        (
            r#"{"a":1,"a":2}"#,
            "stored task_options do not parse: JSON parse failed: JSON object repeats a key",
        ),
        (
            r#"{"timeout_micros": NaN}"#,
            "stored task_options do not parse: JSON parse failed: Non-standard JSON constant \
             is not allowed: NaN",
        ),
        ("[1]", "stored task_options are a JSON list, not an object"),
        (
            "null",
            "stored task_options are a JSON NoneType, not an object",
        ),
        (
            r#""x""#,
            "stored task_options are a JSON str, not an object",
        ),
        ("1", "stored task_options are a JSON int, not an object"),
        ("1.5", "stored task_options are a JSON float, not an object"),
        ("true", "stored task_options are a JSON bool, not an object"),
    ];
    for (text, reason) in cases {
        let options = read_stored_options(Some(text));
        assert_eq!(
            options,
            StoredOptions::Unreadable {
                reason: reason.to_owned()
            },
            "{text}"
        );
        assert_eq!(options.run_permit(), RunPermit::Refuse(reason.to_owned()));
        assert_eq!(
            stored_max_retries(Some(text)),
            Err(RetryLimitRefused::UnreadableOptions {
                reason: reason.to_owned()
            }),
            "{text}"
        );
    }
}

/// Python reads an int literal of up to 4300 digits in any member; the
/// timeout is compared with its bounds, and a member that is not read stays
/// unread. An int of 4301 digits makes the text unreadable.
#[test]
fn a_long_int_reads_in_any_member() {
    let long = "9".repeat(400);
    let other = read_stored_options(Some(&format!(
        r#"{{"other": {long}, "timeout_micros": 2000000}}"#
    )));
    assert_eq!(
        other.run_permit(),
        RunPermit::RunWithTimeout(Duration::from_secs(2))
    );
    let above = read_stored_options(Some(&format!(r#"{{"timeout_micros": {long}}}"#)));
    assert_eq!(
        above.run_permit(),
        RunPermit::Refuse(
            "stored timeout_micros is above the limit of 4294967295000 microseconds (about 49.7 days)"
                .to_owned()
        )
    );
    let below = read_stored_options(Some(&format!(r#"{{"timeout_micros": -{long}}}"#)));
    assert_eq!(
        below.run_permit(),
        RunPermit::Refuse("stored timeout_micros is below 1000000 microseconds".to_owned())
    );
    let too_long = "9".repeat(4301);
    assert_eq!(
        read_stored_options(Some(&format!(r#"{{"other": {too_long}}}"#))).run_permit(),
        RunPermit::Refuse(
            "stored task_options do not parse: JSON parse failed: Exceeds the limit (4300 \
             digits) for integer string conversion: value has 4301 digits; use \
             sys.set_int_max_str_digits() to increase the limit"
                .to_owned()
        )
    );
}

/// Python `test_a_refused_timeout_retries_until_max_retries_when_asked`: a
/// refused timeout does not hide a policy that fits its rule.
#[test]
fn a_refused_timeout_keeps_a_valid_retry_policy() {
    let text = format!(
        r#"{{"timeout_micros": 4294967295001, "retry_policy": {}}}"#,
        fixed_policy("[1000000, 1000000]", 2, 0)
    );
    let options = read_stored_options(Some(&text));
    assert!(matches!(options.run_permit(), RunPermit::Refuse(_)));
    assert!(matches!(options.retry(), StoredRetry::Policy(_)));
}

#[test]
fn a_valid_policy_reads_as_a_rule() {
    let rule = rule_of(&fixed_policy("[60000000, 300000000, 900000000]", 3, 25));
    assert_eq!(
        &*rule.intervals_micros,
        &[60_000_000, 300_000_000, 900_000_000]
    );
    assert_eq!(rule.backoff, Backoff::Fixed);
    assert_eq!(rule.jitter_percent, 25);
    assert_eq!(rule.delay_cap, DelayCap::Uncapped);
    assert_eq!(&*rule.retry_for, &["TRANSIENT".to_owned()]);

    // Single constant delay for fixed policy with >1 retries, sub-second, and >1 day.
    let constant = rule_of(&fixed_policy("[1500000]", 5, 10));
    assert_eq!(constant.max_retries, 5);
    assert_eq!(&*constant.intervals_micros, &[1_500_000]);
    assert_eq!(constant.jitter_percent, 10);

    let two_days = rule_of(&fixed_policy("[172800000000]", 2, 0));
    assert_eq!(&*two_days.intervals_micros, &[172_800_000_000]);
}

#[test]
fn a_policy_outside_its_rule_refuses_the_run_and_cannot_retry() {
    let cases = [
        // retry_for is required and non-empty.
        r#"{"max_retries": 1, "intervals_micros": [1000000], "backoff_strategy": "fixed", "jitter_percent": 0}"#,
        r#"{"max_retries": 1, "intervals_micros": [1000000], "backoff_strategy": "fixed", "jitter_percent": 0,
            "retry_for": []}"#,
        // Codes are text: the tagged built-in object is not a stored code.
        r#"{"max_retries": 1, "intervals_micros": [1000000], "backoff_strategy": "fixed", "jitter_percent": 0,
            "retry_for": [{"__builtin_task_code__": "TASK_TIMEOUT"}]}"#,
        // Empty interval list, float, below 1 second floor.
        r#"{"max_retries": 1, "intervals_micros": [], "backoff_strategy": "fixed", "jitter_percent": 0,
            "retry_for": ["X"]}"#,
        r#"{"max_retries": 1, "intervals_micros": [1000000.5], "backoff_strategy": "fixed", "jitter_percent": 0,
            "retry_for": ["X"]}"#,
        r#"{"max_retries": 1, "intervals_micros": [999999], "backoff_strategy": "fixed", "jitter_percent": 0,
            "retry_for": ["X"]}"#,
        // A strategy that is not fixed or exponential.
        r#"{"max_retries": 1, "intervals_micros": [1000000], "backoff_strategy": "linear", "jitter_percent": 0,
            "retry_for": ["X"]}"#,
        // Fixed: 1 interval or one interval per retry. Exponential: one base interval.
        r#"{"max_retries": 3, "intervals_micros": [1000000, 2000000], "backoff_strategy": "fixed", "jitter_percent": 0,
            "retry_for": ["X"]}"#,
        r#"{"max_retries": 2, "intervals_micros": [1000000, 2000000], "backoff_strategy": "exponential",
            "jitter_percent": 0, "retry_for": ["X"]}"#,
        // jitter_percent 0..=100, bool not allowed.
        r#"{"max_retries": 1, "intervals_micros": [1000000], "backoff_strategy": "fixed",
            "jitter_percent": 101, "retry_for": ["X"]}"#,
        r#"{"max_retries": 1, "intervals_micros": [1000000], "backoff_strategy": "fixed",
            "jitter_percent": -1, "retry_for": ["X"]}"#,
        r#"{"max_retries": 1, "intervals_micros": [1000000], "backoff_strategy": "fixed",
            "jitter_percent": true, "retry_for": ["X"]}"#,
        // max_retries 1..=32766, max_delay_micros positive, no extra keys.
        r#"{"max_retries": 0, "intervals_micros": [1000000], "backoff_strategy": "exponential",
            "jitter_percent": 0, "retry_for": ["X"]}"#,
        r#"{"max_retries": 32767, "intervals_micros": [1000000], "backoff_strategy": "exponential",
            "jitter_percent": 0, "retry_for": ["X"]}"#,
        r#"{"max_retries": 1, "intervals_micros": [1000000], "backoff_strategy": "exponential",
            "jitter_percent": 0, "max_delay_micros": 0, "retry_for": ["X"]}"#,
        r#"{"max_retries": 1, "intervals_micros": [1000000], "backoff_strategy": "exponential",
            "jitter_percent": 0, "retry_for": ["X"], "extra": 1}"#,
        // Old seconds/bool keys refused.
        r#"{"max_retries": 1, "intervals_seconds": [1], "backoff_strategy": "fixed", "jitter": false,
            "retry_for": ["X"]}"#,
        // A policy that is not an object.
        r#"[1, 2]"#,
    ];
    for policy in cases {
        let options = read_stored_options(Some(&options_with_policy(policy)));
        assert!(
            matches!(options.retry(), StoredRetry::Invalid { .. }),
            "{policy} must be refused"
        );
        assert!(
            matches!(options.run_permit(), RunPermit::Refuse(_)),
            "{policy} must refuse the run"
        );
        assert_eq!(
            admit_retry(0, 3, options.retry(), Some("X")),
            RetryAdmission::NoPolicy
        );
    }
}

#[test]
fn a_key_the_policy_leaves_out_takes_the_field_default() {
    let defaults = rule_of(r#"{"retry_for": ["X"]}"#);
    assert_eq!(defaults.max_retries, 3);
    assert_eq!(
        &*defaults.intervals_micros,
        &[60_000_000, 300_000_000, 900_000_000]
    );
    assert_eq!(defaults.backoff, Backoff::Fixed);
    assert_eq!(defaults.jitter_percent, 0);
    assert_eq!(defaults.delay_cap, DelayCap::Uncapped);

    let partial =
        rule_of(r#"{"max_retries": 1, "intervals_micros": [5000000], "retry_for": ["X"]}"#);
    assert_eq!(partial.max_retries, 1);
    assert_eq!(&*partial.intervals_micros, &[5_000_000]);
    assert_eq!(partial.backoff, Backoff::Fixed);
    assert_eq!(partial.jitter_percent, 0);
}

#[test]
fn a_null_value_is_not_a_left_out_key() {
    for key in [
        "max_retries",
        "intervals_micros",
        "backoff_strategy",
        "jitter_percent",
    ] {
        let policy = format!(r#"{{"{key}": null, "retry_for": ["X"]}}"#);
        assert!(
            matches!(
                retry_of(&options_with_policy(&policy)),
                StoredRetry::Invalid { .. }
            ),
            "{policy}"
        );
    }
    let no_cap = rule_of(
        r#"{"max_retries": 1, "intervals_micros": [5000000], "max_delay_micros": null,
            "retry_for": ["X"]}"#,
    );
    assert_eq!(no_cap.delay_cap, DelayCap::Uncapped);
}

#[test]
fn each_retry_for_code_must_be_an_error_code_text() {
    let policy = |code: &str| {
        format!(
            r#"{{"max_retries": 1, "intervals_micros": [5000000], "retry_for": ["X", {}]}}"#,
            serde_json::Value::from(code)
        )
    };
    for refused in [
        "",
        "x",
        "lower_case",
        "MyError",
        "1ABC",
        "A-B",
        "AB ",
        "WORKFLOW_STOPPED",
    ] {
        assert!(
            matches!(
                retry_of(&options_with_policy(&policy(refused))),
                StoredRetry::Invalid { .. }
            ),
            "{refused:?} must be refused"
        );
    }
    for accepted in ["A", "RATE_LIMITED", "E2E_42", "TASK_TIMEOUT", "MY_ERROR"] {
        assert_eq!(
            &*rule_of(&policy(accepted)).retry_for,
            &["X".to_owned(), accepted.to_owned()]
        );
    }
}

#[test]
fn a_delay_cap_above_the_u32_range_reads() {
    let rule = rule_of(
        r#"{"max_retries": 1, "intervals_micros": [5000000], "max_delay_micros": 5000000000000000,
            "retry_for": ["X"]}"#,
    );
    assert_eq!(rule.delay_cap, DelayCap::AtMost(5_000_000_000_000_000));
}

#[test]
fn every_refusal_starts_with_python_s_text() {
    let not_objects = [
        (r#""text""#, "str"),
        ("[1, 2]", "list"),
        ("5", "int"),
        ("1.5", "float"),
        ("true", "bool"),
    ];
    for (policy, python_type) in not_objects {
        let options = read_stored_options(Some(&options_with_policy(policy)));
        let expected = format!(
            "stored retry_policy does not validate: retry_policy is not an object: {python_type}"
        );
        assert_eq!(
            options.retry(),
            &StoredRetry::Invalid {
                reason: expected.clone()
            }
        );
        assert_eq!(options.run_permit(), RunPermit::Refuse(expected));
    }
    for policy in [
        r#"{"max_retries": 2, "intervals_micros": [], "backoff_strategy": "fixed", "jitter_percent": 0,
            "retry_for": ["X"]}"#,
        r#"{"max_retries": 2, "intervals_micros": [5000000, 10000000], "backoff_strategy": "quadratic",
            "jitter_percent": 0, "retry_for": ["X"]}"#,
        r#"{"max_retries": 3, "intervals_micros": [5000000, 10000000], "backoff_strategy": "fixed",
            "jitter_percent": 0, "retry_for": ["X"]}"#,
        r#"{"max_retries": 1, "intervals_micros": [5000000], "retry_for": ["x"]}"#,
        r#"{"max_retries": 1, "intervals_micros": [5000000], "retry_for": ["X"], "extra": 1}"#,
    ] {
        match read_stored_options(Some(&options_with_policy(policy))).run_permit() {
            RunPermit::Refuse(reason) => assert!(
                reason.starts_with("stored retry_policy does not validate: "),
                "{policy}: {reason}"
            ),
            other => panic!("{policy} must refuse the run, got {other:?}"),
        }
    }
}

#[test]
fn a_top_level_retry_for_is_not_a_policy() {
    let retry = retry_of(r#"{"retry_for": ["TRANSIENT"]}"#);
    assert_eq!(retry, StoredRetry::NoPolicy);
    assert_eq!(
        admit_retry(0, 3, &retry, Some("TRANSIENT")),
        RetryAdmission::NoPolicy
    );
}

// --- admission ------------------------------------------------------------

fn transient_retry() -> StoredRetry {
    retry_of(&options_with_policy(&fixed_policy(
        "[1000000, 1000000, 1000000]",
        3,
        0,
    )))
}

#[test]
fn a_listed_code_with_retries_left_is_admitted() {
    let retry = transient_retry();
    assert!(matches!(
        admit_retry(0, 3, &retry, Some("TRANSIENT")),
        RetryAdmission::Admitted(_)
    ));
    assert!(matches!(
        admit_retry(2, 3, &retry, Some("TRANSIENT")),
        RetryAdmission::Admitted(_)
    ));
}

#[test]
fn spent_retries_are_not_admitted() {
    let retry = transient_retry();
    assert_eq!(
        admit_retry(3, 3, &retry, Some("TRANSIENT")),
        RetryAdmission::RetriesSpent
    );
    assert_eq!(
        admit_retry(0, 0, &retry, Some("TRANSIENT")),
        RetryAdmission::RetriesSpent
    );
}

#[test]
fn a_code_the_policy_does_not_list_is_not_admitted() {
    let retry = transient_retry();
    for code in [Some("OTHER"), Some(""), None] {
        assert_eq!(
            admit_retry(0, 3, &retry, code),
            RetryAdmission::CodeNotListed,
            "{code:?}"
        );
    }
}

/// A body that returned runs again only when the policy names the code of its
/// stuck end path: the codes of a timeout do not name it.
#[test]
fn a_policy_of_the_timeout_codes_does_not_run_a_returned_body_again() {
    let policy = |codes: &str| {
        StoredRetry::Policy(rule_of(&format!(
            r#"{{"max_retries": 3, "intervals_micros": [1000000], "retry_for": [{codes}]}}"#
        )))
    };
    let stuck_after_return = Some(BuiltInCode::TaskStuckAfterReturn.as_str());

    let timeouts = policy(r#""TASK_TIMEOUT", "TASK_STUCK""#);
    assert_eq!(
        admit_retry(0, 3, &timeouts, stuck_after_return),
        RetryAdmission::CodeNotListed
    );

    let by_name = policy(r#""TASK_STUCK_AFTER_RETURN""#);
    assert!(matches!(
        admit_retry(0, 3, &by_name, stuck_after_return),
        RetryAdmission::Admitted(_)
    ));
}

#[test]
fn no_policy_is_not_admitted() {
    assert_eq!(
        admit_retry(0, 3, &StoredRetry::NoPolicy, Some("TRANSIENT")),
        RetryAdmission::NoPolicy
    );
}

/// The reaper and the worker use one rule, and a built-in
/// code is compared by its value. A policy that names `ATTEMPT_CRASHED_ITS_CHILD_PROCESS`
/// admits the reaper's crash retry.
#[test]
fn a_built_in_code_is_compared_by_its_value() {
    let policy = r#"{"max_retries": 2, "intervals_micros": [5000000], "backoff_strategy": "exponential",
        "jitter_percent": 0, "retry_for": ["ATTEMPT_CRASHED_ITS_CHILD_PROCESS", "TASK_TIMEOUT"]}"#;
    let retry = retry_of(&options_with_policy(policy));
    let crashed = crate::core::task::error::TaskErrorCode::from_built_in_code(
        crate::catalog::BuiltInCode::AttemptCrashedItsChildProcess,
    )
    .to_string();
    assert_eq!(crashed, "ATTEMPT_CRASHED_ITS_CHILD_PROCESS");
    assert!(matches!(
        admit_retry(0, 2, &retry, Some(&crashed)),
        RetryAdmission::Admitted(_)
    ));
    let timed_out = crate::core::task::error::TaskErrorCode::from(
        crate::core::task::error::OutcomeCode::TaskTimeout,
    )
    .to_string();
    assert!(matches!(
        admit_retry(0, 2, &retry, Some(&timed_out)),
        RetryAdmission::Admitted(_)
    ));
}

// --- delay ----------------------------------------------------------------

#[test]
fn fixed_backoff_uses_the_interval_of_the_attempt_and_clamps_to_the_last() {
    let rule = rule_of(&fixed_policy("[60000000, 300000000, 900000000]", 3, 0));
    assert_eq!(rule.retry_delay(1), Duration::from_secs(60));
    assert_eq!(rule.retry_delay(2), Duration::from_secs(300));
    assert_eq!(rule.retry_delay(3), Duration::from_secs(900));
    assert_eq!(rule.retry_delay(4), Duration::from_secs(900));

    // Constant sub-second fixed delay and >1 day fixed delay.
    let sub = rule_of(&fixed_policy("[1500000]", 4, 0));
    assert_eq!(sub.retry_delay(1), Duration::from_millis(1_500));
    assert_eq!(sub.retry_delay(4), Duration::from_millis(1_500));

    let two_days = rule_of(&fixed_policy("[172800000000]", 2, 0));
    assert_eq!(two_days.retry_delay(1), Duration::from_secs(2 * 86_400));
}

#[test]
fn exponential_backoff_doubles_the_base_interval() {
    let rule = rule_of(
        r#"{"max_retries": 5, "intervals_micros": [1500000], "backoff_strategy": "exponential",
            "jitter_percent": 0, "retry_for": ["X"]}"#,
    );
    assert_eq!(rule.retry_delay(1), Duration::from_millis(1_500));
    assert_eq!(rule.retry_delay(2), Duration::from_secs(3));
    assert_eq!(rule.retry_delay(3), Duration::from_secs(6));
    assert_eq!(
        rule.retry_delay(18),
        Duration::from_millis(1_500 * (1 << 17))
    );
}

#[test]
fn no_delay_is_above_the_maximum_at_any_jitter() {
    // A base of 30 s that doubles up to 100 s, with the largest jitter and with a small one.
    for percent in [100_u8, 25] {
        let rule = rule_of(&format!(
            r#"{{"max_retries": 32766, "intervals_micros": [30000000], "backoff_strategy": "exponential",
                "jitter_percent": {percent}, "max_delay_micros": 100000000, "retry_for": ["X"]}}"#
        ));
        let maximum = Duration::from_secs(100);
        // Retry 1 waits 30 s, retry 2 waits 60 s, and each later one waits the maximum.
        for retry in [1, 2, 3, 10, 32_766] {
            for fraction in [0.0, 0.25, 0.5, 0.75, 1.0, f64::NAN] {
                let delay = rule.retry_delay_with_jitter(retry, fraction);
                assert!(
                    delay <= maximum,
                    "retry {retry}, {percent} percent at {fraction}: {delay:?}"
                );
            }
            let drawn = rule.retry_delay(retry);
            assert!(
                drawn <= maximum,
                "retry {retry}, {percent} percent: {drawn:?}"
            );
        }
        assert_eq!(rule.retry_delay_with_jitter(3, 1.0), maximum);
    }
}

#[test]
fn a_delay_at_the_maximum_spreads_below_it_and_the_floor_is_last() {
    let rule = rule_of(
        r#"{"max_retries": 32766, "intervals_micros": [30000000], "backoff_strategy": "exponential",
            "jitter_percent": 25, "max_delay_micros": 100000000, "retry_for": ["X"]}"#,
    );
    // Retry 10 has the base 30 * 512 = 15,360 s, above the maximum of 100 s: the range is 75 s to 100 s.
    for (fraction, expected) in [(0.0, 75_000), (0.5, 87_500), (1.0, 100_000)] {
        assert_eq!(
            rule.retry_delay_with_jitter(10, fraction),
            Duration::from_millis(expected)
        );
    }
    // Retry 2 has the base 60 s: its range of 45 s to 75 s does not meet the maximum.
    for (fraction, expected) in [(0.0, 45), (0.5, 60), (1.0, 75)] {
        assert_eq!(
            rule.retry_delay_with_jitter(2, fraction),
            Duration::from_secs(expected)
        );
    }

    // The floor of 1 s holds when the jitter goes below it.
    let small = rule_of(
        r#"{"max_retries": 3, "intervals_micros": [1200000], "backoff_strategy": "exponential",
            "jitter_percent": 50, "max_delay_micros": 1200000, "retry_for": ["X"]}"#,
    );
    for (fraction, expected) in [(0.0, 1_000), (0.5, 1_000), (1.0, 1_200)] {
        assert_eq!(
            small.retry_delay_with_jitter(1, fraction),
            Duration::from_millis(expected)
        );
    }
}

#[test]
fn jitter_varies_symmetrically_around_the_base() {
    let rule = rule_of(&fixed_policy("[100000000]", 1, 25));
    assert_eq!(
        rule.retry_delay_with_jitter(1, 0.0),
        Duration::from_secs(75)
    );
    assert_eq!(
        rule.retry_delay_with_jitter(1, 0.5),
        Duration::from_secs(100)
    );
    assert_eq!(
        rule.retry_delay_with_jitter(1, 1.0),
        Duration::from_secs(125)
    );
    let mut below = false;
    let mut above = false;
    for _ in 0..200 {
        let delay = rule.retry_delay(1);
        assert!(
            (Duration::from_secs(75)..=Duration::from_secs(125)).contains(&delay),
            "{delay:?}"
        );
        if delay < Duration::from_secs(100) {
            below = true;
        }
        if delay > Duration::from_secs(100) {
            above = true;
        }
    }
    assert!(
        below && above,
        "symmetric jitter must produce delays both below and above base"
    );
}

#[test]
fn the_delay_is_at_least_one_second() {
    let rule = rule_of(&fixed_policy("[1000000]", 1, 0));
    assert_eq!(rule.retry_delay(1), Duration::from_secs(1));
    let jittered = rule_of(&fixed_policy("[1000000]", 1, 100));
    assert_eq!(
        jittered.retry_delay_with_jitter(1, 0.0),
        Duration::from_secs(1)
    );
    assert_eq!(
        jittered.retry_delay_with_jitter(1, 1.0),
        Duration::from_secs(2)
    );
    for _ in 0..200 {
        let delay = jittered.retry_delay(1);
        assert!(
            (Duration::from_secs(1)..=Duration::from_secs(2)).contains(&delay),
            "{delay:?}"
        );
    }
}

// --- stored retry limit ----------------------------------------------------

#[test]
fn options_without_a_policy_store_zero_retries() {
    for text in [
        None,
        Some("{}"),
        Some(r#"{"queue": "default"}"#),
        Some(r#"{"retry_policy": null, "timeout_micros": null}"#),
    ] {
        assert_eq!(stored_max_retries(text), Ok(0), "{text:?}");
    }
}

#[test]
fn a_policy_that_fits_the_rule_stores_its_limit() {
    for (policy, limit) in [
        (fixed_policy("[60000000]", 1, 25), 1),
        (fixed_policy("[60000000, 300000000, 900000000]", 3, 0), 3),
        (fixed_policy("[1500000]", 10, 50), 10),
        (
            r#"{"max_retries": 32766, "intervals_micros": [30000000], "backoff_strategy": "exponential",
                "jitter_percent": 25, "retry_for": ["X"]}"#
                .to_owned(),
            32_766,
        ),
    ] {
        assert_eq!(
            stored_max_retries(Some(&options_with_policy(&policy))),
            Ok(limit),
            "{policy}"
        );
    }
}

#[test]
fn options_that_do_not_parse_or_are_not_an_object_are_refused() {
    for text in ["not json", "{", "[]", "3", "\"x\"", "null"] {
        assert!(
            matches!(
                stored_max_retries(Some(text)),
                Err(RetryLimitRefused::UnreadableOptions { .. })
            ),
            "{text}"
        );
    }
}

#[test]
fn a_policy_that_does_not_fit_the_rule_is_refused_not_guessed() {
    let exponential = |max_retries: &str| {
        format!(
            r#"{{"max_retries": {max_retries}, "intervals_micros": [60000000], "backoff_strategy": "exponential",
                "jitter_percent": 25, "retry_for": ["X"]}}"#
        )
    };
    let refused = [
        r#"{"backoff_strategy": "exponential"}"#.to_owned(),
        r#"{"max_retries": 5}"#.to_owned(),
        exponential("\"5\""),
        exponential("3.5"),
        exponential("true"),
        exponential("0"),
        exponential("-1"),
        exponential("32767"),
        r#"5"#.to_owned(),
        r#"[3]"#.to_owned(),
        r#"{"max_retries": 2, "intervals_micros": [60000000, 60000000], "backoff_strategy": "fixed",
            "jitter_percent": 25, "retry_for": []}"#
            .to_owned(),
        r#"{"max_retries": 2, "intervals_micros": [60000000, 60000000], "backoff_strategy": "fixed",
            "jitter_percent": 25, "retry_for": ["X"], "extra": 1}"#
            .to_owned(),
    ];
    for policy in refused {
        assert!(
            matches!(
                stored_max_retries(Some(&options_with_policy(&policy))),
                Err(RetryLimitRefused::InvalidPolicy { .. })
            ),
            "{policy}"
        );
    }
}

/// The refusal is Python's `InvalidRetryPolicy.detail`, with no prefix: the
/// send writes `task_options refused for <task>: <detail>`, as Python's
/// enqueue does (`clients/python/perennial/core/brokers/postgres.py:463-469`). The
/// dispatch refusal adds the prefix (`stored retry_policy does not
/// validate: `).
#[test]
fn the_refusal_is_python_s_detail() {
    let options = options_with_policy(r#"{"max_retries": 5}"#);
    let refusal = stored_max_retries(Some(&options)).expect_err("a partial policy is refused");
    assert_eq!(refusal.to_string(), "retry_for: Field required [missing]");
    assert_eq!(
        read_stored_options(Some(&options)).run_permit(),
        RunPermit::Refuse(
            "stored retry_policy does not validate: retry_for: Field required [missing]".to_owned()
        )
    );
}

// --- stored cancel grace ---------------------------------------------------

#[test]
fn a_cancel_grace_inside_the_bounds_is_kept() {
    for micros in [
        MIN_CANCEL_GRACE_MICROS,
        1_500,
        1_000_000,
        5_184_000_000_000,
        MAX_CANCEL_GRACE_MICROS,
    ] {
        let options = read_stored_options(Some(&format!(r#"{{"cancel_grace_micros": {micros}}}"#)));
        assert_eq!(
            options.cancel_grace(),
            StoredCancelGrace::Grace(Duration::from_micros(micros))
        );
    }
    assert_eq!(
        read_stored_options(Some(r#"{"cancel_grace_micros": null}"#)).cancel_grace(),
        StoredCancelGrace::NotStored
    );
}

/// Python `shared_async_grace_error`: each refusal and its text.
#[test]
fn a_cancel_grace_outside_its_rule_is_refused_with_python_text() {
    let cases = [
        (
            r#"{"cancel_grace_micros": 0}"#,
            GraceRefusal::BelowMinimum,
            "stored cancel_grace_micros is below 1 microseconds",
        ),
        (
            r#"{"cancel_grace_micros": -5}"#,
            GraceRefusal::BelowMinimum,
            "stored cancel_grace_micros is below 1 microseconds",
        ),
        (
            r#"{"cancel_grace_micros": 9223372036854775808}"#,
            GraceRefusal::AboveMaximum,
            "stored cancel_grace_micros is above 9223372036854775807 microseconds",
        ),
        (
            r#"{"cancel_grace_micros": true}"#,
            GraceRefusal::NotAnInteger {
                found: NotAnInt::Bool,
            },
            "stored cancel_grace_micros is a bool, not an int",
        ),
        (
            r#"{"cancel_grace_micros": 500.5}"#,
            GraceRefusal::NotAnInteger {
                found: NotAnInt::Float,
            },
            "stored cancel_grace_micros is a JSON float, not an int",
        ),
        (
            r#"{"cancel_grace_micros": "500"}"#,
            GraceRefusal::NotAnInteger {
                found: NotAnInt::Str,
            },
            "stored cancel_grace_micros is a JSON str, not an int",
        ),
        (
            r#"{"cancel_grace_micros": [500]}"#,
            GraceRefusal::NotAnInteger {
                found: NotAnInt::List,
            },
            "stored cancel_grace_micros is a JSON list, not an int",
        ),
        // An int of any size is compared with the bounds, as Python compares it.
        (
            r#"{"cancel_grace_micros": 18446744073709551616}"#,
            GraceRefusal::AboveMaximum,
            "stored cancel_grace_micros is above 9223372036854775807 microseconds",
        ),
        (
            r#"{"cancel_grace_micros": -18446744073709551616}"#,
            GraceRefusal::BelowMinimum,
            "stored cancel_grace_micros is below 1 microseconds",
        ),
    ];
    for (text, refusal, message) in cases {
        assert_eq!(
            read_stored_options(Some(text)).cancel_grace(),
            StoredCancelGrace::Invalid(refusal),
            "{text}"
        );
        assert_eq!(grace_refusal_message(refusal), message, "{text}");
    }
}

// --- lengths in whole milliseconds ------------------------------------------

/// A stored options text with a key of a length in whole milliseconds is
/// unreadable: the dispatch never reads a millisecond count as microseconds.
#[test]
fn a_stored_options_text_with_a_millisecond_key_is_unreadable() {
    for (key, replacement) in [
        ("timeout_ms", "timeout_micros"),
        ("cancel_grace_ms", "cancel_grace_micros"),
    ] {
        let text = format!(r#"{{"{key}": 5000}}"#);
        match read_stored_options(Some(&text)) {
            StoredOptions::Unreadable { reason } => assert!(
                reason.contains(key) && reason.contains(replacement),
                "{reason}"
            ),
            other => panic!("{text} must be unreadable, got {other:?}"),
        }
    }
}

// --- output limit ----------------------------------------------------------

/// The worker reads back what the declaration of a task stores.
#[test]
fn a_declared_output_limit_reads_back_as_it_was_stored() {
    let five = NonZeroU64::new(5).expect("above zero");
    let cases = [
        (TaskOutputLimit::NotDeclared, OutputLimit::OF_NO_DECLARATION),
        (
            TaskOutputLimit::Declared(OutputLimit::AtMost(five)),
            OutputLimit::AtMost(five),
        ),
        (
            TaskOutputLimit::Declared(OutputLimit::Unlimited),
            OutputLimit::Unlimited,
        ),
    ];
    for (declared, read) in cases {
        let options: TaskOptions =
            serde_json::from_str(r#"{"task_name": "t"}"#).expect("the options of a task");
        let options = TaskOptions {
            output_limit: declared,
            ..options
        };
        let text = options.stored_options_text();
        assert_eq!(
            text.contains("output_limit"),
            declared != TaskOutputLimit::NotDeclared,
            "{text}"
        );
        assert_eq!(read_stored_options(Some(&text)).output_limit(), read);
    }
}

/// A stored limit that no declaration can have refuses the run, as unreadable options do.
#[test]
fn a_stored_output_limit_that_no_declaration_has_is_unreadable() {
    for value in [
        "0",
        "-1",
        "1.5",
        "true",
        "\"NONE\"",
        "[]",
        "{}",
        "9223372036854775808",
    ] {
        let text = format!(r#"{{"output_limit": {value}}}"#);
        let options = read_stored_options(Some(&text));
        assert!(
            matches!(options, StoredOptions::Unreadable { .. }),
            "{text}: {options:?}"
        );
    }
}

/// Reading stored options with no retry policy runs one top-level scan and zero
/// secondary `RawMembers::parse` calls.
#[test]
fn read_stored_options_without_retry_policy_parses_outer_object_once() {
    reset_top_level_parse_count();
    stored_policy::reset_raw_members_parse_count();

    let options = read_stored_options(Some(
        r#"{"timeout_micros": 5000000, "cancel_grace_micros": 500000}"#,
    ));
    assert!(matches!(options, StoredOptions::Readable { .. }));
    assert_eq!(
        top_level_parse_count(),
        1,
        "outer options JSON must be scanned once"
    );
    assert_eq!(
        stored_policy::raw_members_parse_count(),
        0,
        "outer options must not be re-parsed by RawMembers::parse"
    );
}

/// Reading stored options or `stored_max_retries` with a retry policy runs one
/// top-level scan and one inner `retry_policy` parse (never re-parsing the outer
/// options object).
#[test]
fn read_stored_options_and_max_retries_with_policy_parse_outer_object_once() {
    let text = r#"{"timeout_micros": 5000000, "retry_policy": {"max_retries": 2, "intervals_micros": [1000000], "backoff_strategy": "fixed", "jitter_percent": 0, "retry_for": ["TRANSIENT_FAILURE"]}}"#;

    reset_top_level_parse_count();
    stored_policy::reset_raw_members_parse_count();
    let options = read_stored_options(Some(text));
    assert!(matches!(
        options,
        StoredOptions::Readable {
            retry: StoredRetry::Policy(_),
            ..
        }
    ));
    assert_eq!(top_level_parse_count(), 1);
    assert_eq!(
        stored_policy::raw_members_parse_count(),
        1,
        "only the inner retry_policy object should be parsed by RawMembers::parse"
    );

    reset_top_level_parse_count();
    stored_policy::reset_raw_members_parse_count();
    assert_eq!(stored_max_retries(Some(text)), Ok(2));
    assert_eq!(top_level_parse_count(), 1);
    assert_eq!(
        stored_policy::raw_members_parse_count(),
        1,
        "stored_max_retries must not re-parse the outer options object"
    );
}

/// A failover can lose the row of an options id, and a registration then gives the id
/// to other options: a worker that knows the lost ones reads the text that it gets.
#[test]
fn stored_options_cache_never_answers_for_another_text_of_one_id() {
    let cache = StoredOptionsCache::default();
    let lost = br#"{"timeout_micros": 30000000}"#;
    let now = br#"{"timeout_micros": 3600000000}"#;
    let _of_the_lost_row = cache.get_or_read(7, lost);

    assert_eq!(*cache.get_or_read(7, now), read_stored_options_bytes(now));
    assert_ne!(
        read_stored_options_bytes(now),
        read_stored_options_bytes(lost)
    );
    let _kept = cache.get_or_read(7, now);
    assert_eq!(
        cache.parse_count(),
        2,
        "the new text is kept in place of the lost one"
    );
}

/// `StoredOptionsCache` parses an `options_id` once across 100 lookups and
/// returns the same `Arc<StoredOptions>` allocation.
#[test]
fn stored_options_cache_parses_each_options_id_once() {
    let cache = StoredOptionsCache::default();
    let encoded = br#"{"timeout_micros": 5000000, "retry_policy": {"max_retries": 3, "intervals_micros": [1000000], "backoff_strategy": "exponential", "jitter_percent": 10, "retry_for": ["TRANSIENT_FAILURE"]}}"#;

    reset_top_level_parse_count();
    stored_policy::reset_raw_members_parse_count();
    let first = cache.get_or_read(42, encoded);
    for _ in 0..99 {
        let again = cache.get_or_read(42, encoded);
        assert!(
            Arc::ptr_eq(&first, &again),
            "cache hits must share the same Arc<StoredOptions>"
        );
    }

    assert_eq!(cache.parse_count(), 1);
    assert_eq!(top_level_parse_count(), 1);
    assert_eq!(stored_policy::raw_members_parse_count(), 1);
}

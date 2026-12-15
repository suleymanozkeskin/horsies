//! Runtime execution of the pure mechanism functions from `horsies-surface-tests`
//! against the real `horsies` crate (in addition to exhaustive type checking and
//! the 90 negative compile tests).

use chrono::{TimeZone, Utc};
use horsies::{Definitions, RefusalCode, RetryCondition};
use horsies_surface_tests::definition_calls;
use horsies_surface_tests::fixtures::{
    Approval, BatchEnded, Charge, ChargeError, ChargeStepEnded, Fulfill, FulfillEnded, Notify,
    Nudge, Order, Reconcile, Resize,
};

#[test]
fn surface_definition_calls_execute_cleanly_at_runtime() {
    let at = Utc.with_ymd_and_hms(2026, 12, 15, 10, 0, 0).unwrap();

    // Malformed id text is refused without panicking.
    let parsed = definition_calls::ids("not-a-valid-id");
    assert_eq!(parsed.len(), 1);
    assert!(parsed[0].contains("TextFormMalformed"), "got: {parsed:?}");

    // Error codes & constants match derive output.
    let (code, codes, card_declined) = definition_calls::error_codes(ChargeError::CardDeclined {
        code: "declined".to_owned(),
    });
    assert_eq!(code, "CARD_DECLINED");
    assert_eq!(card_declined, "CARD_DECLINED");
    assert!(codes.contains(&"CARD_DECLINED"));
    assert!(codes.contains(&"GATEWAY_TIMEOUT"));

    // Value builders, calls, lost/deferred parsers, and schedule patterns run cleanly.
    let _vals = definition_calls::values(at);
    let order = Order {
        account: "acct-1".to_owned(),
        cents: 2500,
    };
    definition_calls::calls(
        order.clone(),
        Approval { approved: true },
        Nudge {
            text: "check".to_owned(),
        },
        at,
    );
    definition_calls::lost_and_deferred("not-a-lost-call");

    let fires = definition_calls::patterns(at).expect("cron pattern computes fire times");
    assert!(fires.is_empty(), "empty window [at, at] yields 0 fires");

    // RefusalCode / RetryCondition text formatting.
    assert_eq!(RefusalCode::KeyConflict.as_text(), "KEY_CONFLICT");
    assert_eq!(RetryCondition::Later.as_text(), "LATER");

    // Building the full surface registry succeeds (without running Batch::build which
    // depends on open v9 finding [20692] NodeValue and nested joins).
    let _full_reg = definition_calls::registry(order);

    // Valid subset of surface fixtures passes horsies::check cleanly.
    let valid_defs = Definitions::new()
        .task::<Charge>()
        .task::<FulfillEnded>()
        .task::<ChargeStepEnded>()
        .task::<BatchEnded>();
    let passed = horsies::check(&valid_defs).expect("valid surface subset passes horsies::check");
    assert_eq!(passed.definitions, 4);

    // Combined surface fixtures intentionally reuse LIMIT across incompatible scopes
    // and give Resize a retry policy with no codes: horsies::check catches every one.
    let all_non_graph = valid_defs
        .durable_function::<Fulfill>()
        .task::<Notify>()
        .blocking_task::<Resize>()
        .blocking_durable_function::<Reconcile>();
    let err =
        horsies::check(&all_non_graph).expect_err("synthetic surface conflicts must be refused");
    assert!(err
        .problems
        .iter()
        .any(|p| p.code == horsies::CheckProblemCode::RunLimitScopeInvalid));
    assert!(err
        .problems
        .iter()
        .any(|p| p.code == horsies::CheckProblemCode::RetryPolicyHasNoCodes));
    assert!(err
        .problems
        .iter()
        .any(|p| p.code == horsies::CheckProblemCode::RunLimitWaitCycle));
}

//! The registry columns of a target's run limit read into one keying, and a
//! missing column is a defect, never a key.

use uuid::Uuid;

use super::*;
use crate::core::history::identity::keys::{creating_run_limit_key_digest, whole_limit_key_digest};

const LIMIT_ID: i32 = 7;
const LIMIT_NAME: &str = "per_tenant";
const SUBJECT: &str = "task \"t.keyed\"";

fn columns<'a>(
    scope: Option<RunLimitScope>,
    name: Option<&'a str>,
    key_field: Option<&'a str>,
) -> RegisteredLimitColumns<'a> {
    RegisteredLimitColumns {
        run_limit_id: Some(LIMIT_ID),
        scope: scope.map(RunLimitScope::as_i16),
        name,
        key_field,
    }
}

fn contract_text(error: BrokerError) -> String {
    let BrokerError::HistoryReadContract(text) = error else {
        panic!("expected a read contract error, got {error}");
    };
    text
}

#[test]
fn a_target_without_a_limit_has_no_limit() {
    let no_limit = RegisteredLimitColumns {
        run_limit_id: None,
        scope: None,
        name: None,
        key_field: None,
    };
    assert_eq!(
        TargetRunLimit::of_columns(SUBJECT, no_limit).expect("read"),
        None
    );
}

#[test]
fn each_scope_reads_into_its_keying() {
    let read = |scope, key_field| {
        TargetRunLimit::of_columns(SUBJECT, columns(Some(scope), Some(LIMIT_NAME), key_field))
            .expect("read")
            .expect("a limit")
    };
    assert_eq!(
        read(RunLimitScope::WholeLimit, None),
        TargetRunLimit {
            run_limit_id: LIMIT_ID,
            limit_name: LIMIT_NAME,
            keying: LimitKeying::WholeLimit,
        }
    );
    assert_eq!(
        read(RunLimitScope::CreatingRun, None).keying,
        LimitKeying::CreatingRun
    );
    assert_eq!(
        read(RunLimitScope::InputField, Some("tenant")).keying,
        LimitKeying::InputField {
            key_field: "tenant"
        }
    );
}

#[test]
fn a_whole_and_a_creating_run_limit_make_their_key_and_an_input_field_limit_names_its_field() {
    let creating_run = Uuid::from_u128(0x0193_0000_0000_7000_8000_0000_0000_0099);
    let limit = |keying| TargetRunLimit {
        run_limit_id: LIMIT_ID,
        limit_name: LIMIT_NAME,
        keying,
    };
    assert_eq!(
        limit(LimitKeying::WholeLimit).scope_key(creating_run),
        ScopeKey::Known(whole_limit_key_digest(LIMIT_NAME))
    );
    assert_eq!(
        limit(LimitKeying::CreatingRun).scope_key(creating_run),
        ScopeKey::Known(creating_run_limit_key_digest(creating_run))
    );
    assert_eq!(
        limit(LimitKeying::InputField {
            key_field: "tenant"
        })
        .scope_key(creating_run),
        ScopeKey::FromKeyValue {
            limit_name: LIMIT_NAME,
            key_field: "tenant"
        }
    );
}

/// The engines once took a missing scope or name as no limit, and hashed the
/// literal field name "key" where the limit stores its own field.
#[test]
fn a_limit_without_its_scope_name_or_key_field_is_a_defect() {
    let no_scope = contract_text(
        TargetRunLimit::of_columns(SUBJECT, columns(None, Some(LIMIT_NAME), None))
            .expect_err("no scope"),
    );
    assert!(
        no_scope.contains("run limit 7 of task \"t.keyed\" has no scope"),
        "{no_scope}"
    );
    let no_name = contract_text(
        TargetRunLimit::of_columns(
            SUBJECT,
            columns(Some(RunLimitScope::WholeLimit), None, None),
        )
        .expect_err("no name"),
    );
    assert!(no_name.contains("has no name"), "{no_name}");
    let no_field = contract_text(
        TargetRunLimit::of_columns(
            SUBJECT,
            columns(Some(RunLimitScope::InputField), Some(LIMIT_NAME), None),
        )
        .expect_err("no key field"),
    );
    assert!(no_field.contains("has no key field"), "{no_field}");
    let unknown = contract_text(
        TargetRunLimit::of_columns(
            SUBJECT,
            RegisteredLimitColumns {
                run_limit_id: Some(LIMIT_ID),
                scope: Some(9),
                name: Some(LIMIT_NAME),
                key_field: None,
            },
        )
        .expect_err("unknown scope"),
    );
    assert!(unknown.contains("has the unknown scope 9"), "{unknown}");
}

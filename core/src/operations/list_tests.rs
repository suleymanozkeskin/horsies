//! The operation list against the call names, the bounds and the v9 unions.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use crate::operations::list::OPERATION_SCHEMAS;
use crate::operations::wire::schema::OperationSchema;
use crate::operations::wire::shape::{WireField, WireType};
use crate::operations::wire::WIRE_META_MAXIMUM;
use crate::operations::CallName;
/// The frame header bound of the metadata of a frame (1 MiB).
const MAX_META_BYTES: u32 = 1 << 20;

/// The call names that no operation of the wire serves, each with its entry:
/// `serve` is `ClientCore::serve`; `parse` is a pure text form entry;
/// `test_runtime` names the calls of the test runtime; `reply` is a call of the
/// durable context (the context wire).
const CALLS_WITHOUT_OPERATION: [CallName; 4] = [
    CallName::Serve,
    CallName::Parse,
    CallName::TestRuntime,
    CallName::Reply,
];

fn schemas_of(call: CallName) -> Vec<&'static OperationSchema> {
    OPERATION_SCHEMAS
        .iter()
        .filter(|schema| schema.call == call)
        .collect()
}

#[test]
fn every_operation_has_its_own_wire_name_in_snake_case() {
    let mut seen = BTreeSet::new();
    for schema in OPERATION_SCHEMAS {
        assert!(
            !schema.name.is_empty()
                && schema
                    .name
                    .bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte == b'_' || byte.is_ascii_digit()),
            "{} is no snake case name",
            schema.name
        );
        assert!(seen.insert(schema.name), "{} is listed twice", schema.name);
    }
}

#[test]
fn every_call_name_has_an_operation_or_is_named_as_one_without() {
    for call in CallName::ALL {
        let served = !schemas_of(call).is_empty();
        let without = CALLS_WITHOUT_OPERATION.contains(&call);
        assert!(
            served != without,
            "{call:?}: served by an operation: {served}, named without one: {without}"
        );
    }
}

#[test]
fn an_operation_serves_exactly_one_call_name_and_one_rust_type() {
    let mut types = BTreeMap::new();
    for schema in OPERATION_SCHEMAS {
        assert!(
            types.insert(schema.rust_type, schema.name).is_none(),
            "{} is listed twice",
            schema.rust_type
        );
    }
}

fn walk(shape: &WireType, visit: &mut impl FnMut(&WireType)) {
    visit(shape);
    match shape {
        WireType::List { item, .. } => walk(item, visit),
        WireType::Map { value, .. } => walk(value, visit),
        WireType::Optional(inner) => walk(inner, visit),
        WireType::Record(fields) => fields.iter().for_each(|field| walk(&field.ty, visit)),
        WireType::Tagged { variants, .. } => variants
            .iter()
            .flat_map(|variant| variant.fields.iter())
            .for_each(|field| walk(&field.ty, visit)),
        WireType::Bool
        | WireType::Text { .. }
        | WireType::Integer { .. }
        | WireType::DecimalText { .. }
        | WireType::Uuid
        | WireType::EpochMicros
        | WireType::Micros { .. }
        | WireType::Slot { .. }
        | WireType::Choice(_)
        | WireType::Document { .. } => {}
    }
}

fn unique(fields: &[WireField]) -> bool {
    let names: BTreeSet<&str> = fields.iter().map(|field| field.name).collect();
    names.len() == fields.len()
}

#[test]
fn a_record_of_a_schema_names_each_member_once() {
    for schema in OPERATION_SCHEMAS {
        for shape in [&schema.request, &schema.answer] {
            walk(shape, &mut |node| match node {
                WireType::Record(fields) => assert!(unique(fields), "{}", schema.name),
                WireType::Tagged { variants, .. } => {
                    for variant in *variants {
                        assert!(unique(variant.fields), "{}", schema.name);
                    }
                }
                _ => {}
            });
        }
    }
}

#[test]
fn a_request_of_a_schema_is_a_record_and_the_slots_of_a_request_hold_a_bound() {
    for schema in OPERATION_SCHEMAS {
        assert!(
            matches!(schema.request, WireType::Record(_)),
            "{} request is no record",
            schema.name
        );
        walk(&schema.request, &mut |node| {
            if let WireType::Slot { max_bytes, .. } = node {
                assert!(*max_bytes > 0, "{} has a slot with no bound", schema.name);
            }
        });
    }
}

#[test]
fn wire_meta_maximum_is_the_widest_legal_call_of_the_operation_list() {
    let widest = OPERATION_SCHEMAS
        .iter()
        .map(OperationSchema::max_meta_bytes)
        .max()
        .expect("the list holds operations");
    assert_eq!(
        widest, WIRE_META_MAXIMUM,
        "WIRE_META_MAXIMUM is the widest legal call of the list: change the constant with the bound"
    );
}

#[test]
fn a_batch_of_a_thousand_keys_of_the_key_bound_fits_the_metadata_bound() {
    let key_bytes = crate::core::history::identity::keys::IDEMPOTENCY_KEY_MAX_BYTES;
    let escaped_keys = crate::core::defaults::BATCH_ITEM_MAXIMUM * key_bytes * 6;
    let batch = schemas_of(CallName::SendBatch)
        .into_iter()
        .map(OperationSchema::max_meta_bytes)
        .max()
        .expect("a batch send is listed");
    assert!(batch >= escaped_keys, "{batch} < {escaped_keys}");
    assert!(batch <= WIRE_META_MAXIMUM);
}

#[test]
fn the_operations_that_an_attempt_may_run_fit_the_frame_header_bound() {
    use crate::operations::wire::operation::ReachedFrom;
    for schema in OPERATION_SCHEMAS {
        if schema.reached_from == ReachedFrom::AppAndAttempt {
            let bound = usize::try_from(MAX_META_BYTES).expect("fits");
            assert!(
                schema.max_meta_bytes() <= bound,
                "{} takes {} bytes of metadata, the frame header holds {bound}",
                schema.name,
                schema.max_meta_bytes()
            );
        }
    }
}

fn screaming(class: &str) -> String {
    let mut out = String::new();
    for (index, character) in class.chars().enumerate() {
        if character.is_ascii_uppercase() && index > 0 {
            out.push('_');
        }
        out.push(character.to_ascii_uppercase());
    }
    out
}

fn codes_of_class(class: &str) -> Vec<crate::refusal::RefusalCode> {
    use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
    use crate::catalog::CodeEnum;
    match class {
        "InvalidCall" => INVALID_CALL_CODES.to_vec(),
        "DeployError" => DEPLOY_CODES.to_vec(),
        "TransientError" => TRANSIENT_CODES.to_vec(),
        domain => {
            let wanted = screaming(domain);
            let found: Vec<_> = crate::refusal::RefusalCode::VARIANTS
                .iter()
                .copied()
                .filter(|code| code.wire_value() == wanted)
                .collect();
            assert_eq!(found.len(), 1, "{domain} is no domain class");
            found
        }
    }
}

#[test]
fn the_refusal_set_of_every_operation_equals_its_v9_union() {
    use crate::operations::wire::v9_unions::V9_UNIONS;
    let v9: BTreeMap<&str, &[&str]> = V9_UNIONS.iter().copied().collect();
    for schema in OPERATION_SCHEMAS {
        let classes = v9
            .get(schema.rust_type)
            .unwrap_or_else(|| panic!("{} has no v9 union", schema.rust_type));
        let expected: HashSet<_> = classes
            .iter()
            .flat_map(|class| codes_of_class(class))
            .collect();
        let held: HashSet<_> = schema.refusals.iter().copied().collect();
        assert_eq!(held, expected, "{}", schema.rust_type);
    }
}

#[test]
fn zz_widest() {
    let mut all: Vec<_> = OPERATION_SCHEMAS.iter().map(|s| (s.max_meta_bytes(), s.name, s.request.max_json_bytes())).collect();
    all.sort();
    all.reverse();
    for row in all.iter().take(5) { println!("WIDE {row:?}"); }
}

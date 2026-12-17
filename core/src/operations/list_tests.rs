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
                WireType::Bool
                | WireType::Text { .. }
                | WireType::Integer { .. }
                | WireType::DecimalText { .. }
                | WireType::Uuid
                | WireType::EpochMicros
                | WireType::Micros { .. }
                | WireType::Slot { .. }
                | WireType::List { .. }
                | WireType::Map { .. }
                | WireType::Optional(_)
                | WireType::Choice(_)
                | WireType::Document { .. } => {}
            });
        }
    }
}

/// The members of `shape` called `name`, each with its type.
fn members_named(shape: &WireType, name: &str) -> Vec<WireType> {
    let mut found = Vec::new();
    walk(shape, &mut |node| {
        let fields: Vec<&WireField> = match node {
            WireType::Record(fields) => fields.iter().collect(),
            WireType::Tagged { variants, .. } => variants
                .iter()
                .flat_map(|variant| variant.fields.iter())
                .collect(),
            WireType::Bool
            | WireType::Text { .. }
            | WireType::Integer { .. }
            | WireType::DecimalText { .. }
            | WireType::Uuid
            | WireType::EpochMicros
            | WireType::Micros { .. }
            | WireType::Slot { .. }
            | WireType::List { .. }
            | WireType::Map { .. }
            | WireType::Optional(_)
            | WireType::Choice(_)
            | WireType::Document { .. } => Vec::new(),
        };
        found.extend(
            fields
                .into_iter()
                .filter(|field| field.name == name)
                .map(|field| field.ty),
        );
    });
    found
}

#[test]
fn the_schema_of_a_wait_states_that_max_wait_is_zero_or_more() {
    let mut waits = 0_usize;
    for schema in OPERATION_SCHEMAS {
        for member in members_named(&schema.request, "max_wait") {
            let inner = match member {
                WireType::Optional(inner) => *inner,
                WireType::Bool
                | WireType::Text { .. }
                | WireType::Integer { .. }
                | WireType::DecimalText { .. }
                | WireType::Uuid
                | WireType::EpochMicros
                | WireType::Micros { .. }
                | WireType::Slot { .. }
                | WireType::List { .. }
                | WireType::Map { .. }
                | WireType::Record(_)
                | WireType::Tagged { .. }
                | WireType::Choice(_)
                | WireType::Document { .. } => member,
            };
            assert!(
                matches!(inner, WireType::Micros { min: 0, .. }),
                "{}: max_wait is {inner:?}, not a length of zero or more",
                schema.name
            );
            waits += 1;
        }
    }
    assert_eq!(
        waits, 11,
        "the eleven requests of the list that take a max_wait"
    );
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

/// The widest call of the list today: the batch send in the caller's
/// transaction. `17` bytes of frame (`{"op":"","args":}`), `25` bytes of its
/// name, and `7,517,381` bytes of request (1,000 items at their widest, each with its
/// own queue, every text escaped at 6 bytes for each byte).
const WIDEST_OPERATION: &str = "send_task_batch_in_caller";
const WIDEST_FRAME_BYTES: usize = 17;
const WIDEST_REQUEST_BYTES: usize = 7_517_381;

#[test]
fn wire_meta_maximum_is_the_widest_legal_call_of_the_operation_list() {
    let widest = OPERATION_SCHEMAS
        .iter()
        .max_by_key(|schema| schema.max_meta_bytes())
        .expect("the list holds operations");
    assert_eq!(widest.name, WIDEST_OPERATION);
    assert_eq!(widest.request.max_json_bytes(), WIDEST_REQUEST_BYTES);
    assert_eq!(
        WIRE_META_MAXIMUM,
        WIDEST_FRAME_BYTES + WIDEST_OPERATION.len() + WIDEST_REQUEST_BYTES,
        "WIRE_META_MAXIMUM is the sum of the widest call: change the pins with the bound"
    );
    assert_eq!(WIRE_META_MAXIMUM, 7_517_423);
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

/// The batch operations that an attempt reaches. Their worst case of metadata
/// (a thousand items, each with every text at its widest) is over the frame
/// header bound; a relayed call checks its actual metadata against the bound
/// when its frame is made, so only a batch of that size does not travel.
const BATCH_OPERATIONS_OVER_THE_WORST_CASE: [&str; 2] = ["send_task_batch", "start_workflow_batch"];

#[test]
fn the_operations_that_an_attempt_may_run_fit_the_frame_header_bound() {
    use crate::operations::wire::operation::ReachedFrom;
    for schema in OPERATION_SCHEMAS {
        if schema.reached_from == ReachedFrom::AppAndAttempt
            && !BATCH_OPERATIONS_OVER_THE_WORST_CASE.contains(&schema.name)
        {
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

/// The exception above names the batch operations that are over the bound, and
/// no operation that fits.
#[test]
fn the_batch_operations_of_an_attempt_are_the_only_ones_over_the_frame_header_bound() {
    use crate::operations::wire::operation::ReachedFrom;
    let bound = usize::try_from(MAX_META_BYTES).expect("fits");
    let mut over: Vec<&str> = OPERATION_SCHEMAS
        .iter()
        .filter(|schema| schema.reached_from == ReachedFrom::AppAndAttempt)
        .filter(|schema| schema.max_meta_bytes() > bound)
        .map(|schema| schema.name)
        .collect();
    over.sort_unstable();
    assert_eq!(over, BATCH_OPERATIONS_OVER_THE_WORST_CASE.to_vec());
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
    use crate::catalog::CodeEnum;
    use crate::operations::refusal_sets::{DEPLOY_CODES, INVALID_CALL_CODES, TRANSIENT_CODES};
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

/// The classes of the refusal union of `rust_type` in v9. `Repeat` holds the
/// fixed part of v9 `repeat` and the refusal `R` of every repeatable call:
/// the `RepeatOf*` entries.
fn v9_classes_of(rust_type: &str) -> Vec<&'static str> {
    use crate::operations::wire::v9_unions::V9_UNIONS;
    let held: BTreeMap<&str, &[&str]> = V9_UNIONS.iter().copied().collect();
    let own = held
        .get(rust_type)
        .unwrap_or_else(|| panic!("{rust_type} has no v9 union"));
    let mut classes: Vec<&'static str> = own.to_vec();
    if rust_type == "Repeat" {
        for (name, repeated) in V9_UNIONS {
            if name.starts_with("RepeatOf") {
                classes.extend(repeated.iter().copied());
            }
        }
    }
    classes
}

/// The three classes of v9 whose codes depend on the catalog, not on the call.
const CLASS_GROUPS: [&str; 3] = ["InvalidCall", "DeployError", "TransientError"];

#[test]
fn the_refusal_set_of_every_operation_equals_its_v9_union() {
    use crate::operations::refusal_sets::INVALID_CALL_CODES;
    for schema in OPERATION_SCHEMAS {
        let classes = v9_classes_of(schema.rust_type);
        let held: HashSet<_> = schema.refusals.iter().copied().collect();
        // A domain class is one code: the set holds exactly the codes of the
        // domain classes of the union.
        let domain: HashSet<_> = classes
            .iter()
            .filter(|class| !CLASS_GROUPS.contains(class))
            .flat_map(|class| codes_of_class(class))
            .collect();
        let groups: HashSet<_> = CLASS_GROUPS
            .iter()
            .flat_map(|class| codes_of_class(class))
            .collect();
        let held_domain: HashSet<_> = held.difference(&groups).copied().collect();
        assert_eq!(held_domain, domain, "{}: domain refusals", schema.rust_type);
        // `DeployError` and `TransientError` are the whole class, or absent.
        for class in ["DeployError", "TransientError"] {
            let codes: HashSet<_> = codes_of_class(class).into_iter().collect();
            let held_class: HashSet<_> = held.intersection(&codes).copied().collect();
            let expected = match classes.contains(&class) {
                true => codes,
                false => HashSet::new(),
            };
            assert_eq!(held_class, expected, "{}: {class}", schema.rust_type);
        }
        // `InvalidCall` carries its code: the set lists the codes that the
        // call can answer, so it holds at least one when the union has the
        // class, and none when it does not.
        let invalid: HashSet<_> = INVALID_CALL_CODES.iter().copied().collect();
        let held_invalid = held.intersection(&invalid).count();
        assert_eq!(
            held_invalid > 0,
            classes.contains(&"InvalidCall"),
            "{}: InvalidCall",
            schema.rust_type
        );
    }
}

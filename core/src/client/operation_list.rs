//! The one list of every operation on the wire: the operations of
//! [`call_list`](perennial_core_operations::operations::call_list) and the ones that need the code of
//! the app ([`app_code`]). The schemas of every family are one constant,
//! [`OPERATION_SCHEMAS`].

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use crate::client::app_code;
use perennial_core_operations::operations::wire::families::{
    attempts, caller, commands, feed_ops, outbox, reads, repeat, sends,
};
use perennial_core_operations::operations::wire::schema::OperationSchema;
use perennial_core_operations::operations::wire::{widest_meta_bytes, WIRE_META_MAXIMUM};

/// The schema of each family, in the order of the list. The generated operation
/// lists of the clients have this order.
const FAMILY_SCHEMAS: [&[OperationSchema]; 9] = [
    sends::SCHEMAS,
    caller::SCHEMAS,
    reads::SCHEMAS,
    commands::SCHEMAS,
    feed_ops::SCHEMAS,
    app_code::SCHEMAS,
    outbox::SCHEMAS,
    attempts::SCHEMAS,
    repeat::SCHEMAS,
];

/// How many operations the families hold.
const OPERATION_COUNT: usize = {
    let mut total = 0;
    let mut family = 0;
    while family < FAMILY_SCHEMAS.len() {
        total += FAMILY_SCHEMAS[family].len();
        family += 1;
    }
    total
};

/// The placeholder that fills the array while the families are copied in.
const EMPTY_SCHEMA: OperationSchema = OperationSchema {
    name: "",
    rust_type: "",
    call: perennial_core_operations::operations::CallName::Send,
    entry: perennial_core_operations::operations::wire::schema::WireEntry::Client,
    reached_from: perennial_core_operations::operations::wire::operation::ReachedFrom::AppOnly,
    kind: perennial_core_operations::operations::wire::operation::WireCallKind::Read,
    request: perennial_core_model::wire::shape::WireType::Bool,
    answer: perennial_core_model::wire::shape::WireType::Bool,
    refusals: &[],
};

const JOINED_SCHEMAS: [OperationSchema; OPERATION_COUNT] = {
    let mut joined = [EMPTY_SCHEMA; OPERATION_COUNT];
    let mut at = 0;
    let mut family = 0;
    while family < FAMILY_SCHEMAS.len() {
        let mut index = 0;
        while index < FAMILY_SCHEMAS[family].len() {
            joined[at] = FAMILY_SCHEMAS[family][index];
            at += 1;
            index += 1;
        }
        family += 1;
    }
    joined
};

/// The schema of every operation of the wire: the client operations, the
/// caller transaction operations and `Repeat`.
pub const OPERATION_SCHEMAS: &[OperationSchema] = &JOINED_SCHEMAS;

const _: () = assert!(
    widest_meta_bytes(&[OPERATION_SCHEMAS]) == WIRE_META_MAXIMUM,
    "no operation of the app code is wider than the widest call"
);

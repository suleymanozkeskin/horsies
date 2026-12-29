//! The one list of every operation on the wire: the operations of
//! [`call_list`](crate::operations::call_list) and the ones that need the code of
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
use crate::operations::call_list::{client_operation_of, ClientOperation};
use crate::operations::wire::families::{
    attempts, caller, commands, feed_ops, outbox, reads, repeat, sends,
};
use crate::operations::wire::schema::OperationSchema;
use crate::operations::wire::{widest_meta_bytes, WIRE_META_MAXIMUM};

/// An operation that the app calls from its own pools.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AppOperation {
    /// It needs the settings of the client only.
    Call(ClientOperation),
    /// It needs the code of the app.
    AppCode(app_code::Name),
}

/// The operation of the wire name `text` that the app calls.
pub(crate) fn app_operation_of(text: &str) -> Option<AppOperation> {
    client_operation_of(text)
        .map(AppOperation::Call)
        .or_else(|| app_code::Name::of_text(text).map(AppOperation::AppCode))
}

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
    call: crate::operations::CallName::Send,
    entry: crate::operations::wire::schema::WireEntry::Client,
    reached_from: crate::operations::wire::operation::ReachedFrom::AppOnly,
    kind: crate::operations::wire::operation::WireCallKind::Read,
    request: crate::operations::wire::shape::WireType::Bool,
    answer: crate::operations::wire::shape::WireType::Bool,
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

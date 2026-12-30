//! How types of this layer stand on the wire.

use crate::core::declarations::WorkflowForm;
use crate::refusal::defect::{
    ContractDefect, CoreComponent, DefectCause, DefectSubject, PerennialDefect,
};
use crate::unit_union;
use crate::wire::scalars::Int;

/// The `integer` (`int4`) that a bounded wire integer holds. The reader of
/// the wire type checked the bound, so a value outside `i32` is a defect.
pub(crate) fn int4_of<const MIN: i64, const MAX: i64>(value: Int<MIN, MAX>) -> i32 {
    match i32::try_from(value.0) {
        Ok(narrow) => narrow,
        Err(_) => raise_unreadable(),
    }
}

/// The `u32` count that a bounded wire integer holds.
pub(crate) fn u32_of<const MIN: i64, const MAX: i64>(value: Int<MIN, MAX>) -> u32 {
    match u32::try_from(value.0) {
        Ok(narrow) => narrow,
        Err(_) => raise_unreadable(),
    }
}

/// Raises the defect of a bounded wire integer that does not fit its column.
pub(crate) fn raise_unreadable() -> ! {
    PerennialDefect {
        subject: DefectSubject::Component(CoreComponent::Dispatch),
        cause: DefectCause::ContractBroken {
            what: ContractDefect::RelayedReplyUnreadable,
        },
    }
    .raise()
}

unit_union!(WorkflowForm, {
    WorkflowForm::Graph => "graph",
    WorkflowForm::DurableFunction => "durable_function",
});

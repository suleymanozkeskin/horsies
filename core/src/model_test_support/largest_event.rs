//! The largest wire event, computed from the types of the contract.

use crate::events::schema::{NamedShape, NamedType, ValueForm, VariantType};
use crate::events::{EVENT_TYPES, EVENT_VALUE_TYPES};

pub(crate) fn value_type(name: &str) -> &'static NamedType {
    EVENT_VALUE_TYPES
        .iter()
        .find(|named| named.name == name)
        .unwrap_or_else(|| panic!("{name} is not a value type of the contract"))
}

/// The most JSON bytes of one character of a text: a control character is
/// written as `\u00XX`.
pub(crate) const MOST_JSON_BYTES_PER_CHAR: usize = 6;

/// The most characters of the digits of a JSON whole number of `min` to
/// `max`, with its sign.
pub(crate) fn number_bytes(min: i64, max: i64) -> usize {
    min.to_string().len().max(max.to_string().len())
}

/// The most bytes that the wire form of a value of `form` can have. Walks
/// the closed types of the contract; `depth` bounds the walk (the types of
/// the contract nest less than 8 deep).
pub(crate) fn most_wire_bytes(form: ValueForm, depth: usize) -> usize {
    assert!(depth < 8, "the types of the contract nest less than 8 deep");
    match form {
        ValueForm::Uuid => 38,
        ValueForm::Text { max_chars } => 2 + max_chars * MOST_JSON_BYTES_PER_CHAR,
        ValueForm::WholeNumber { min, max } => number_bytes(min, max),
        ValueForm::Duration => u64::MAX.to_string().len(),
        ValueForm::Time => number_bytes(i64::MIN, i64::MAX),
        ValueForm::Codes(union) => union
            .catalogs
            .iter()
            .flat_map(|catalog| catalog.members.iter())
            .map(|member| member.value.len() + 2)
            .max()
            .expect("a code union has a member"),
        ValueForm::List {
            item,
            max_items,
            max_wire_bytes,
        } => {
            let each = most_wire_bytes(*item, depth + 1);
            let joined = 2 + max_items * each + max_items.saturating_sub(1);
            joined.min(max_wire_bytes)
        }
        ValueForm::Named(name) => match value_type(name).shape {
            NamedShape::Choice { values } => values
                .iter()
                .map(|value| value.value.len() + 2)
                .max()
                .expect("a choice has a value"),
            NamedShape::Variants { variants } => variants
                .iter()
                .map(|variant| most_variant_bytes(variant, depth + 1))
                .max()
                .expect("a variant type has a variant"),
        },
    }
}

/// `["tag", field, ...]` with the largest fields.
pub(crate) fn most_variant_bytes(variant: &VariantType, depth: usize) -> usize {
    let fields: usize = variant
        .fields
        .iter()
        .map(|field| 1 + most_wire_bytes(field.form, depth))
        .sum();
    2 + variant.tag.len() + 2 + fields
}

/// The largest wire event of the contract, in bytes.
pub(crate) fn largest_wire_event_bytes() -> usize {
    EVENT_TYPES
        .iter()
        .map(|event| {
            let fields: usize = event
                .fields
                .iter()
                .map(|field| 1 + most_wire_bytes(field.form, 0))
                .sum();
            2 + event.name.len() + 2 + fields
        })
        .max()
        .expect("the contract has an event type")
}

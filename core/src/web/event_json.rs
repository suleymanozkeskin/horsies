//! The JSON object of an event of the event contract: its variant under
//! `type` and its fields under their names, from the schema of the contract.
//!
//! The wire form of an event is positional (`[tag, field, ...]`), for the
//! clients that the contract generates. The page reads names, so this module
//! gives each field the name that the schema has.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use chrono::DateTime;
use serde_json::{Map, Value};

use perennial_core_model::core::python_text::pydantic_json_utc;
use perennial_core_model::events::{
    EncodeRefusal, EventNamedValue, NamedShape, NamedType, ValueForm, VariantType,
    EVENT_VALUE_TYPES,
};

/// The name of the variant in the object of a variant value. No field of the
/// contract has this name.
pub(super) const VARIANT_NAME: &str = "type";

/// Why an event has no JSON object.
#[derive(Debug, thiserror::Error)]
pub(super) enum EventJsonError {
    /// A time or a duration does not fit its wire form.
    #[error("the event does not encode: {0}")]
    Encode(#[from] EncodeRefusal),
    /// The wire value does not have the form of the schema.
    #[error("the value {wire} does not have the form {form} of the event contract")]
    OtherForm { form: &'static str, wire: Value },
}

/// The JSON object of `event`. Pure.
///
/// Errors: [`EventJsonError`].
pub(super) fn event_json<T: EventNamedValue>(event: &T) -> Result<Value, EventJsonError> {
    named_json(&T::NAMED, event.to_wire()?)
}

/// The type of the contract with the name `name`.
///
/// Panics when no type has the name: the schema names only types of its list.
pub(super) fn named_type(name: &str) -> &'static NamedType {
    EVENT_VALUE_TYPES
        .iter()
        .find(|named| named.name == name)
        .unwrap_or_else(|| panic!("the event contract has no type {name}"))
}

fn named_json(named: &NamedType, wire: Value) -> Result<Value, EventJsonError> {
    match named.shape {
        NamedShape::Choice { values: _ } => Ok(wire),
        NamedShape::Variants { variants } => {
            let refused = |wire| EventJsonError::OtherForm {
                form: named.name,
                wire,
            };
            let Value::Array(mut items) = wire else {
                return Err(refused(wire));
            };
            let variant = items
                .first()
                .and_then(Value::as_str)
                .and_then(|tag| variants.iter().find(|variant| variant.tag == tag));
            match variant {
                Some(variant) if items.len() == variant.fields.len() + 1 => {
                    variant_json(variant, items.drain(1..))
                }
                Some(_) | None => Err(refused(Value::Array(items))),
            }
        }
    }
}

/// The object of `variant` with the wire values of its fields.
fn variant_json(
    variant: &VariantType,
    wires: impl Iterator<Item = Value>,
) -> Result<Value, EventJsonError> {
    let mut object = Map::with_capacity(variant.fields.len() + 1);
    let _none = object.insert(VARIANT_NAME.to_owned(), Value::from(variant.tag));
    for (field, wire) in variant.fields.iter().zip(wires) {
        let _none = object.insert(field.name.to_owned(), form_json(&field.form, wire)?);
    }
    Ok(Value::Object(object))
}

/// The JSON of one wire value. The depth is the depth of the schema, whose
/// types name only types before them.
fn form_json(form: &ValueForm, wire: Value) -> Result<Value, EventJsonError> {
    match form {
        ValueForm::Uuid
        | ValueForm::Text { .. }
        | ValueForm::WholeNumber { .. }
        | ValueForm::Duration
        | ValueForm::Codes(_) => Ok(wire),
        ValueForm::Time => match wire.as_i64() {
            Some(nanos) => Ok(Value::from(pydantic_json_utc(
                DateTime::from_timestamp_nanos(nanos),
            ))),
            None => Err(EventJsonError::OtherForm { form: "Time", wire }),
        },
        ValueForm::Named(name) => named_json(named_type(name), wire),
        ValueForm::List { item, .. } => match wire {
            Value::Array(items) => items
                .into_iter()
                .map(|wire| form_json(item, wire))
                .collect::<Result<Vec<_>, _>>()
                .map(Value::Array),
            Value::Null
            | Value::Bool(_)
            | Value::Number(_)
            | Value::String(_)
            | Value::Object(_) => Err(EventJsonError::OtherForm { form: "List", wire }),
        },
    }
}

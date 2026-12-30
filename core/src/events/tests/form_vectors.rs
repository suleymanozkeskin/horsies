//! The forms of the event contract that a client reads: each variant and each value of a closed type, and each member of
//! a code catalog. A form that no hand-written vector holds gets a vector of its own here, made from the contract. So
//! the reader of each client meets every form that the core can write.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeSet;

use serde_json::json;

use super::super::*;
use super::vector_events;
use crate::catalog::RunEndKind;
use crate::model_test_support::largest_event::value_type;

/// One form of the contract.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Form {
    /// A variant or a value of a closed type.
    Member {
        type_name: &'static str,
        member: &'static str,
    },
    /// A member of a union of code catalogs, by its wire value.
    Code {
        union: &'static str,
        value: &'static str,
    },
}

impl Form {
    /// The name of the vector that is made for the form.
    fn vector_name(&self) -> String {
        match self {
            Self::Member { type_name, member } => format!("form_{type_name}_{member}"),
            Self::Code { union, value } => format!("code_{union}_{value}"),
        }
    }
}

fn code_values(union: &'static CodeUnion) -> Vec<&'static str> {
    union
        .catalogs
        .iter()
        .flat_map(|catalog| catalog.members.iter().map(|member| member.value))
        .collect()
}

/// The forms that a field of the form `form` can hold, at any depth. A closed type is listed after the types that it
/// names, so the walk ends.
fn forms_of(form: ValueForm, found: &mut BTreeSet<Form>) {
    match form {
        ValueForm::Uuid
        | ValueForm::Text { .. }
        | ValueForm::WholeNumber { .. }
        | ValueForm::Duration
        | ValueForm::Time => {}
        ValueForm::Codes(union) => {
            found.extend(code_values(union).into_iter().map(|value| Form::Code {
                union: union.alias_name,
                value,
            }));
        }
        ValueForm::List { item, .. } => forms_of(*item, found),
        ValueForm::Named(type_name) => match value_type(type_name).shape {
            NamedShape::Choice { values } => {
                found.extend(values.iter().map(|value| Form::Member {
                    type_name,
                    member: value.value,
                }));
            }
            NamedShape::Variants { variants } => {
                for variant in variants {
                    let _new = found.insert(Form::Member {
                        type_name,
                        member: variant.tag,
                    });
                    for field in variant.fields {
                        forms_of(field.form, found);
                    }
                }
            }
        },
    }
}

/// Every form of the contract.
fn all_forms() -> BTreeSet<Form> {
    let mut found = BTreeSet::new();
    for field in EVENT_TYPES.iter().flat_map(|event| event.fields) {
        forms_of(field.form, &mut found);
    }
    found
}

/// Adds the forms that the wire value `wire` of a field of the form `form` holds. It reads the wire and the contract,
/// not the code that made the vector.
fn forms_in(form: ValueForm, wire: &WireValue, found: &mut BTreeSet<Form>) {
    match form {
        ValueForm::Uuid
        | ValueForm::Text { .. }
        | ValueForm::WholeNumber { .. }
        | ValueForm::Duration
        | ValueForm::Time => {}
        ValueForm::Codes(union) => {
            let value = code_values(union)
                .into_iter()
                .find(|value| Some(*value) == wire.as_str())
                .unwrap_or_else(|| panic!("{wire} is no code of {}", union.alias_name));
            let _new = found.insert(Form::Code {
                union: union.alias_name,
                value,
            });
        }
        ValueForm::List { item, .. } => {
            for one in wire.as_array().expect("a list is an array") {
                forms_in(*item, one, found);
            }
        }
        ValueForm::Named(type_name) => forms_in_closed_type(type_name, wire, found),
    }
}

fn forms_in_closed_type(type_name: &'static str, wire: &WireValue, found: &mut BTreeSet<Form>) {
    match value_type(type_name).shape {
        NamedShape::Choice { values } => {
            let value = values
                .iter()
                .find(|value| Some(value.value) == wire.as_str())
                .unwrap_or_else(|| panic!("{wire} is no value of {type_name}"));
            let _new = found.insert(Form::Member {
                type_name,
                member: value.value,
            });
        }
        NamedShape::Variants { variants } => {
            let parts = wire.as_array().expect("a variant is an array");
            let variant = variants
                .iter()
                .find(|variant| Some(variant.tag) == parts[0].as_str())
                .unwrap_or_else(|| panic!("{wire} is no variant of {type_name}"));
            let _new = found.insert(Form::Member {
                type_name,
                member: variant.tag,
            });
            for (field, one) in variant.fields.iter().zip(&parts[1..]) {
                forms_in(field.form, one, found);
            }
        }
    }
}

/// The forms that the event of the wire value `wire` holds.
fn forms_of_event(wire: &WireValue) -> BTreeSet<Form> {
    let parts = wire.as_array().expect("an event is an array");
    let event = EVENT_TYPES
        .iter()
        .find(|event| Some(event.name) == parts[0].as_str())
        .unwrap_or_else(|| panic!("{wire} is no event of the contract"));
    let mut found = BTreeSet::new();
    for (field, one) in event.fields.iter().zip(&parts[1..]) {
        forms_in(field.form, one, &mut found);
    }
    found
}

/// A wire value of the form `form`. It holds `goal` when a value of the form can hold it; every other place has the
/// first value or variant of its type.
fn wire_with(form: ValueForm, goal: &Form) -> WireValue {
    match form {
        ValueForm::Uuid => json!("0192f6a1-7b3c-7d4e-8f00-0123456789ab"),
        ValueForm::Text { .. } => json!("a text"),
        ValueForm::WholeNumber { min, .. } => json!(min.max(1)),
        ValueForm::Duration => json!(1_500_000_000_u64),
        ValueForm::Time => json!(1_700_000_000_123_456_789_i64),
        ValueForm::Codes(union) => {
            let values = code_values(union);
            let wanted = values.iter().find(|value| {
                *goal
                    == Form::Code {
                        union: union.alias_name,
                        value,
                    }
            });
            json!(wanted.unwrap_or(&values[0]))
        }
        ValueForm::List { item, .. } => json!([wire_with(*item, goal)]),
        ValueForm::Named(type_name) => closed_type_with(type_name, goal),
    }
}

fn closed_type_with(type_name: &'static str, goal: &Form) -> WireValue {
    let is_goal = |member| *goal == Form::Member { type_name, member };
    match value_type(type_name).shape {
        NamedShape::Choice { values } => {
            let wanted = values.iter().find(|value| is_goal(value.value));
            json!(wanted.unwrap_or(&values[0]).value)
        }
        NamedShape::Variants { variants } => {
            let holds_the_goal = |variant: &&VariantType| {
                let mut inside = BTreeSet::new();
                for field in variant.fields {
                    forms_of(field.form, &mut inside);
                }
                inside.contains(goal)
            };
            let wanted = variants
                .iter()
                .find(|variant| is_goal(variant.tag))
                .or_else(|| variants.iter().find(holds_the_goal))
                .unwrap_or(&variants[0]);
            let mut parts = vec![json!(wanted.tag)];
            parts.extend(
                wanted
                    .fields
                    .iter()
                    .map(|field| wire_with(field.form, goal)),
            );
            settle_end(wanted.fields, &mut parts);
            WireValue::Array(parts)
        }
    }
}

/// Gives the event of an ended run the end that its cause takes: the core writes no other pair, and a client refuses one.
/// `parts` holds the tag of the variant and then a value for each of `fields`.
fn settle_end(fields: &[EventField], parts: &mut [WireValue]) {
    let place_of = |name| fields.iter().position(|field| field.name == name);
    let (Some(end), Some(cause)) = (place_of("end"), place_of("cause")) else {
        return;
    };
    let kind = match parts[cause + 1][0].as_str().expect("a cause has a tag") {
        "NoCause" => RunEndKind::Completed,
        "BuiltIn" | "DeclaredError" | "WorkflowFailure" => RunEndKind::Failed,
        "Cancel" | "StoppedAtStopRequest" => RunEndKind::Cancelled,
        "Deadline" => RunEndKind::DeadlinePassed,
        other => panic!("the cause {other} has no end here"),
    };
    parts[end + 1] = json!(kind.as_str());
}

/// The event that holds `goal`.
fn event_with(goal: &Form) -> AnyEvent {
    let event = EVENT_TYPES
        .iter()
        .find(|event| {
            let mut inside = BTreeSet::new();
            for field in event.fields {
                forms_of(field.form, &mut inside);
            }
            inside.contains(goal)
        })
        .unwrap_or_else(|| panic!("no event holds {goal:?}"));
    let mut parts = vec![json!(event.name)];
    parts.extend(event.fields.iter().map(|field| wire_with(field.form, goal)));
    let wire = WireValue::Array(parts);
    decode_event(&wire).unwrap_or_else(|refusal| panic!("{goal:?}: {wire}: {refusal:?}"))
}

/// The vectors of the forms that none of `written` holds, in the order of the forms. A form that an earlier one of them
/// holds gets none, so no two vectors are the same event.
pub(super) fn form_vectors(written: &[(String, AnyEvent)]) -> Vec<(String, AnyEvent)> {
    let forms_of =
        |event: &AnyEvent| forms_of_event(&encode_event(event).expect("a vector encodes"));
    let mut reached: BTreeSet<Form> = written
        .iter()
        .flat_map(|(_, event)| forms_of(event))
        .collect();
    let mut made = Vec::new();
    for goal in all_forms() {
        if !reached.contains(&goal) {
            let event = event_with(&goal);
            reached.extend(forms_of(&event));
            made.push((goal.vector_name(), event));
        }
    }
    made
}

/// A new variant, value or code of the contract without a vector fails here, and a client that does not read it fails
/// its own test of the vectors.
#[test]
fn every_form_of_the_event_contract_has_a_vector() {
    let mut reached = BTreeSet::new();
    for (_, event) in vector_events() {
        reached.extend(forms_of_event(
            &encode_event(&event).expect("a vector encodes"),
        ));
    }
    let missing: Vec<Form> = all_forms().difference(&reached).cloned().collect();
    assert!(missing.is_empty(), "no vector holds {missing:?}");
}

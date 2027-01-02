//! The events of the history of a workflow run, as a TypeScript module of the
//! page, from the schema of the event contract.

use std::collections::BTreeSet;
use std::fmt::Write;

use crate::web::event_json::{named_type, VARIANT_NAME};
use perennial_core_model::events::{
    EventField, EventNamedValue, NamedShape, NamedType, ValueForm, WorkflowRunNotice,
};

const HEADER: &str = "\
// The events of the history of a workflow run. The core test
// `web::page_contract_tests` writes this file from the event contract; do not
// edit it. Run that test with PERENNIAL_UPDATE_PAGE_CONTRACT=1 to write it again.
";

/// The TypeScript type of a value, with the named types that it needs added
/// to `needed`.
fn type_text(form: &ValueForm, needed: &mut BTreeSet<&'static str>) -> String {
    match form {
        ValueForm::Uuid | ValueForm::Text { .. } | ValueForm::Time => "string".to_owned(),
        ValueForm::WholeNumber { .. } | ValueForm::Duration => "number".to_owned(),
        ValueForm::Codes(union) => union
            .catalogs
            .iter()
            .flat_map(|catalog| catalog.members)
            .map(|member| format!("'{}'", member.value))
            .collect::<Vec<_>>()
            .join(" | "),
        ValueForm::Named(name) => {
            let _known = needed.insert(name);
            (*name).to_owned()
        }
        ValueForm::List { item, .. } => format!("({})[]", type_text(item, needed)),
    }
}

fn field_text(field: &EventField, needed: &mut BTreeSet<&'static str>) -> String {
    assert_ne!(field.name, VARIANT_NAME, "a field has the name of the tag");
    format!("; {}: {}", field.name, type_text(&field.form, needed))
}

/// The declaration of `named`, one member of its union on each line.
fn declaration(named: &NamedType, needed: &mut BTreeSet<&'static str>) -> String {
    let members: Vec<String> = match named.shape {
        NamedShape::Choice { values } => values
            .iter()
            .map(|value| format!("'{}'", value.value))
            .collect(),
        NamedShape::Variants { variants } => variants
            .iter()
            .map(|variant| {
                let fields: String = variant
                    .fields
                    .iter()
                    .map(|field| field_text(field, needed))
                    .collect();
                format!("{{ {VARIANT_NAME}: '{}'{fields} }}", variant.tag)
            })
            .collect(),
    };
    let mut text = format!("export type {} =", named.name);
    for member in members {
        write!(text, "\n  | {member}").expect("write to a string");
    }
    text.push_str(";\n");
    text
}

/// The text of `webui/src/types/history-events.ts`: the workflow run event and
/// every type that it needs.
pub(super) fn module_text() -> String {
    let mut text = HEADER.to_owned();
    let mut written = BTreeSet::new();
    let mut needed = BTreeSet::from([WorkflowRunNotice::NAMED.name]);
    // Each round writes one type of a finite list, so the loop ends.
    while let Some(name) = needed.difference(&written).next().copied() {
        let _new = written.insert(name);
        text.push('\n');
        text.push_str(&declaration(named_type(name), &mut needed));
    }
    text
}

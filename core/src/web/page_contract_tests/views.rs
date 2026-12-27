//! Examples of every web view with every variant, as a TypeScript module of
//! the page. Each example is a view struct, so a new field does not compile
//! before an example holds it.

mod parts;
mod runs;
mod server;
mod workflows;

use chrono::{DateTime, TimeDelta, Utc};
use serde::Serialize;
use uuid::Uuid;

/// One exported constant of the module: its name, the page type that must
/// describe it, and its JSON.
pub(super) struct Example {
    name: &'static str,
    page_type: &'static str,
    json: String,
}

impl Example {
    /// The example `name` of the page type `page_type`.
    fn of<T: Serialize>(name: &'static str, page_type: &'static str, view: &T) -> Self {
        let json = serde_json::to_string_pretty(view)
            .unwrap_or_else(|error| panic!("the example {name} serializes: {error}"));
        Self {
            name,
            page_type,
            json,
        }
    }

    fn declaration(&self) -> String {
        let Self {
            name,
            page_type,
            json,
        } = self;
        format!("export const {name} = {json} satisfies {page_type};\n")
    }
}

/// The time `micros` microseconds after the first instant of the examples.
fn at(micros: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_798_000_000, 0).expect("a time of the examples")
        + TimeDelta::microseconds(micros)
}

/// The time `seconds` after the first instant of the examples.
fn at_second(seconds: i64) -> DateTime<Utc> {
    at(seconds * 1_000_000)
}

/// The run id number `number` of the examples: a version 7 UUID.
fn run_id(number: u16) -> Uuid {
    Uuid::from_u128(0x0190_a3c0_0000_7000_8000_0000_0000_0000 | u128::from(number))
}

const HEADER: &str = "\
// Examples of the JSON of the web routes, with each field and each variant.
// The core test `web::page_contract_tests` writes this file from the views of
// the server; do not edit it. Run that test with PERENNIAL_UPDATE_PAGE_CONTRACT=1
// to write it again. A field or a variant that the page types do not hold is
// an error of the type check in this file.
";

/// The import of every page type that `examples` name, in name order.
fn import_line(examples: &[Example]) -> String {
    let mut names: Vec<&str> = examples
        .iter()
        .flat_map(|example| {
            example
                .page_type
                .split(|character: char| !character.is_ascii_alphanumeric())
        })
        .filter(|name| !name.is_empty())
        .collect();
    names.sort_unstable();
    names.dedup();
    let lines: String = names.iter().map(|name| format!("  {name},\n")).collect();
    format!("import type {{\n{lines}}} from '@/types/api';\n")
}

/// The text of `webui/src/test/server-views.ts`.
pub(super) fn module_text() -> String {
    let examples: Vec<Example> = runs::examples()
        .into_iter()
        .chain(workflows::examples())
        .chain(server::examples())
        .collect();
    let mut text = format!("{HEADER}\n{}", import_line(&examples));
    for example in &examples {
        text.push('\n');
        text.push_str(&example.declaration());
    }
    text
}

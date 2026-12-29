//! Renders `src/engine/reason_codes.ts`: every code text of the closed reason
//! catalogs of API v10 (`AnyReasonCode`), so a stored returned-outcome reason
//! is checked against the model and never taken on trust.
//!
//! The source is the fixture `model/reason-catalogs.toml`: the nine catalogs of
//! `AnyReasonCode`, copied from the API model by
//! `scripts/sync_model_reason_catalogs.sh`. The generated module checks itself
//! against the hand-written `AnyReasonCode` type in both directions, so `tsc`
//! fails when the list and the type differ.

use std::collections::BTreeSet;

use crate::output::{package_file, GeneratedFile};
use crate::ts_text::{module_text, string_literal};

/// The path of the module, relative to the package folder.
pub const REASON_CODES_PATH: &str = "src/engine/reason_codes.ts";

/// The fixture, in the order of the members of `AnyReasonCode`.
const MODEL_REASON_CATALOGS: &str = include_str!("../model/reason-catalogs.toml");

/// The catalogs that `AnyReasonCode` is the union of, in the order of the type.
pub const ANY_REASON_CATALOGS: [&str; 9] = [
    "TransientCode",
    "DeployCode",
    "CallerTransactionCode",
    "InvalidCallCode",
    "ReasonCode",
    "BuiltInCode",
    "WorkflowFailureCause",
    "CancelCause",
    "DeadlineCause",
];

/// The generated `reason_codes.ts` module. Pure.
pub fn generated_files() -> Vec<GeneratedFile> {
    vec![package_file(
        REASON_CODES_PATH,
        render_reason_codes_module(),
    )]
}

/// The members of the catalog `name` in the fixture. The fixture is part of
/// this program: a catalog that is missing or has a member that is not text
/// is a defect of the fixture, and stops the program with the catalog name.
pub fn model_catalog_members(name: &str) -> Vec<String> {
    let model = MODEL_REASON_CATALOGS
        .parse::<toml::Table>()
        .expect("model/reason-catalogs.toml is TOML");
    let members = model
        .get("catalog")
        .and_then(toml::Value::as_table)
        .and_then(|catalogs| catalogs.get(name))
        .and_then(toml::Value::as_table)
        .and_then(|catalog| catalog.get("members"))
        .and_then(toml::Value::as_array)
        .unwrap_or_else(|| panic!("model/reason-catalogs.toml has no members list for {name}"));
    members
        .iter()
        .map(|member| {
            member
                .as_str()
                .unwrap_or_else(|| panic!("a member of {name} in the fixture is not text"))
                .to_owned()
        })
        .collect()
}

/// Every code of the nine catalogs, each once, in the order of the first
/// catalog that lists it. A code that two catalogs list (`END_JOIN_NOT_MET`)
/// is one code. Pure.
pub fn any_reason_codes() -> Vec<String> {
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut codes = Vec::new();
    for catalog in ANY_REASON_CATALOGS {
        for code in model_catalog_members(catalog) {
            if seen.insert(code.clone()) {
                codes.push(code);
            }
        }
    }
    codes
}

/// The full text of `reason_codes.ts`. Pure.
pub fn render_reason_codes_module() -> String {
    let codes = any_reason_codes();
    assert!(
        !codes.is_empty(),
        "the reason catalogs of the model are empty"
    );
    let mut list = String::from("const REASON_CODES = [\n");
    for code in &codes {
        list.push_str(&format!("  {},\n", string_literal(code)));
    }
    list.push_str("] as const;");
    module_text(&[
        "// The list is the closed reason catalogs of the API model (`AnyReasonCode`). `tsc` checks it against the type\n\
         // in both directions: a listed code outside the type, and a code of the type outside the list, are errors."
            .to_owned(),
        "import type { AnyReasonCode } from \"../api/types.ts\";".to_owned(),
        list,
        "type ListedReasonCode = (typeof REASON_CODES)[number];".to_owned(),
        "type MustBeTrue<T extends true> = T;".to_owned(),
        "/** True when every listed code is a code of `AnyReasonCode`. A listed code outside the type is a type error. */\n\
         export type EveryListedCodeIsReasonCode = MustBeTrue<[Exclude<ListedReasonCode, AnyReasonCode>] extends [never] ? true : false>;"
            .to_owned(),
        "/** True when every code of `AnyReasonCode` is listed. A code of the type that the list lacks is a type error. */\n\
         export type EveryReasonCodeIsListed = MustBeTrue<[Exclude<AnyReasonCode, ListedReasonCode>] extends [never] ? true : false>;"
            .to_owned(),
        "export const ANY_REASON_CODES: ReadonlySet<string> = new Set<string>(REASON_CODES);".to_owned(),
        "/** True when `code` is one code of the closed reason catalogs of API v10. */\n\
         export function isAnyReasonCode(code: string): code is AnyReasonCode {\n  \
         return ANY_REASON_CODES.has(code);\n}"
            .to_owned(),
    ])
}

#[cfg(test)]
mod tests {
    use perennial_core::catalog::{
        BuiltInCode, CancelCause, DeadlineCause, DeployCode, InvalidCallCode, TransientCode,
        WorkflowFailureCause,
    };

    use super::*;

    #[test]
    fn the_fixture_has_the_nine_catalogs_and_no_code_twice_in_one_catalog() {
        for catalog in ANY_REASON_CATALOGS {
            let members = model_catalog_members(catalog);
            let distinct: BTreeSet<&String> = members.iter().collect();
            assert!(!members.is_empty(), "{catalog} has no member");
            assert_eq!(
                distinct.len(),
                members.len(),
                "{catalog} lists a code twice"
            );
        }
    }

    #[test]
    fn a_code_that_two_catalogs_list_is_one_code_at_its_first_place() {
        let codes = any_reason_codes();
        let places: Vec<usize> = codes
            .iter()
            .enumerate()
            .filter(|(_, code)| code.as_str() == "END_JOIN_NOT_MET")
            .map(|(place, _)| place)
            .collect();
        assert_eq!(places.len(), 1);
        let first_catalogs: BTreeSet<String> = [
            "TransientCode",
            "DeployCode",
            "CallerTransactionCode",
            "InvalidCallCode",
        ]
        .iter()
        .flat_map(|name| model_catalog_members(name))
        .collect();
        assert!(!first_catalogs.contains("END_JOIN_NOT_MET"));
        let reason_place = places[0];
        let before_reason_codes: usize = [
            "TransientCode",
            "DeployCode",
            "CallerTransactionCode",
            "InvalidCallCode",
        ]
        .iter()
        .map(|name| model_catalog_members(name).len())
        .sum();
        assert!(
            reason_place >= before_reason_codes,
            "the code stays at the place of the ReasonCode catalog"
        );
    }

    #[test]
    fn the_module_lists_every_code_once_and_checks_itself_against_the_type() {
        let rendered = render_reason_codes_module();
        let codes = any_reason_codes();
        for code in &codes {
            assert_eq!(
                rendered
                    .matches(&format!("  {},\n", string_literal(code)))
                    .count(),
                1,
                "{code} is listed once"
            );
        }
        assert!(rendered.contains("] as const;"));
        assert!(rendered.contains("export type EveryListedCodeIsReasonCode"));
        assert!(rendered.contains("export type EveryReasonCodeIsListed"));
        assert!(rendered
            .contains("export function isAnyReasonCode(code: string): code is AnyReasonCode"));
    }

    fn texts<'a>(codes: impl Iterator<Item = &'a str>) -> BTreeSet<String> {
        codes.map(str::to_owned).collect()
    }

    fn fixture_set(catalog: &str) -> BTreeSet<String> {
        model_catalog_members(catalog).into_iter().collect()
    }

    #[test]
    fn the_catalogs_that_the_core_holds_equal_the_fixture() {
        assert_eq!(
            texts(TransientCode::ALL.iter().map(|code| code.as_str())),
            fixture_set("TransientCode")
        );
        assert_eq!(
            texts(DeployCode::ALL.iter().map(|code| code.as_str())),
            fixture_set("DeployCode")
        );
        assert_eq!(
            texts(BuiltInCode::ALL.iter().map(|code| code.as_str())),
            fixture_set("BuiltInCode")
        );
        assert_eq!(
            texts(WorkflowFailureCause::ALL.iter().map(|code| code.as_str())),
            fixture_set("WorkflowFailureCause")
        );
        assert_eq!(
            texts(CancelCause::ALL.iter().map(|code| code.as_str())),
            fixture_set("CancelCause")
        );
        assert_eq!(
            texts(DeadlineCause::ALL.iter().map(|code| code.as_str())),
            fixture_set("DeadlineCause")
        );
    }

    /// The model lists four `InvalidCallCode` members that only the Python or TypeScript client gives; the core holds none.
    const INVALID_CALL_CODES_OUTSIDE_THE_CORE: [&str; 4] = [
        "WORKER_ENTRY_NOT_RERUNNABLE",
        "TEXT_NOT_UTF8",
        "CALLER_TRANSACTION_NOT_OPEN",
        "OPTION_KEY_UNKNOWN",
    ];

    #[test]
    fn the_invalid_call_codes_are_the_core_catalog_and_the_codes_only_two_clients_give() {
        let mut expected = texts(InvalidCallCode::ALL.iter().map(|code| code.as_str()));
        expected.extend(
            INVALID_CALL_CODES_OUTSIDE_THE_CORE
                .iter()
                .map(|code| (*code).to_owned()),
        );
        assert_eq!(expected, fixture_set("InvalidCallCode"));
    }
}

//! Renders `src/_catalog/check_rules.ts`: the rule table of the client checks
//! (`perennial-check-rules`), so every client reports the same rule text.

use perennial_check_rules::{Detection, Entry, Floor, Hint, Language, Rule, RULES};

use crate::output::{catalog_file, GeneratedFile};
use crate::ts_text::{module_text, string_literal};

/// The stem of the module in the catalog folder.
pub const CHECK_RULES_MODULE: &str = "check_rules";

/// The generated `check_rules.ts` module. Pure.
pub fn generated_files() -> Vec<GeneratedFile> {
    vec![catalog_file(
        CHECK_RULES_MODULE,
        render_check_rules_module(),
    )]
}

const TYPES: &str = r#"export type FloorEntry =
  | { readonly kind: "PATH"; readonly text: string }
  | { readonly kind: "FORM"; readonly text: string };

/** What a language refuses for one code: these forms, at least; or nothing, because the mistake does not exist there. */
export type LanguageFloor =
  | { readonly kind: "REFUSES"; readonly entries: readonly FloorEntry[] }
  | { readonly kind: "NOT_A_MISTAKE" };

/** The floor list of each language for one code of the body scan. */
export interface BodyScanFloors {
  readonly python: LanguageFloor;
  readonly typescript: LanguageFloor;
  readonly rust: LanguageFloor;
}

/** The rule of one client check code. */
export interface CheckRule {
  readonly code: CheckProblemCode;
  readonly text: string;
  readonly replacement:
    | { readonly kind: "REPLACE_WITH"; readonly text: string }
    | { readonly kind: "NO_REPLACEMENT" };
  readonly floors:
    | { readonly kind: "BODY_SCAN"; readonly floors: BodyScanFloors }
    | { readonly kind: "NO_FLOOR_LIST" };
}"#;

fn entry_text(entry: Entry) -> String {
    match entry {
        Entry::Path(path) => format!("{{ kind: \"PATH\", text: {} }}", string_literal(path)),
        Entry::Form(form) => format!("{{ kind: \"FORM\", text: {} }}", string_literal(form)),
    }
}

fn floor_text(floor: Floor) -> String {
    match floor {
        Floor::NotAMistake => "{ kind: \"NOT_A_MISTAKE\" }".to_owned(),
        Floor::Refuses(entries) => {
            let items: Vec<String> = entries.iter().map(|entry| entry_text(*entry)).collect();
            format!("{{ kind: \"REFUSES\", entries: [{}] }}", items.join(", "))
        }
    }
}

fn rule_text(rule: &Rule) -> String {
    let replacement = match rule.hint {
        Hint::Replace(text) => format!(
            "{{ kind: \"REPLACE_WITH\", text: {} }}",
            string_literal(text)
        ),
        Hint::NoReplacement => "{ kind: \"NO_REPLACEMENT\" }".to_owned(),
    };
    let floors = match rule.detection {
        Detection::NoFloorList => "{ kind: \"NO_FLOOR_LIST\" }".to_owned(),
        Detection::BodyScan(floors) => format!(
            "{{ kind: \"BODY_SCAN\", floors: {{ python: {}, typescript: {}, rust: {} }} }}",
            floor_text(floors.of(Language::Python)),
            floor_text(floors.of(Language::TypeScript)),
            floor_text(floors.of(Language::Rust)),
        ),
    };
    format!(
        "  {{\n    code: CheckProblemCode.{},\n    text: {},\n    replacement: {replacement},\n    floors: {floors},\n  }},\n",
        rule.code,
        string_literal(rule.text),
    )
}

/// The text of `check_rules.ts`. Pure.
pub fn render_check_rules_module() -> String {
    let mut table = String::from("export const CHECK_RULES: readonly CheckRule[] = [\n");
    for rule in RULES
        .iter()
        .filter(|rule| rule.clients.includes(Language::TypeScript))
    {
        table.push_str(&rule_text(rule));
    }
    table.push_str("];");
    let lookup = "export function ruleOf(code: CheckProblemCode): CheckRule | undefined {\n  return CHECK_RULES.find((rule) => rule.code === code);\n}";
    module_text(&[
        "import { CheckProblemCode } from \"./catalog.ts\";".to_owned(),
        TYPES.to_owned(),
        table,
        lookup.to_owned(),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_module_holds_each_rule_of_the_table() {
        let rendered = render_check_rules_module();
        for rule in RULES
            .iter()
            .filter(|rule| rule.clients.includes(Language::TypeScript))
        {
            assert!(rendered.contains(&format!("code: CheckProblemCode.{},", rule.code)));
        }
        for rule in RULES
            .iter()
            .filter(|rule| !rule.clients.includes(Language::TypeScript))
        {
            assert!(!rendered.contains(&format!("code: CheckProblemCode.{},", rule.code)));
        }
    }
}

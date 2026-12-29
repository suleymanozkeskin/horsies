//! Render `_catalog/check_rules.py`: the rule table of the client checks
//! (`perennial-check-rules`), so every client reports the same rule text.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use perennial_check_rules::{Detection, Entry, Floor, Hint, Language, Rule, RULES};

use crate::python_text::{string_literal, GENERATED_HEADER};

/// The file name of the module inside `_catalog/`.
pub const CHECK_RULES_MODULE_FILE: &str = "check_rules.py";

const PRELUDE: &str = "from __future__ import annotations\n\n\
from dataclasses import dataclass\n\
from typing import Final, Literal\n\n\
from perennial._catalog.catalog import CheckProblemCode\n\
from perennial._reasons import PerennialDefect\n\n\
__all__ = ['BodyScanFloors', 'CHECK_RULES', 'CheckRule', 'FloorEntry', 'LanguageFloor', 'rule_of']\n\n\n\
@dataclass(frozen=True, slots=True)\n\
class FloorEntry:\n\
\x20   \"\"\"One form that a body scan refuses: a path of a call or member read, or a form of syntax in words.\"\"\"\n\n\
\x20   kind: Literal['PATH', 'FORM']\n\
\x20   text: str\n\n\n\
LanguageFloor = tuple[FloorEntry, ...] | Literal['NOT_A_MISTAKE']\n\
\"\"\"What a language refuses for one code: these forms, at least; or nothing, because the mistake does not exist there.\"\"\"\n\n\n\
@dataclass(frozen=True, slots=True)\n\
class BodyScanFloors:\n\
\x20   \"\"\"The floor list of each language for one code of the body scan.\"\"\"\n\n\
\x20   python: LanguageFloor\n\
\x20   typescript: LanguageFloor\n\
\x20   rust: LanguageFloor\n\n\n\
@dataclass(frozen=True, slots=True)\n\
class CheckRule:\n\
\x20   \"\"\"The rule of one client check code.\"\"\"\n\n\
\x20   code: CheckProblemCode\n\
\x20   text: str\n\
\x20   replacement: str | Literal['NO_REPLACEMENT']\n\
\x20   floors: BodyScanFloors | Literal['NO_FLOOR_LIST']\n\n\n";

fn entry_text(entry: Entry) -> String {
    match entry {
        Entry::Path(path) => format!("FloorEntry('PATH', {})", string_literal(path)),
        Entry::Form(form) => format!("FloorEntry('FORM', {})", string_literal(form)),
    }
}

fn floor_text(floor: Floor) -> String {
    match floor {
        Floor::NotAMistake => "'NOT_A_MISTAKE'".to_owned(),
        Floor::Refuses(entries) => {
            let items: Vec<String> = entries.iter().map(|entry| entry_text(*entry)).collect();
            format!("({},)", items.join(", "))
        }
    }
}

fn rule_text(rule: &Rule) -> String {
    let replacement = match rule.hint {
        Hint::Replace(text) => string_literal(text),
        Hint::NoReplacement => "'NO_REPLACEMENT'".to_owned(),
    };
    let floors = match rule.detection {
        Detection::NoFloorList => "'NO_FLOOR_LIST'".to_owned(),
        Detection::BodyScan(floors) => format!(
            "BodyScanFloors(python={}, typescript={}, rust={})",
            floor_text(floors.of(Language::Python)),
            floor_text(floors.of(Language::TypeScript)),
            floor_text(floors.of(Language::Rust)),
        ),
    };
    format!(
        "    CheckRule(\n        code=CheckProblemCode.{},\n        text={},\n        replacement={replacement},\n        floors={floors},\n    ),\n",
        rule.code,
        string_literal(rule.text),
    )
}

/// The text of `_catalog/check_rules.py`. Pure.
pub fn render_check_rules_module() -> String {
    let mut text = format!(
        "{GENERATED_HEADER}\n\"\"\"The rule table of the client checks, from perennial-check-rules.\"\"\"\n\n{PRELUDE}"
    );
    text.push_str("CHECK_RULES: Final[tuple[CheckRule, ...]] = (\n");
    for rule in RULES
        .iter()
        .filter(|rule| rule.clients.includes(Language::Python))
    {
        text.push_str(&rule_text(rule));
    }
    text.push_str(")\n\n\n");
    text.push_str(
        "def rule_of(code: CheckProblemCode) -> CheckRule:\n\
\x20   \"\"\"The rule of a client check code. A code that no client produces is a `PerennialDefect`.\"\"\"\n\
\x20   for rule in CHECK_RULES:\n\
\x20       if rule.code is code:\n\
\x20           return rule\n\
\x20   raise PerennialDefect('check rules', f'no client check rule has the code {code.value}')\n",
    );
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_module_holds_each_rule_of_the_table() {
        let rendered = render_check_rules_module();
        for rule in RULES
            .iter()
            .filter(|rule| rule.clients.includes(Language::Python))
        {
            assert!(rendered.contains(&format!("code=CheckProblemCode.{},", rule.code)));
        }
        for rule in RULES
            .iter()
            .filter(|rule| !rule.clients.includes(Language::Python))
        {
            assert!(!rendered.contains(&format!("code=CheckProblemCode.{},", rule.code)));
        }
        assert!(rendered.contains("FloorEntry('PATH', 'time.time')"));
    }
}

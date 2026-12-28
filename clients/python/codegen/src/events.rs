//! Render the event contract of perennial-core (`EVENT_CONTRACT`) as
//! `_catalog/events.py` using flat result unions (`AnyEvent | EventDecodeError`).

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use std::collections::BTreeMap;

use perennial_core::events::{
    CodeUnion, EventContract, EventField, FieldAccess, NamedShape, NamedType, ValueForm,
    MAX_REFUSED_NAME_CHARS,
};

use crate::python_text::{docstring, snake_case, string_literal, GENERATED_HEADER};

/// The file name of the events module inside `_catalog/`.
pub const EVENTS_MODULE_FILE: &str = "events.py";

const DATACLASS: &str = "@dataclass(frozen=True, slots=True, kw_only=True)";

const FIXED_EXPORTS: [&str; 7] = [
    "AnyEvent",
    "EVENT_TYPES",
    "NotAnEvent",
    "UnknownEventType",
    "MalformedEvent",
    "EventDecodeError",
    "decode_event",
];

#[derive(Default)]
struct Usage {
    uuid: bool,
    text: bool,
    whole_number: bool,
    duration: bool,
    time: bool,
    choice: bool,
    variants: bool,
    list: bool,
    internal: bool,
    unions: Vec<&'static CodeUnion>,
}

impl Usage {
    fn of(contract: &EventContract) -> Self {
        let mut usage = Self::default();
        for field in contract_fields(contract) {
            usage.record_form(field.form);
            if matches!(field.access, FieldAccess::Internal) {
                usage.internal = true;
            }
        }
        for named in contract.value_types {
            match named.shape {
                NamedShape::Choice { .. } => usage.choice = true,
                NamedShape::Variants { .. } => usage.variants = true,
            }
        }
        usage
    }

    fn record_form(&mut self, form: ValueForm) {
        match form {
            ValueForm::Uuid => self.uuid = true,
            ValueForm::Text { .. } => self.text = true,
            ValueForm::WholeNumber { .. } => self.whole_number = true,
            ValueForm::Duration => {
                self.duration = true;
                self.whole_number = true;
            }
            ValueForm::Time => {
                self.time = true;
                self.whole_number = true;
            }
            ValueForm::Codes(union) => {
                if !self.unions.contains(&union) {
                    self.unions.push(union);
                }
            }
            ValueForm::Named(_) => {}
            ValueForm::List { item, .. } => {
                self.list = true;
                self.record_form(*item);
            }
        }
    }
}

fn contract_fields(contract: &EventContract) -> Vec<EventField> {
    let mut fields: Vec<EventField> = contract
        .events
        .iter()
        .flat_map(|event| event.fields.iter().copied())
        .collect();
    for named in contract.value_types {
        if let NamedShape::Variants { variants } = named.shape {
            fields.extend(
                variants
                    .iter()
                    .flat_map(|variant| variant.fields.iter().copied()),
            );
        }
    }
    fields
}

/// True when a code union has a single catalog with the same name as its alias
/// (so importing the catalog class already binds the alias name).
fn is_identity_union(union: &CodeUnion) -> bool {
    matches!(
        union.catalogs,
        [single] if single.type_name == union.alias_name
    )
}

/// Render `_catalog/events.py`.
pub fn render_events_module(contract: &EventContract) -> String {
    let usage = Usage::of(contract);
    let mut text = format!("{GENERATED_HEADER}\n");
    text.push_str("\"\"\"Lifecycle events generated from perennial-core.\"\"\"\n\n");
    text.push_str(&render_imports(&usage));
    text.push_str(&render_all_list(contract, &usage));
    text.push_str(&format!(
        "\nEVENT_CONTRACT_VERSION: Final = {}\n",
        contract.version
    ));
    for union in &usage.unions {
        if !is_identity_union(union) {
            text.push_str("\n\n");
            text.push_str(&render_code_union(union));
        }
    }
    for named in contract.value_types {
        text.push_str(&render_value_type(named));
    }
    for event in contract.events {
        text.push_str("\n\n");
        text.push_str(&render_record_class(event.name, event.doc, event.fields));
    }
    text.push_str("\n\n");
    text.push_str(&render_event_union(contract));
    text.push_str(&render_error_classes());
    text.push_str(&render_decode_event(contract));
    text.push_str(&render_helpers(&usage));
    for union in &usage.unions {
        text.push_str(&render_code_union_reader(union));
    }
    for named in contract.value_types {
        text.push_str(&render_value_reader(named));
    }
    for event in contract.events {
        text.push_str(&render_record_reader(event.name, event.fields));
    }
    text
}

fn render_imports(usage: &Usage) -> String {
    let mut text = String::from("from __future__ import annotations\n\n");
    if usage.list {
        text.push_str("import json\n");
    }
    if usage.uuid {
        text.push_str("import uuid\n");
    }
    if usage.list {
        text.push_str("from collections.abc import Callable\n");
    }
    text.push_str(match usage.internal {
        true => "from dataclasses import dataclass, field\n",
        false => "from dataclasses import dataclass\n",
    });
    let mut dt_names: Vec<&str> = Vec::new();
    if usage.time {
        dt_names.push("datetime");
    }
    if usage.duration || usage.time {
        dt_names.push("timedelta");
    }
    if usage.time {
        dt_names.push("timezone");
    }
    if !dt_names.is_empty() {
        text.push_str(&format!("from datetime import {}\n", dt_names.join(", ")));
    }
    let typing_names = match usage.choice {
        true => "Final, Literal, cast",
        false => "Final, cast",
    };
    text.push_str(&format!("from typing import {typing_names}\n\n"));
    let mut catalog_imports: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    for union in &usage.unions {
        for catalog in union.catalogs {
            let names = catalog_imports.entry(catalog.module).or_default();
            if !names.contains(&catalog.type_name) {
                names.push(catalog.type_name);
            }
        }
    }
    for (module, names) in &mut catalog_imports {
        names.sort_unstable();
        text.push_str(&format!(
            "from perennial._catalog.{module} import {}\n",
            names.join(", ")
        ));
    }
    text.push('\n');
    text
}

fn render_all_list(contract: &EventContract, usage: &Usage) -> String {
    let mut names: Vec<&str> = vec!["EVENT_CONTRACT_VERSION"];
    names.extend(usage.unions.iter().map(|union| union.alias_name));
    for named in contract.value_types {
        if let NamedShape::Variants { variants } = named.shape {
            names.extend(variants.iter().map(|variant| variant.type_name));
        }
        names.push(named.name);
    }
    names.extend(contract.events.iter().map(|event| event.name));
    names.extend(FIXED_EXPORTS);
    let mut text = String::from("__all__ = [\n");
    for name in names {
        text.push_str(&format!("    {},\n", string_literal(name)));
    }
    text.push_str("]\n");
    text
}

fn render_code_union(union: &CodeUnion) -> String {
    let classes: Vec<&str> = union.catalogs.iter().map(|c| c.type_name).collect();
    format!("type {} = {}\n", union.alias_name, classes.join(" | "))
}

fn render_value_type(named: &NamedType) -> String {
    match named.shape {
        NamedShape::Choice { values } => {
            let literals: Vec<String> = values.iter().map(|v| string_literal(v.value)).collect();
            format!(
                "\n\ntype {} = Literal[{}]\n",
                named.name,
                literals.join(", ")
            )
        }
        NamedShape::Variants { variants } => {
            let mut text = String::new();
            for variant in variants {
                text.push_str("\n\n");
                text.push_str(&render_record_class(
                    variant.type_name,
                    variant.doc,
                    variant.fields,
                ));
            }
            let members: Vec<&str> = variants.iter().map(|v| v.type_name).collect();
            text.push_str("\n\n");
            text.push_str(&render_union_alias(named.name, &members));
            text
        }
    }
}

fn render_union_alias(name: &str, members: &[&str]) -> String {
    match members {
        [single] => format!("type {name} = {single}\n"),
        _ => format!("type {name} = {}\n", members.join(" | ")),
    }
}

fn python_type(form: ValueForm) -> String {
    match form {
        ValueForm::Uuid => "uuid.UUID".to_owned(),
        ValueForm::Text { .. } => "str".to_owned(),
        ValueForm::WholeNumber { .. } => "int".to_owned(),
        ValueForm::Duration => "timedelta".to_owned(),
        ValueForm::Time => "datetime".to_owned(),
        ValueForm::Codes(union) => union.alias_name.to_owned(),
        ValueForm::Named(name) => name.to_owned(),
        ValueForm::List { item, .. } => format!("tuple[{}, ...]", python_type(*item)),
    }
}

fn render_record_class(class: &str, doc: &str, fields: &[EventField]) -> String {
    let mut text = format!("{DATACLASS}\nclass {class}:\n");
    let class_doc = docstring(doc, "    ");
    let has_doc = class_doc.is_some();
    if let Some(rendered) = class_doc {
        text.push_str(&rendered);
    }
    if fields.is_empty() && !has_doc {
        text.push_str("    pass\n");
    }
    for (position, field) in fields.iter().enumerate() {
        if position > 0 || has_doc {
            text.push('\n');
        }
        let annotation = python_type(field.form);
        match field.access {
            FieldAccess::Public => text.push_str(&format!("    {}: {annotation}\n", field.name)),
            FieldAccess::Internal => text.push_str(&format!(
                "    {}: {annotation} = field(repr=False)\n",
                field.name
            )),
        }
    }
    text
}

fn render_event_union(contract: &EventContract) -> String {
    let names: Vec<&str> = contract.events.iter().map(|event| event.name).collect();
    let mut text = render_union_alias("AnyEvent", &names);
    text.push_str("\nEVENT_TYPES: Final = (\n");
    for name in &names {
        text.push_str(&format!("    {name},\n"));
    }
    text.push_str(")\n");
    text
}

fn render_error_classes() -> String {
    format!(
        "\n\n{DATACLASS}\nclass NotAnEvent:\n    pass\n\n\n\
         {DATACLASS}\nclass UnknownEventType:\n    tag: str\n\n\n\
         {DATACLASS}\nclass MalformedEvent:\n    event: str\n    path: str\n    reason: str\n\n\n\
         type EventDecodeError = NotAnEvent | UnknownEventType | MalformedEvent\n"
    )
}

fn render_decode_event(contract: &EventContract) -> String {
    let mut text = String::from(
        "\n\ndef decode_event(wire: object) -> AnyEvent | EventDecodeError:\n\
         \x20   if not isinstance(wire, list):\n\
         \x20       return NotAnEvent()\n\
         \x20   items = cast('list[object]', wire)\n\
         \x20   if not items or not isinstance(items[0], str):\n\
         \x20       return NotAnEvent()\n\
         \x20   tag = items[0]\n\
         \x20   fields = items[1:]\n",
    );
    for (index, event) in contract.events.iter().enumerate() {
        let kw = match index == 0 {
            true => "if",
            false => "elif",
        };
        let tag = string_literal(event.name);
        text.push_str(&format!(
            "    {kw} tag == {tag}:\n        return _read_{}(fields, _At({tag}, ()))\n",
            snake_case(event.name)
        ));
    }
    text.push_str("    return UnknownEventType(tag=tag[:_MAX_REFUSED_NAME_CHARS])\n");
    text
}

fn render_helpers(usage: &Usage) -> String {
    let mut text = format!(
        "\n\n_MAX_REFUSED_NAME_CHARS: Final = {MAX_REFUSED_NAME_CHARS}\n\n\n\
         @dataclass(frozen=True, slots=True)\n\
         class _At:\n\
         \x20   event: str\n\
         \x20   path: tuple[str, ...]\n\n\
         \x20   def inside(self, name: str) -> _At:\n\
         \x20       return _At(self.event, (*self.path, name))\n\n\
         \x20   def refuse(self, reason: str) -> MalformedEvent:\n\
         \x20       return MalformedEvent(event=self.event, path='.'.join(self.path), reason=reason)\n"
    );
    if usage.whole_number {
        text.push_str(READ_WHOLE_NUMBER);
    }
    if usage.text {
        text.push_str(READ_TEXT);
    }
    if usage.uuid {
        text.push_str(READ_UUID);
    }
    if usage.duration {
        text.push_str(READ_DURATION);
    }
    if usage.time {
        text.push_str(READ_TIME);
    }
    if usage.variants {
        text.push_str(READ_VARIANT);
    }
    if usage.list {
        text.push_str(READ_LIST);
    }
    text
}

const READ_WHOLE_NUMBER: &str = "

def _read_whole_number(value: object, at: _At, low: int, high: int) -> int | MalformedEvent:
    if isinstance(value, bool) or not isinstance(value, int):
        return at.refuse('expected a whole JSON number')
    if low <= value <= high:
        return value
    return at.refuse(f'the number is outside {low}..={high}')
";

const READ_TEXT: &str = "

def _read_text(value: object, at: _At, max_chars: int) -> str | MalformedEvent:
    if not isinstance(value, str):
        return at.refuse('expected a JSON string')
    if len(value) <= max_chars:
        return value
    return at.refuse(f'the text has {len(value)} characters; the bound is {max_chars}')
";

const READ_UUID: &str = "

def _read_uuid(value: object, at: _At) -> uuid.UUID | MalformedEvent:
    if not isinstance(value, str):
        return at.refuse('expected a JSON string')
    try:
        parsed = uuid.UUID(value)
    except ValueError:
        return at.refuse('the text is not a UUID in hyphenated lower-case form')
    if str(parsed) == value:
        return parsed
    return at.refuse('the text is not a UUID in hyphenated lower-case form')
";

const READ_DURATION: &str = "

_U64_MAX: Final = 2**64 - 1


def _read_duration(value: object, at: _At) -> timedelta | MalformedEvent:
    nanos = _read_whole_number(value, at, 0, _U64_MAX)
    if isinstance(nanos, MalformedEvent):
        return nanos
    return timedelta(microseconds=nanos // 1000)
";

const READ_TIME: &str = "

_I64_MIN: Final = -(2**63)
_I64_MAX: Final = 2**63 - 1
_EPOCH: Final = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _read_time(value: object, at: _At) -> datetime | MalformedEvent:
    nanos = _read_whole_number(value, at, _I64_MIN, _I64_MAX)
    if isinstance(nanos, MalformedEvent):
        return nanos
    return _EPOCH + timedelta(microseconds=nanos // 1000)
";

const READ_VARIANT: &str = "

def _read_variant(value: object, at: _At, type_name: str) -> tuple[str, list[object]] | MalformedEvent:
    if not isinstance(value, list):
        return at.refuse('expected a JSON array')
    items = cast('list[object]', value)
    if not items or not isinstance(items[0], str):
        return at.refuse(f'a value of {type_name} is a JSON array whose first item is its variant name')
    return (items[0], items[1:])
";

const READ_LIST: &str = "

def _read_list[T](
    value: object,
    at: _At,
    max_items: int,
    max_wire_bytes: int,
    item_reader: Callable[[object, _At], T | MalformedEvent],
) -> tuple[T, ...] | MalformedEvent:
    if not isinstance(value, list):
        return at.refuse('expected a JSON array')
    items = cast('list[object]', value)
    if len(items) > max_items:
        return at.refuse(f'the list has {len(items)} items; the bound is {max_items}')
    encoded = json.dumps(items, separators=(',', ':'), ensure_ascii=False).encode('utf-8')
    if len(encoded) > max_wire_bytes:
        return at.refuse(f'the list takes {len(encoded)} wire bytes; the bound is {max_wire_bytes}')
    decoded: list[T] = []
    for index, raw_item in enumerate(items):
        item = item_reader(raw_item, at.inside(str(index)))
        if isinstance(item, MalformedEvent):
            return item
        decoded.append(item)
    return tuple(decoded)
";

fn reader_name(alias_name: &str) -> String {
    format!("_read_{}", snake_case(alias_name))
}

fn render_code_union_reader(union: &CodeUnion) -> String {
    let name = union.alias_name;
    let constant = format!("_{}_MEMBERS", snake_case(name).to_uppercase());
    let classes: Vec<&str> = union.catalogs.iter().map(|c| c.type_name).collect();
    let tuple_text = match classes.as_slice() {
        [single] => format!("({single},)"),
        many => format!("({})", many.join(", ")),
    };
    format!(
        "\n\n{constant}: Final[dict[str, {name}]] = {{\n    \
         member.value: member for catalog in {tuple_text} for member in catalog\n\
         }}\n\n\n\
         def {reader}(value: object, at: _At) -> {name} | MalformedEvent:\n    \
         if not isinstance(value, str):\n        \
         return at.refuse('expected a JSON string')\n    \
         if value in {constant}:\n        \
         return {constant}[value]\n    \
         return at.refuse(f'{name} has no value {{value[:_MAX_REFUSED_NAME_CHARS]!r}}')\n",
        reader = reader_name(name),
    )
}

fn render_value_reader(named: &NamedType) -> String {
    let name = named.name;
    let reader = reader_name(name);
    match named.shape {
        NamedShape::Choice { values } => {
            let mut text =
                format!("\n\ndef {reader}(value: object, at: _At) -> {name} | MalformedEvent:\n");
            for (index, value) in values.iter().enumerate() {
                let kw = match index == 0 {
                    true => "if",
                    false => "elif",
                };
                let lit = string_literal(value.value);
                text.push_str(&format!("    {kw} value == {lit}:\n        return {lit}\n"));
            }
            text.push_str(&format!(
                "    if isinstance(value, str):\n\
                 \x20       return at.refuse(f'{name} has no value {{value[:_MAX_REFUSED_NAME_CHARS]!r}}')\n\
                 \x20   return at.refuse('expected a JSON string')\n"
            ));
            text
        }
        NamedShape::Variants { variants } => {
            let mut text = format!(
                "\n\ndef {reader}(value: object, at: _At) -> {name} | MalformedEvent:\n\
                 \x20   parsed = _read_variant(value, at, {})\n\
                 \x20   if isinstance(parsed, MalformedEvent):\n\
                 \x20       return parsed\n\
                 \x20   tag, fields = parsed\n",
                string_literal(name),
            );
            for (index, variant) in variants.iter().enumerate() {
                let kw = match index == 0 {
                    true => "if",
                    false => "elif",
                };
                let tag = string_literal(variant.tag);
                text.push_str(&format!(
                    "    {kw} tag == {tag}:\n        return {}(fields, at.inside({tag}))\n",
                    reader_name(variant.type_name)
                ));
            }
            text.push_str(&format!(
                "    return at.refuse(f'{name} has no value {{tag[:_MAX_REFUSED_NAME_CHARS]!r}}')\n"
            ));
            for variant in variants {
                text.push_str(&render_record_reader(variant.type_name, variant.fields));
            }
            text
        }
    }
}

fn reader_call(form: ValueForm, wire: &str, place: &str) -> String {
    match form {
        ValueForm::Uuid => format!("_read_uuid({wire}, {place})"),
        ValueForm::Text { max_chars } => format!("_read_text({wire}, {place}, {max_chars})"),
        ValueForm::WholeNumber { min, max } => {
            format!("_read_whole_number({wire}, {place}, {min}, {max})")
        }
        ValueForm::Duration => format!("_read_duration({wire}, {place})"),
        ValueForm::Time => format!("_read_time({wire}, {place})"),
        ValueForm::Codes(union) => format!("{}({wire}, {place})", reader_name(union.alias_name)),
        ValueForm::Named(name) => format!("{}({wire}, {place})", reader_name(name)),
        ValueForm::List {
            item,
            max_items,
            max_wire_bytes,
        } => {
            let item_cb = format!("lambda v, a: {}", reader_call(*item, "v", "a"));
            format!("_read_list({wire}, {place}, {max_items}, {max_wire_bytes}, {item_cb})")
        }
    }
}

fn render_record_reader(class: &str, fields: &[EventField]) -> String {
    let mut text = format!(
        "\n\ndef {}(fields: list[object], here: _At) -> {class} | MalformedEvent:\n\
         \x20   if len(fields) != {}:\n\
         \x20       return here.refuse(f'expected {} items, found {{len(fields)}}')\n",
        reader_name(class),
        fields.len(),
        fields.len(),
    );
    for (index, field) in fields.iter().enumerate() {
        let call = reader_call(
            field.form,
            &format!("fields[{index}]"),
            &format!("here.inside({})", string_literal(field.name)),
        );
        text.push_str(&format!(
            "    value_{name} = {call}\n\
             \x20   if isinstance(value_{name}, MalformedEvent):\n\
             \x20       return value_{name}\n",
            name = field.name
        ));
    }
    match fields.is_empty() {
        true => text.push_str(&format!("    return {class}()\n")),
        false => {
            text.push_str(&format!("    return {class}(\n"));
            for field in fields {
                text.push_str(&format!(
                    "        {name}=value_{name},\n",
                    name = field.name
                ));
            }
            text.push_str("    )\n");
        }
    }
    text
}

#[cfg(test)]
mod tests {
    use perennial_core::events::EVENT_CONTRACT;

    use super::*;

    #[test]
    fn events_module_renders_feed_notice_and_flat_decode_event() {
        let rendered = render_events_module(&EVENT_CONTRACT);
        assert!(rendered.contains("class FeedNotice:"));
        assert!(rendered.contains("def decode_event(wire: object) -> AnyEvent | EventDecodeError:"));
        assert!(!rendered.contains("perennial.core.types.result"));
    }
}

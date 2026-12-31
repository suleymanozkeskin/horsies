//! Renders `src/_catalog/events.ts` from `perennial_core::events::EVENT_CONTRACT`
//! (event contract 29): `EVENT_CONTRACT_VERSION`, closed value types, flat event
//! interfaces, `AnyEvent`, `EVENT_TYPES`, `EventDecodeError`, and `decodeEvent`.

use std::collections::BTreeSet;

use perennial_core::events::{
    CodeUnion, EventContract, EventField, EventType, FieldAccess, NamedShape, NamedType, ValueForm,
    VariantType, EVENT_CONTRACT, MAX_REFUSED_NAME_CHARS,
};

use crate::output::{catalog_file, GeneratedFile};
use crate::ts_text::{
    bigint_literal, camel_case_of_snake, import_types, integer_literal, is_identifier,
    is_safe_integer, module_text, pascal_case_of_snake, string_literal, union_alias,
};

/// The stem of the generated events module.
pub const EVENTS_MODULE: &str = "events";

/// The discriminant member on every event, variant, and decode-error interface.
const TAG_MEMBER: &str = "tag";

/// The generated `events.ts` module. Pure.
pub fn generated_files() -> Vec<GeneratedFile> {
    vec![catalog_file(
        EVENTS_MODULE,
        render_events_module(&EVENT_CONTRACT),
    )]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WholeNumberType {
    Number,
    BigInt,
}

fn whole_number_type(min: i64, max: i64) -> WholeNumberType {
    match is_safe_integer(i128::from(min)) && is_safe_integer(i128::from(max)) {
        true => WholeNumberType::Number,
        false => WholeNumberType::BigInt,
    }
}

#[derive(Default)]
struct Usage {
    any_field: bool,
    uuid: bool,
    text: bool,
    whole_number: bool,
    safe_whole_number: bool,
    duration: bool,
    time: bool,
    names: bool,
    variants: bool,
    list: bool,
    unions: Vec<&'static CodeUnion>,
}

impl Usage {
    fn of(contract: &EventContract) -> Self {
        let mut usage = Self::default();
        for field in contract_fields(contract) {
            usage.any_field = true;
            usage.record_form(field.form);
        }
        for named in contract.value_types {
            match named.shape {
                NamedShape::Choice { .. } => usage.names = true,
                NamedShape::Variants { .. } => usage.variants = true,
            }
        }
        usage
    }

    fn record_form(&mut self, form: ValueForm) {
        match form {
            ValueForm::Uuid => self.uuid = true,
            ValueForm::Text { .. } => self.text = true,
            ValueForm::WholeNumber { min, max } => {
                self.whole_number = true;
                if whole_number_type(min, max) == WholeNumberType::Number {
                    self.safe_whole_number = true;
                }
            }
            ValueForm::Duration => {
                self.duration = true;
                self.whole_number = true;
            }
            ValueForm::Time => {
                self.time = true;
                self.whole_number = true;
            }
            ValueForm::Codes(union) => {
                self.names = true;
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

fn is_identity_union(union: &CodeUnion) -> bool {
    matches!(
        union.catalogs,
        [single] if single.type_name == union.alias_name
    )
}

fn member_name(field: &EventField) -> String {
    let name = camel_case_of_snake(field.name);
    assert!(
        is_identifier(&name) && name != TAG_MEMBER,
        "events.ts: field {} maps to member {name}, which is not an identifier or collides with `{TAG_MEMBER}`",
        field.name,
    );
    name
}

fn public_fields(fields: &[EventField]) -> Vec<&EventField> {
    fields
        .iter()
        .filter(|field| match field.access {
            FieldAccess::Public => true,
            FieldAccess::Internal => false,
        })
        .collect()
}

fn ts_type(form: ValueForm) -> String {
    match form {
        ValueForm::Uuid | ValueForm::Text { .. } => "string".to_owned(),
        ValueForm::WholeNumber { min, max } => match whole_number_type(min, max) {
            WholeNumberType::Number => "number".to_owned(),
            WholeNumberType::BigInt => "bigint".to_owned(),
        },
        ValueForm::Duration => "bigint".to_owned(),
        ValueForm::Time => "bigint".to_owned(),
        ValueForm::Codes(union) => union.alias_name.to_owned(),
        ValueForm::Named(name) => name.to_owned(),
        ValueForm::List { item, .. } => format!("ReadonlyArray<{}>", ts_type(*item)),
    }
}

/// Render the full text of `events.ts` for `contract`. Pure.
pub fn render_events_module(contract: &EventContract) -> String {
    let usage = Usage::of(contract);
    let mut sections: Vec<String> = Vec::new();

    if let Some(imports) = render_imports(&usage) {
        sections.push(imports);
    }

    sections.push(
        r#"/** One parsed wire value passed to `decodeEvent`. */
export type EventWireValue =
  | null
  | boolean
  | number
  | bigint
  | string
  | ReadonlyArray<EventWireValue>
  | { readonly [key: string]: EventWireValue };"#
            .to_owned(),
    );

    sections.push(format!(
        "/** The version of the event contract that this module reads. */\n\
         export const EVENT_CONTRACT_VERSION = {};",
        integer_literal(i128::from(contract.version))
    ));

    for union in &usage.unions {
        if !is_identity_union(union) {
            let members: Vec<String> = union
                .catalogs
                .iter()
                .map(|c| c.type_name.to_owned())
                .collect();
            sections.push(union_alias(union.alias_name, &members));
        }
    }

    for named in contract.value_types {
        sections.extend(render_value_type(named));
    }

    for event in contract.events {
        sections.push(render_record_interface(
            event.name,
            event.name,
            event.fields,
        ));
    }

    let event_names: Vec<String> = contract.events.iter().map(|e| e.name.to_owned()).collect();
    sections.push(format!(
        "/** One event of the contract. */\n{}",
        union_alias("AnyEvent", &event_names)
    ));
    sections.push(render_event_types_tuple(contract.events));
    sections.extend(render_error_types());
    sections.extend(render_helpers(&usage));

    for union in &usage.unions {
        sections.extend(render_code_union_reader(union));
    }
    for named in contract.value_types {
        sections.extend(render_named_reader(named));
    }
    for event in contract.events {
        sections.push(render_record_reader(event.name, event.name, event.fields));
    }
    sections.push(render_decode_event(contract.events));

    module_text(&sections)
}

fn render_imports(usage: &Usage) -> Option<String> {
    let mut catalog_types: BTreeSet<&str> = BTreeSet::new();
    for union in &usage.unions {
        for catalog in union.catalogs {
            let _inserted = catalog_types.insert(catalog.type_name);
        }
    }
    if catalog_types.is_empty() {
        return None;
    }
    let names: Vec<&str> = catalog_types.into_iter().collect();
    Some(import_types(&names, "catalog"))
}

fn render_value_type(named: &NamedType) -> Vec<String> {
    match named.shape {
        NamedShape::Choice { values } => {
            let literals: Vec<String> = values.iter().map(|v| string_literal(v.value)).collect();
            vec![union_alias(named.name, &literals)]
        }
        NamedShape::Variants { variants } => {
            let mut sections: Vec<String> = variants
                .iter()
                .map(|variant| {
                    render_record_interface(variant.type_name, variant.tag, variant.fields)
                })
                .collect();
            let members: Vec<String> = variants.iter().map(|v| v.type_name.to_owned()).collect();
            sections.push(union_alias(named.name, &members));
            sections
        }
    }
}

fn render_record_interface(type_name: &str, tag: &str, fields: &[EventField]) -> String {
    let mut text = format!(
        "export interface {type_name} {{\n  readonly {TAG_MEMBER}: {};\n",
        string_literal(tag)
    );
    for field in public_fields(fields) {
        text.push_str(&format!(
            "  readonly {}: {};\n",
            member_name(field),
            ts_type(field.form)
        ));
    }
    text.push('}');
    text
}

fn render_event_types_tuple(events: &[EventType]) -> String {
    let mut text = String::from(
        "/** The names of the event types, in contract order. */\nexport const EVENT_TYPES = [\n",
    );
    for event in events {
        text.push_str(&format!("  {},\n", string_literal(event.name)));
    }
    text.push_str("] as const;");
    text
}

fn render_error_types() -> Vec<String> {
    vec![
        r#"/** The wire value is not an array whose first item is a string. */
export interface NotAnEvent {
  readonly tag: "notAnEvent";
}"#
        .to_owned(),
        r#"/** The first item names no event type of this contract version. */
export interface UnknownEventType {
  readonly tag: "unknownEventType";
  readonly found: string;
}"#
        .to_owned(),
        r#"/** The items after the tag do not match the fields of the event type. */
export interface MalformedEvent {
  readonly tag: "malformedEvent";
  readonly event: AnyEvent["tag"];
  readonly path: ReadonlyArray<string>;
  readonly reason: string;
}"#
        .to_owned(),
        r#"/** Why a wire value does not decode to an event of this contract version. */
export type EventDecodeError =
  | NotAnEvent
  | UnknownEventType
  | MalformedEvent;"#
            .to_owned(),
        r#"/** Returns `true` when `decoded` is an `EventDecodeError` rather than an `AnyEvent`. */
export function isEventDecodeError(
  decoded: AnyEvent | EventDecodeError,
): decoded is EventDecodeError {
  return (
    decoded.tag === "notAnEvent" ||
    decoded.tag === "unknownEventType" ||
    decoded.tag === "malformedEvent"
  );
}"#
        .to_owned(),
    ]
}

fn render_helpers(usage: &Usage) -> Vec<String> {
    let mut sections: Vec<String> = vec![
        format!(
            "const MAX_REFUSED_NAME_CHARS: number = {};",
            integer_literal(MAX_REFUSED_NAME_CHARS as i128)
        ),
        r#"const NOT_AN_EVENT: NotAnEvent = Object.freeze({ tag: "notAnEvent" });"#.to_owned(),
        r#"interface FieldFailure {
  readonly ok: false;
  readonly path: ReadonlyArray<string>;
  readonly reason: string;
}"#
        .to_owned(),
        r#"type FieldResult<T> =
  | { readonly ok: true; readonly value: T }
  | FieldFailure;"#
            .to_owned(),
        r#"function accept<T>(value: T): FieldResult<T> {
  return { ok: true, value };
}"#
        .to_owned(),
        r#"function refuse(reason: string): FieldFailure {
  return { ok: false, path: Object.freeze([]), reason };
}"#
        .to_owned(),
        r#"function cutName(name: string): string {
  let cut = "";
  let chars = 0;

  for (const character of name) {
    if (chars === MAX_REFUSED_NAME_CHARS) {
      break;
    }

    cut += character;
    chars += 1;
  }

  return cut;
}"#
        .to_owned(),
    ];

    if usage.any_field || usage.variants || usage.list {
        sections.push(
            r#"function refuseInside(step: string, inner: FieldFailure): FieldFailure {
  return { ok: false, path: Object.freeze([step, ...inner.path]), reason: inner.reason };
}"#
            .to_owned(),
        );
    }

    if usage.whole_number {
        sections.push(
            r#"function readWholeNumber(value: EventWireValue | undefined, min: bigint, max: bigint): FieldResult<bigint> {
  let whole: bigint;

  if (typeof value === "bigint") {
    whole = value;
  } else if (typeof value === "number" && Number.isFinite(value) && Number.isInteger(value)) {
    whole = BigInt(value);
  } else {
    return refuse("expected a whole JSON number");
  }

  if (whole < min || whole > max) {
    return refuse(`the number is outside ${min}..=${max}`);
  }

  return accept(whole);
}"#
            .to_owned(),
        );
    }

    if usage.safe_whole_number {
        sections.push(
            r#"function readSafeWholeNumber(value: EventWireValue | undefined, min: bigint, max: bigint): FieldResult<number> {
  const whole = readWholeNumber(value, min, max);

  if (!whole.ok) {
    return whole;
  }

  return accept(Number(whole.value));
}"#
            .to_owned(),
        );
    }

    if usage.text {
        sections.push(
            r#"function countChars(text: string): number {
  let chars = 0;

  for (const _character of text) {
    chars += 1;
  }

  return chars;
}"#
            .to_owned(),
        );
        sections.push(
            r#"function readText(value: EventWireValue | undefined, maxChars: number): FieldResult<string> {
  if (typeof value !== "string") {
    return refuse("expected a JSON string");
  }

  if (value.length <= maxChars) {
    return accept(value);
  }

  const chars = countChars(value);

  if (chars > maxChars) {
    return refuse(`the text has ${chars} characters; the bound is ${maxChars}`);
  }

  return accept(value);
}"#
            .to_owned(),
        );
    }

    if usage.uuid {
        sections.push(
            r#"const CANONICAL_UUID: RegExp = /^[\da-f]{8}-[\da-f]{4}-[\da-f]{4}-[\da-f]{4}-[\da-f]{12}$/u;"#
                .to_owned(),
        );
        sections.push(
            r#"function readUuid(value: EventWireValue | undefined): FieldResult<string> {
  if (typeof value !== "string") {
    return refuse("expected a JSON string");
  }

  if (!CANONICAL_UUID.test(value)) {
    return refuse("the text is not a UUID in hyphenated lower-case form");
  }

  return accept(value);
}"#
            .to_owned(),
        );
    }

    if usage.duration {
        sections.push(format!(
            "const DURATION_NANOSECONDS_MAX: bigint = {};",
            bigint_literal(i128::from(u64::MAX))
        ));
        sections.push(
            r#"function readDuration(value: EventWireValue | undefined): FieldResult<bigint> {
  return readWholeNumber(value, 0n, DURATION_NANOSECONDS_MAX);
}"#
            .to_owned(),
        );
    }

    if usage.time {
        sections.push(format!(
            "const TIME_NANOSECONDS_MIN: bigint = {};\n\
             const TIME_NANOSECONDS_MAX: bigint = {};",
            bigint_literal(i128::from(i64::MIN)),
            bigint_literal(i128::from(i64::MAX)),
        ));
        sections.push(
            r#"function readTime(value: EventWireValue | undefined): FieldResult<bigint> {
  if (typeof value === "string") {
    const ms = Date.parse(value);

    if (!Number.isFinite(ms)) {
      return refuse("expected an RFC 3339 timestamp string or whole JSON number");
    }

    const ns = BigInt(Math.trunc(ms)) * 1_000_000n;

    if (ns < TIME_NANOSECONDS_MIN || ns > TIME_NANOSECONDS_MAX) {
      return refuse(`the timestamp is outside ${TIME_NANOSECONDS_MIN}..=${TIME_NANOSECONDS_MAX}`);
    }

    return accept(ns);
  }

  return readWholeNumber(value, TIME_NANOSECONDS_MIN, TIME_NANOSECONDS_MAX);
}"#
            .to_owned(),
        );
    }

    if usage.names {
        sections.push(
            r#"function readChoice<T extends string>(
  value: EventWireValue | undefined,
  typeName: string,
  values: ReadonlySet<T>,
): FieldResult<T> {
  if (typeof value !== "string") {
    return refuse("expected a JSON string");
  }

  // SAFETY: `ReadonlySet<T>.has` confirms `value` is a member of `T`.
  if (!values.has(value as T)) {
    return refuse(`${typeName} has no value ${JSON.stringify(cutName(value))}`);
  }

  // SAFETY: membership verified on the line above.
  return accept(value as T);
}"#
            .to_owned(),
        );
    }

    if usage.variants {
        sections.push(
            r#"interface VariantItems {
  readonly tag: string;
  readonly wire: ReadonlyArray<EventWireValue>;
}"#
            .to_owned(),
        );
        sections.push(
            r#"function readVariant(value: EventWireValue | undefined, typeName: string): FieldResult<VariantItems> {
  if (!Array.isArray(value)) {
    return refuse("expected a JSON array");
  }

  const tag = value[0];

  if (typeof tag !== "string") {
    return refuse(`${typeName} has no variant tag`);
  }

  return accept({ tag, wire: value });
}"#
            .to_owned(),
        );
        sections.push(
            r#"function within<T>(step: string, decoded: FieldResult<T>): FieldResult<T> {
  if (decoded.ok) {
    return decoded;
  }

  return refuseInside(step, decoded);
}"#
            .to_owned(),
        );
    }

    if usage.list {
        sections.push(
            r#"function utf8JsonStringByteLength(text: string): number {
  let bytes = 2;

  for (let i = 0; i < text.length; i += 1) {
    const unit = text.charCodeAt(i);

    if (unit === 0x22 || unit === 0x5c || unit === 0x08 || unit === 0x0c || unit === 0x0a || unit === 0x0d || unit === 0x09) {
      bytes += 2;
    } else if (unit < 0x20) {
      bytes += 6;
    } else if (unit <= 0x7f) {
      bytes += 1;
    } else if (unit <= 0x7ff) {
      bytes += 2;
    } else if (unit >= 0xd800 && unit <= 0xdbff && i + 1 < text.length) {
      const next = text.charCodeAt(i + 1);

      if (next >= 0xdc00 && next <= 0xdfff) {
        bytes += 4;
        i += 1;
      } else {
        bytes += 3;
      }
    } else {
      bytes += 3;
    }
  }

  return bytes;
}"#
            .to_owned(),
        );
        sections.push(
            r#"function wireJsonByteLength(value: EventWireValue | undefined): number {
  if (value === null || value === undefined) {
    return 4;
  }

  if (typeof value === "boolean") {
    return value ? 4 : 5;
  }

  if (typeof value === "number") {
    return Number.isFinite(value) ? String(value).length : 4;
  }

  if (typeof value === "bigint") {
    return value.toString().length;
  }

  if (typeof value === "string") {
    return utf8JsonStringByteLength(value);
  }

  if (Array.isArray(value)) {
    let bytes = 2;

    for (let i = 0; i < value.length; i += 1) {
      if (i > 0) {
        bytes += 1;
      }

      bytes += wireJsonByteLength(value[i]);
    }

    return bytes;
  }

  // SAFETY: primitive and `Array.isArray` checks above leave the object variant of `EventWireValue`.
  const record = value as { readonly [key: string]: EventWireValue };
  let bytes = 2;
  let count = 0;

  for (const key in record) {
    if (!Object.hasOwn(record, key)) {
      continue;
    }

    if (count > 0) {
      bytes += 1;
    }

    bytes += utf8JsonStringByteLength(key) + 1 + wireJsonByteLength(record[key]);
    count += 1;
  }

  return bytes;
}"#
            .to_owned(),
        );
        sections.push(
            r#"function readList<T>(
  value: EventWireValue | undefined,
  maxItems: number,
  maxWireBytes: number,
  readItem: (item: EventWireValue | undefined) => FieldResult<T>,
): FieldResult<ReadonlyArray<T>> {
  if (!Array.isArray(value)) {
    return refuse("expected a JSON array");
  }

  if (value.length > maxItems) {
    return refuse(`the list has ${value.length} items; the bound is ${maxItems}`);
  }

  const wireBytes = wireJsonByteLength(value);

  if (wireBytes > maxWireBytes) {
    return refuse(`the list has ${wireBytes} wire bytes; the bound is ${maxWireBytes}`);
  }

  const out: T[] = [];

  for (let index = 0; index < value.length; index += 1) {
    const decoded = readItem(value[index]);

    if (!decoded.ok) {
      return refuseInside(String(index), decoded);
    }

    out.push(decoded.value);
  }

  return accept(out);
}"#
            .to_owned(),
        );
    }

    sections.push(
        r#"function finishEvent(
  event: AnyEvent["tag"],
  decoded: FieldResult<AnyEvent>,
): AnyEvent | EventDecodeError {
  if (decoded.ok) {
    return decoded.value;
  }

  return Object.freeze({
    tag: "malformedEvent",
    event,
    path: decoded.path,
    reason: decoded.reason,
  });
}"#
        .to_owned(),
    );

    sections
}

fn reader_fn_name(type_name: &str) -> String {
    format!("read{type_name}")
}

fn values_const_name(type_name: &str) -> String {
    let mut name = String::from("VALUES_");
    for (index, ch) in type_name.chars().enumerate() {
        if index > 0 && ch.is_uppercase() {
            name.push('_');
        }
        for upper in ch.to_uppercase() {
            name.push(upper);
        }
    }
    name
}

fn render_code_union_reader(union: &CodeUnion) -> Vec<String> {
    let type_name = union.alias_name;
    let values: Vec<&'static str> = union
        .catalogs
        .iter()
        .flat_map(|catalog| catalog.members.iter())
        .map(|member| member.value)
        .collect();
    vec![
        render_values_const(type_name, &values),
        render_choice_reader(type_name),
    ]
}

fn render_named_reader(named: &NamedType) -> Vec<String> {
    match named.shape {
        NamedShape::Choice { values } => {
            let wire_values: Vec<&'static str> = values.iter().map(|v| v.value).collect();
            vec![
                render_values_const(named.name, &wire_values),
                render_choice_reader(named.name),
            ]
        }
        NamedShape::Variants { variants } => {
            let mut sections: Vec<String> = variants
                .iter()
                .map(|variant| render_record_reader(variant.type_name, variant.tag, variant.fields))
                .collect();
            sections.push(render_variants_reader(named.name, variants));
            sections
        }
    }
}

fn render_values_const(type_name: &str, values: &[&str]) -> String {
    let const_name = values_const_name(type_name);
    let mut text =
        format!("const {const_name}: ReadonlySet<{type_name}> = new Set<{type_name}>([\n");
    for value in values {
        text.push_str(&format!("  {},\n", string_literal(value)));
    }
    text.push_str("]);");
    text
}

fn render_choice_reader(type_name: &str) -> String {
    format!(
        "function {}(value: EventWireValue | undefined): FieldResult<{type_name}> {{\n\
         \x20 return readChoice(value, {}, {});\n\
         }}",
        reader_fn_name(type_name),
        string_literal(type_name),
        values_const_name(type_name),
    )
}

fn render_variants_reader(type_name: &str, variants: &[VariantType]) -> String {
    let mut text = format!(
        "function {}(value: EventWireValue | undefined): FieldResult<{type_name}> {{\n\
         \x20 const variant = readVariant(value, {});\n\n\
         \x20 if (!variant.ok) {{\n\
         \x20   return variant;\n\
         \x20 }}\n\n\
         \x20 const {{ tag, wire }} = variant.value;\n\n\
         \x20 switch (tag) {{\n",
        reader_fn_name(type_name),
        string_literal(type_name),
    );
    for variant in variants {
        let tag_lit = string_literal(variant.tag);
        text.push_str(&format!(
            "    case {tag_lit}:\n\
             \x20     return within({tag_lit}, {}(wire));\n",
            reader_fn_name(variant.type_name),
        ));
    }
    text.push_str(&format!(
        "    default:\n\
         \x20     return refuse(`{type_name} has no value ${{JSON.stringify(cutName(tag))}}`);\n\
         \x20 }}\n}}"
    ));
    text
}

fn render_record_reader(type_name: &str, tag: &str, fields: &[EventField]) -> String {
    let count = integer_literal(fields.len() as i128);
    let mut text = format!(
        "function {}(wire: ReadonlyArray<EventWireValue>): FieldResult<{type_name}> {{\n\
         \x20 const found = wire.length - 1;\n\n\
         \x20 if (found !== {count}) {{\n\
         \x20   return refuse(`expected {count} items, found ${{found}}`);\n\
         \x20 }}\n",
        reader_fn_name(type_name),
    );
    for (index, field) in fields.iter().enumerate() {
        let local = field_local_name(field);
        let item_expr = format!("wire[{}]", integer_literal((index + 1) as i128));
        let call = render_reader_call(field.form, &item_expr);
        text.push_str(&format!(
            "\n  const {local} = {call};\n\n\
             \x20 if (!{local}.ok) {{\n\
             \x20   return refuseInside({}, {local});\n\
             \x20 }}\n",
            string_literal(field.name),
        ));
    }
    let tag_lit = string_literal(tag);
    match public_fields(fields).as_slice() {
        [] => text.push_str(&format!(
            "\n  return accept({{ {TAG_MEMBER}: {tag_lit} }});\n}}"
        )),
        members => {
            text.push_str(&format!(
                "\n  return accept({{\n\
                 \x20   {TAG_MEMBER}: {tag_lit},\n"
            ));
            for field in members {
                text.push_str(&format!(
                    "    {}: {}.value,\n",
                    member_name(field),
                    field_local_name(field)
                ));
            }
            text.push_str("  });\n}");
        }
    }
    text
}

fn field_local_name(field: &EventField) -> String {
    let prefix = match field.access {
        FieldAccess::Public => "decoded",
        FieldAccess::Internal => "checked",
    };
    format!("{prefix}{}", pascal_case_of_snake(field.name))
}

fn render_reader_call(form: ValueForm, item_expr: &str) -> String {
    match form {
        ValueForm::Uuid => format!("readUuid({item_expr})"),
        ValueForm::Text { max_chars } => {
            format!(
                "readText({item_expr}, {})",
                integer_literal(max_chars as i128)
            )
        }
        ValueForm::WholeNumber { min, max } => {
            let reader = match whole_number_type(min, max) {
                WholeNumberType::Number => "readSafeWholeNumber",
                WholeNumberType::BigInt => "readWholeNumber",
            };
            format!(
                "{reader}({item_expr}, {}, {})",
                bigint_literal(i128::from(min)),
                bigint_literal(i128::from(max)),
            )
        }
        ValueForm::Duration => format!("readDuration({item_expr})"),
        ValueForm::Time => format!("readTime({item_expr})"),
        ValueForm::Codes(union) => format!("{}({item_expr})", reader_fn_name(union.alias_name)),
        ValueForm::Named(name) => format!("{}({item_expr})", reader_fn_name(name)),
        ValueForm::List {
            item,
            max_items,
            max_wire_bytes,
        } => {
            let inner_call = render_reader_call(*item, "entry");
            format!(
                "readList({item_expr}, {}, {}, (entry) => {inner_call})",
                integer_literal(max_items as i128),
                integer_literal(max_wire_bytes as i128),
            )
        }
    }
}

fn render_decode_event(events: &[EventType]) -> String {
    let mut text = String::from(
        "/** Decode one wire event `[tag, field, ...]` into `AnyEvent` or `EventDecodeError`. */\n\
         export function decodeEvent(wire: EventWireValue): AnyEvent | EventDecodeError {\n\
         \x20 if (!Array.isArray(wire)) {\n\
         \x20   return NOT_AN_EVENT;\n\
         \x20 }\n\n\
         \x20 const tag = wire[0];\n\n\
         \x20 if (typeof tag !== \"string\") {\n\
         \x20   return NOT_AN_EVENT;\n\
         \x20 }\n\n\
         \x20 switch (tag) {\n",
    );
    for event in events {
        let tag_lit = string_literal(event.name);
        text.push_str(&format!(
            "    case {tag_lit}:\n\
             \x20     return finishEvent({tag_lit}, {}(wire));\n",
            reader_fn_name(event.name),
        ));
    }
    text.push_str(
        "    default:\n\
         \x20     return Object.freeze({ tag: \"unknownEventType\", found: cutName(tag) });\n\
         \x20 }\n}",
    );
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn events_module_renders_the_event_contract_and_flat_decode_event() {
        let rendered = render_events_module(&EVENT_CONTRACT);
        assert!(rendered.contains("export const EVENT_CONTRACT_VERSION = 30;"));
        assert!(rendered.contains("export interface FeedNotice {"));
        assert!(rendered.contains("export type AnyEvent = FeedNotice;"));
        assert!(rendered.contains("export const EVENT_TYPES = [\n  \"FeedNotice\",\n] as const;"));
        assert!(rendered.contains(
            "export function decodeEvent(wire: EventWireValue): AnyEvent | EventDecodeError {"
        ));
        assert!(rendered.contains("readonly kind: StepKindNotice;"));
    }
}

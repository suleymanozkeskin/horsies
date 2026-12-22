//! What differs between the recorded input of a step and the input that the
//! code gives now, in words for the detail of a quarantine.
//!
//! The words name fields and never hold a value. The detail of a quarantine
//! is plain text in the database, while an app with a value codec seals its
//! inputs there. The key of a map can be data of the app, and a JSON text does
//! not tell a map from an object with declared fields. So for a sealed input
//! the words name only the fields at the top of the input
//! ([`NamedPlaces::TopFields`]); for an input that is plain in the database
//! they name each place that differs ([`NamedPlaces::EveryPlace`]).
//!
//! Pure.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use serde_json::{Map, Number, Value};

use crate::core::codec::from_json_bytes;

/// Engine tuning: the largest input that a comparison reads, in bytes of its
/// JSON text. A larger one is not compared, and the words say so. A higher
/// number makes the wake-up that finds the difference work longer; it changes
/// no record.
const COMPARED_INPUT_MAXIMUM: usize = 1024 * 1024;

/// Engine tuning: the most places that the words name for each way to differ;
/// the rest is counted. A higher number makes the detail longer; it changes no
/// record.
const NAMED_PLACES_MAXIMUM: usize = 8;

/// Engine tuning: the most characters of the name of one place. A longer name
/// is cut. It changes no record.
const PLACE_NAME_MAXIMUM: usize = 120;

/// Which places of an input the words may name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum NamedPlaces {
    /// Each place that differs, for example `orders[2].quantity`.
    EveryPlace,
    /// The fields at the top of the input, for example `orders`.
    TopFields,
}

/// How a live input differs from the recorded one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum InputChange {
    /// The two differ at these places.
    At(DifferingPlaces),
    /// The whole value differs: one of the two has no fields.
    WholeValue,
    /// No value differs: the two JSON texts write the same values in another
    /// way.
    SameValues,
    /// An input is larger than a comparison reads.
    TooLarge { bytes: usize },
    /// One of the two is no JSON text that the strict reader takes.
    NotJson,
    /// The recorded input was erased with the key of its run tree.
    RecordErased,
    /// The recorded input has no row, or it did not read.
    RecordNotRead,
}

/// The places where two inputs differ, by the way they differ.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct DifferingPlaces {
    /// Both inputs have the place, with another value.
    changed: Vec<String>,
    /// Only the live input has the place.
    new: Vec<String>,
    /// Only the recorded input has the place.
    missing: Vec<String>,
}

impl DifferingPlaces {
    fn is_empty(&self) -> bool {
        self.changed.is_empty() && self.new.is_empty() && self.missing.is_empty()
    }
}

impl InputChange {
    /// How the JSON text `live` differs from the JSON text `recorded`.
    pub(super) fn between(recorded: &[u8], live: &[u8], named: NamedPlaces) -> Self {
        let bytes = recorded.len().max(live.len());
        if bytes > COMPARED_INPUT_MAXIMUM {
            return Self::TooLarge { bytes };
        }
        let (Ok(recorded), Ok(live)) = (
            from_json_bytes::<Value>(recorded),
            from_json_bytes::<Value>(live),
        ) else {
            return Self::NotJson;
        };
        if is_same_value(&recorded, &live) {
            return Self::SameValues;
        }
        let mut places = DifferingPlaces::default();
        compare(&recorded, &live, &Place::Input, named, &mut places);
        match places.is_empty() {
            true => Self::WholeValue,
            false => Self::At(places),
        }
    }

    /// The words, one sentence for each way to differ.
    pub(super) fn words(&self) -> String {
        match self {
            Self::At(places) => [
                ("Changed", &places.changed),
                ("New", &places.new),
                ("Missing", &places.missing),
            ]
            .into_iter()
            .filter(|(_, names)| !names.is_empty())
            .map(|(way, names)| format!("{way}: {}.", listed(names)))
            .collect::<Vec<_>>()
            .join(" "),
            Self::WholeValue => "The whole value changed.".to_owned(),
            Self::SameValues => "No value changed: only the JSON text did, for example the order \
                                 of the fields or the form of a number."
                .to_owned(),
            Self::TooLarge { bytes } => {
                format!("The input is too large to name its changed fields ({bytes} bytes).")
            }
            Self::NotJson => {
                "The changed fields have no names: an input is no JSON text.".to_owned()
            }
            Self::RecordErased => {
                "The changed fields have no names: the recorded input was erased.".to_owned()
            }
            Self::RecordNotRead => {
                "The changed fields have no names: the recorded input did not read.".to_owned()
            }
        }
    }
}

/// `names`, at most [`NAMED_PLACES_MAXIMUM`] of them, and the count of the
/// rest.
fn listed(names: &[String]) -> String {
    let shown = names
        .iter()
        .take(NAMED_PLACES_MAXIMUM)
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(", ");
    match names.len().saturating_sub(NAMED_PLACES_MAXIMUM) {
        0 => shown,
        more => format!("{shown} and {more} more"),
    }
}

/// A place in an input.
enum Place<'a> {
    /// The input itself: it has no name.
    Input,
    Field {
        of: &'a Place<'a>,
        key: &'a str,
    },
    Item {
        of: &'a Place<'a>,
        index: usize,
    },
}

impl Place<'_> {
    /// The name of the place, for example `orders[2].quantity`, cut at
    /// [`PLACE_NAME_MAXIMUM`] characters.
    fn name(&self) -> String {
        let whole = self.whole_name();
        match whole.char_indices().nth(PLACE_NAME_MAXIMUM) {
            None => whole,
            Some((cut, _)) => format!("{}...", whole.get(..cut).unwrap_or_default()),
        }
    }

    fn whole_name(&self) -> String {
        match self {
            Self::Input => String::new(),
            Self::Field { of, key } => match of {
                Self::Input => (*key).to_owned(),
                Self::Field { .. } | Self::Item { .. } => format!("{}.{key}", of.whole_name()),
            },
            Self::Item { of, index } => format!("{}[{index}]", of.whole_name()),
        }
    }
}

/// Adds each place at or below `place` where the two values differ. A value
/// that differs as a whole at [`Place::Input`] adds none: it has no name.
///
/// The recursion is as deep as the two JSON values, which the strict reader
/// bounds (`MAX_JSON_DEPTH`).
fn compare(
    recorded: &Value,
    live: &Value,
    place: &Place<'_>,
    named: NamedPlaces,
    places: &mut DifferingPlaces,
) {
    if is_same_value(recorded, live) {
        return;
    }
    let goes_deeper = match (place, named) {
        (Place::Input, _) | (_, NamedPlaces::EveryPlace) => true,
        (Place::Field { .. } | Place::Item { .. }, NamedPlaces::TopFields) => false,
    };
    match (recorded, live) {
        (Value::Object(recorded), Value::Object(live)) if goes_deeper => {
            compare_fields(recorded, live, place, named, places);
        }
        (Value::Array(recorded), Value::Array(live))
            if goes_deeper && named == NamedPlaces::EveryPlace =>
        {
            compare_items(recorded, live, place, named, places);
        }
        (
            Value::Null
            | Value::Bool(_)
            | Value::Number(_)
            | Value::String(_)
            | Value::Array(_)
            | Value::Object(_),
            _,
        ) => match place {
            Place::Input => {}
            Place::Field { .. } | Place::Item { .. } => places.changed.push(place.name()),
        },
    }
}

fn compare_fields(
    recorded: &Map<String, Value>,
    live: &Map<String, Value>,
    of: &Place<'_>,
    named: NamedPlaces,
    places: &mut DifferingPlaces,
) {
    for (key, before) in recorded {
        let field = Place::Field { of, key };
        match live.get(key) {
            Some(now) => compare(before, now, &field, named, places),
            None => places.missing.push(field.name()),
        }
    }
    for key in live.keys().filter(|key| !recorded.contains_key(*key)) {
        places.new.push(Place::Field { of, key }.name());
    }
}

fn compare_items(
    recorded: &[Value],
    live: &[Value],
    of: &Place<'_>,
    named: NamedPlaces,
    places: &mut DifferingPlaces,
) {
    for (index, (before, now)) in recorded.iter().zip(live).enumerate() {
        compare(before, now, &Place::Item { of, index }, named, places);
    }
    let both = recorded.len().min(live.len());
    for index in both..recorded.len() {
        places.missing.push(Place::Item { of, index }.name());
    }
    for index in both..live.len() {
        places.new.push(Place::Item { of, index }.name());
    }
}

/// Whether two JSON values are the same value, whatever the form of their
/// numbers: `1` and `1.0` are.
fn is_same_value(one: &Value, other: &Value) -> bool {
    match (one, other) {
        (Value::Number(one), Value::Number(other)) => is_same_number(one, other),
        (Value::Array(one), Value::Array(other)) => {
            one.len() == other.len()
                && one
                    .iter()
                    .zip(other)
                    .all(|(one, other)| is_same_value(one, other))
        }
        (Value::Object(one), Value::Object(other)) => {
            one.len() == other.len()
                && one.iter().all(|(key, value)| {
                    other
                        .get(key)
                        .is_some_and(|there| is_same_value(value, there))
                })
        }
        (
            Value::Null
            | Value::Bool(_)
            | Value::Number(_)
            | Value::String(_)
            | Value::Array(_)
            | Value::Object(_),
            _,
        ) => one == other,
    }
}

/// Whether two JSON numbers are equal. Two whole numbers are compared exactly:
/// a double cannot hold every one of them.
fn is_same_number(one: &Number, other: &Number) -> bool {
    let is_whole = |number: &Number| number.is_i64() || number.is_u64();
    match is_whole(one) && is_whole(other) {
        true => one == other,
        false => one == other || one.as_f64() == other.as_f64(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(recorded: &str, live: &str, named: NamedPlaces) -> String {
        InputChange::between(recorded.as_bytes(), live.as_bytes(), named).words()
    }

    #[test]
    fn the_words_name_each_changed_new_and_missing_field_and_no_value() {
        let recorded = r#"{"tics": 35, "checksum": "a1", "speed": 2, "match": "m-7"}"#;
        let live = r#"{"tics": 36, "checksum": "b2", "match": "m-7", "mode": "secret"}"#;
        assert_eq!(
            words(recorded, live, NamedPlaces::EveryPlace),
            "Changed: tics, checksum. New: mode. Missing: speed."
        );
    }

    #[test]
    fn a_nested_place_has_its_path_and_a_sealed_input_names_only_the_top_field() {
        let recorded = r#"{"orders": [{"id": 1, "by": {"ann": 1}}, {"id": 2}], "day": 3}"#;
        let live = r#"{"orders": [{"id": 1, "by": {"bob": 1}}], "day": 3}"#;
        assert_eq!(
            words(recorded, live, NamedPlaces::EveryPlace),
            "New: orders[0].by.bob. Missing: orders[0].by.ann, orders[1]."
        );
        assert_eq!(
            words(recorded, live, NamedPlaces::TopFields),
            "Changed: orders."
        );
    }

    #[test]
    fn the_same_values_in_another_json_text_are_told_apart_from_a_change() {
        for (recorded, live) in [
            (r#"{"a": 1, "b": 2}"#, r#"{"b": 2, "a": 1}"#),
            (r#"{"a": 1}"#, r#"{"a": 1.0}"#),
            (r#"{"a": "é"}"#, "{\"a\": \"\\u00e9\"}"),
        ] {
            assert_eq!(
                InputChange::between(
                    recorded.as_bytes(),
                    live.as_bytes(),
                    NamedPlaces::EveryPlace
                ),
                InputChange::SameValues,
                "{recorded} and {live}"
            );
        }
        // Two whole numbers that one double stands for are two values.
        assert_eq!(
            words(
                r#"{"a": 9007199254740993}"#,
                r#"{"a": 9007199254740992}"#,
                NamedPlaces::EveryPlace
            ),
            "Changed: a."
        );
    }

    #[test]
    fn a_value_with_no_fields_changes_as_a_whole() {
        for (recorded, live) in [("35", "36"), ("null", r#"{"a": 1}"#), (r#""a""#, "[1]")] {
            assert_eq!(
                words(recorded, live, NamedPlaces::EveryPlace),
                "The whole value changed.",
                "{recorded} and {live}"
            );
        }
        // The items of a list are places; the items of a sealed one have no name.
        assert_eq!(
            words("[1, 2]", "[1, 3]", NamedPlaces::EveryPlace),
            "Changed: [1]."
        );
        assert_eq!(
            words("[1, 2]", "[1, 3]", NamedPlaces::TopFields),
            "The whole value changed."
        );
    }

    #[test]
    fn a_long_list_of_places_is_counted_and_a_long_name_is_cut() {
        let fields = |value: i32| {
            let map: Map<String, Value> = (0..11)
                .map(|number| (format!("field_{number:02}"), Value::from(value)))
                .collect();
            Value::Object(map).to_string()
        };
        assert_eq!(
            words(&fields(1), &fields(2), NamedPlaces::EveryPlace),
            "Changed: field_00, field_01, field_02, field_03, field_04, field_05, field_06, \
             field_07 and 3 more."
        );
        let long = "k".repeat(PLACE_NAME_MAXIMUM + 1);
        let named = words(
            &format!(r#"{{"{long}": 1}}"#),
            &format!(r#"{{"{long}": 2}}"#),
            NamedPlaces::EveryPlace,
        );
        assert_eq!(
            named,
            format!("Changed: {}....", "k".repeat(PLACE_NAME_MAXIMUM))
        );
    }

    #[test]
    fn an_input_that_cannot_be_compared_says_why() {
        let large = format!("\"{}\"", "a".repeat(COMPARED_INPUT_MAXIMUM));
        assert_eq!(
            words(&large, "1", NamedPlaces::EveryPlace),
            format!(
                "The input is too large to name its changed fields ({} bytes).",
                large.len()
            )
        );
        assert_eq!(
            words("{", "1", NamedPlaces::EveryPlace),
            "The changed fields have no names: an input is no JSON text."
        );
    }
}

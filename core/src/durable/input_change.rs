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
//! The comparison walks the two JSON texts and compares a number by its exact
//! decimal ([`ExactNumber`]). A parsed value holds a long integer or decimal
//! as a double, and two such numbers can then look equal: the words would deny
//! a change that took place.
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

use std::collections::{HashMap, HashSet};

use perennial_core_model::core::codec::{
    array_items, check_json_text, from_json_str, object_members, ExactNumber, JsonReadError,
};

/// Engine tuning: the largest input that a comparison reads, in bytes of its
/// JSON text. A larger one is not compared, and the words say so. The
/// comparison reads a text once for each level of its nesting, so a higher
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
    changed: PlaceList,
    /// Only the live input has the place.
    new: PlaceList,
    /// Only the recorded input has the place.
    missing: PlaceList,
}

impl DifferingPlaces {
    fn is_empty(&self) -> bool {
        self.changed.is_empty() && self.new.is_empty() && self.missing.is_empty()
    }
}

/// Places that differ in one way: the first [`NAMED_PLACES_MAXIMUM`] by their
/// names, the rest as a count.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct PlaceList {
    names: Vec<String>,
    more: usize,
}

impl PlaceList {
    fn is_empty(&self) -> bool {
        self.names.is_empty()
    }

    fn add(&mut self, place: &Place<'_>) {
        match self.names.len() < NAMED_PLACES_MAXIMUM {
            true => self.names.push(place.name()),
            false => self.more += 1,
        }
    }

    /// The names, and the count of the places without a name.
    fn words(&self) -> String {
        let names = self.names.join(", ");
        match self.more {
            0 => names,
            more => format!("{names} and {more} more"),
        }
    }
}

impl InputChange {
    /// How the JSON text `live` differs from the JSON text `recorded`.
    pub(super) fn between(recorded: &[u8], live: &[u8], named: NamedPlaces) -> Self {
        let bytes = recorded.len().max(live.len());
        if bytes > COMPARED_INPUT_MAXIMUM {
            return Self::TooLarge { bytes };
        }
        let (Ok(recorded), Ok(live)) = (std::str::from_utf8(recorded), std::str::from_utf8(live))
        else {
            return Self::NotJson;
        };
        match Self::between_texts(recorded, live, named) {
            Ok(change) => change,
            Err(_refused) => Self::NotJson,
        }
    }

    /// Errors: one of the two is no JSON text that the strict reader takes.
    fn between_texts(
        recorded: &str,
        live: &str,
        named: NamedPlaces,
    ) -> Result<Self, JsonReadError> {
        let mut places = DifferingPlaces::default();
        match (JsonLevel::of(recorded)?, JsonLevel::of(live)?, named) {
            (JsonLevel::Object(recorded), JsonLevel::Object(live), _) => {
                compare_fields(&recorded, &live, &Place::Input, named, &mut places)?;
            }
            (JsonLevel::Array(recorded), JsonLevel::Array(live), NamedPlaces::EveryPlace) => {
                compare_items(&recorded, &live, &Place::Input, named, &mut places)?;
            }
            (recorded, live, NamedPlaces::EveryPlace | NamedPlaces::TopFields) => {
                return Ok(match is_same_level(&recorded, &live)? {
                    true => Self::SameValues,
                    false => Self::WholeValue,
                });
            }
        }
        Ok(match places.is_empty() {
            true => Self::SameValues,
            false => Self::At(places),
        })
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
            .filter(|(_, list)| !list.is_empty())
            .map(|(way, list)| format!("{way}: {}.", list.words()))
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

/// The outermost level of a JSON text. The values inside it are texts that
/// are not read yet.
enum JsonLevel<'text> {
    Object(Vec<(String, &'text str)>),
    Array(Vec<&'text str>),
    Text(String),
    Number(ExactNumber<'text>),
    /// `true`, `false` or `null`.
    Word(&'text str),
}

impl<'text> JsonLevel<'text> {
    /// Errors: the refusal of the strict read rule. The rule reads the whole
    /// text, so the values inside a level that was read are strict JSON too.
    fn of(text: &'text str) -> Result<Self, JsonReadError> {
        let text = text.trim_matches([' ', '\t', '\n', '\r']);
        match text.as_bytes().first() {
            Some(b'{') => Ok(Self::Object(object_members(text)?)),
            Some(b'[') => Ok(Self::Array(array_items(text)?)),
            Some(b'"') => Ok(Self::Text(from_json_str(text)?)),
            Some(_) | None => {
                check_json_text(text)?;
                Ok(match ExactNumber::of(text) {
                    Some(number) => Self::Number(number),
                    None => Self::Word(text),
                })
            }
        }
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

/// Adds each place at or below `place` where the two values differ. `place`
/// is inside the input, so it has a name.
///
/// The recursion is as deep as the two texts, which the strict reader bounds
/// (`MAX_JSON_DEPTH`).
fn compare(
    recorded: &str,
    live: &str,
    place: &Place<'_>,
    named: NamedPlaces,
    places: &mut DifferingPlaces,
) -> Result<(), JsonReadError> {
    if recorded == live {
        return Ok(());
    }
    match (JsonLevel::of(recorded)?, JsonLevel::of(live)?, named) {
        (JsonLevel::Object(recorded), JsonLevel::Object(live), NamedPlaces::EveryPlace) => {
            compare_fields(&recorded, &live, place, named, places)
        }
        (JsonLevel::Array(recorded), JsonLevel::Array(live), NamedPlaces::EveryPlace) => {
            compare_items(&recorded, &live, place, named, places)
        }
        (recorded, live, NamedPlaces::EveryPlace | NamedPlaces::TopFields) => {
            if !is_same_level(&recorded, &live)? {
                places.changed.add(place);
            }
            Ok(())
        }
    }
}

fn compare_fields(
    recorded: &[(String, &str)],
    live: &[(String, &str)],
    of: &Place<'_>,
    named: NamedPlaces,
    places: &mut DifferingPlaces,
) -> Result<(), JsonReadError> {
    let live_values = values_by_key(live);
    for (key, before) in recorded {
        let field = Place::Field { of, key };
        match live_values.get(key.as_str()) {
            Some(now) => compare(before, now, &field, named, places)?,
            None => places.missing.add(&field),
        }
    }
    let recorded_keys: HashSet<&str> = recorded.iter().map(|(key, _)| key.as_str()).collect();
    for (key, _) in live {
        if !recorded_keys.contains(key.as_str()) {
            places.new.add(&Place::Field { of, key });
        }
    }
    Ok(())
}

fn compare_items(
    recorded: &[&str],
    live: &[&str],
    of: &Place<'_>,
    named: NamedPlaces,
    places: &mut DifferingPlaces,
) -> Result<(), JsonReadError> {
    for (index, (before, now)) in recorded.iter().zip(live).enumerate() {
        compare(before, now, &Place::Item { of, index }, named, places)?;
    }
    let both = recorded.len().min(live.len());
    for index in both..recorded.len() {
        places.missing.add(&Place::Item { of, index });
    }
    for index in both..live.len() {
        places.new.add(&Place::Item { of, index });
    }
    Ok(())
}

fn values_by_key<'level>(
    members: &'level [(String, &'level str)],
) -> HashMap<&'level str, &'level str> {
    members
        .iter()
        .map(|(key, value)| (key.as_str(), *value))
        .collect()
}

/// Whether two JSON texts write the same value, whatever the order of their
/// fields and the form of their numbers. The recursion is bounded as that of
/// [`compare`].
fn is_same_value(one: &str, other: &str) -> Result<bool, JsonReadError> {
    match one == other {
        true => Ok(true),
        false => is_same_level(&JsonLevel::of(one)?, &JsonLevel::of(other)?),
    }
}

fn is_same_level(one: &JsonLevel<'_>, other: &JsonLevel<'_>) -> Result<bool, JsonReadError> {
    match (one, other) {
        (JsonLevel::Object(one), JsonLevel::Object(other)) => {
            let there = values_by_key(other);
            let mut is_same = one.len() == other.len();
            for (key, value) in one {
                is_same = is_same
                    && match there.get(key.as_str()) {
                        Some(there) => is_same_value(value, there)?,
                        None => false,
                    };
            }
            Ok(is_same)
        }
        (JsonLevel::Array(one), JsonLevel::Array(other)) => {
            let mut is_same = one.len() == other.len();
            for (one, other) in one.iter().zip(other) {
                is_same = is_same && is_same_value(one, other)?;
            }
            Ok(is_same)
        }
        (JsonLevel::Text(one), JsonLevel::Text(other)) => Ok(one == other),
        (JsonLevel::Number(one), JsonLevel::Number(other)) => Ok(one == other),
        (JsonLevel::Word(one), JsonLevel::Word(other)) => Ok(one == other),
        (
            JsonLevel::Object(_)
            | JsonLevel::Array(_)
            | JsonLevel::Text(_)
            | JsonLevel::Number(_)
            | JsonLevel::Word(_),
            _,
        ) => Ok(false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use perennial_core_model::core::codec::MAX_JSON_DEPTH;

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
    }

    /// Each pair reads as one double, so a comparison of parsed values would
    /// say that no value changed.
    #[test]
    fn two_numbers_that_one_double_stands_for_are_a_change() {
        for (recorded, live) in [
            ("9007199254740993", "9007199254740992"),
            (
                "340282366920938463463374607431768211455",
                "340282366920938463463374607431768211454",
            ),
            ("0.12345678901234567891", "0.12345678901234567892"),
        ] {
            for named in [NamedPlaces::EveryPlace, NamedPlaces::TopFields] {
                assert_eq!(
                    words(
                        &format!(r#"{{"id": {recorded}, "day": 3}}"#),
                        &format!(r#"{{"id": {live}, "day": 3}}"#),
                        named
                    ),
                    "Changed: id.",
                    "{recorded} and {live}"
                );
            }
            assert_eq!(
                words(recorded, live, NamedPlaces::EveryPlace),
                "The whole value changed.",
                "{recorded} and {live}"
            );
        }
    }

    #[test]
    fn a_change_at_the_deepest_level_is_found() {
        let nested = |value: u8| {
            format!(
                "{}{value}{}",
                "[".repeat(MAX_JSON_DEPTH),
                "]".repeat(MAX_JSON_DEPTH)
            )
        };
        let name: String = "[0]"
            .repeat(MAX_JSON_DEPTH)
            .chars()
            .take(PLACE_NAME_MAXIMUM)
            .collect();
        assert_eq!(
            words(&nested(1), &nested(2), NamedPlaces::EveryPlace),
            format!("Changed: {name}....")
        );
        assert_eq!(
            words(&nested(1), &nested(2), NamedPlaces::TopFields),
            "The whole value changed."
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
            let members: Vec<String> = (0..11)
                .map(|number| format!(r#""field_{number:02}": {value}"#))
                .collect();
            format!("{{{}}}", members.join(", "))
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

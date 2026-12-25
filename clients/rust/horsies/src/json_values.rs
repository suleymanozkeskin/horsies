//! The plain JSON text of a user value: the one writer and the one reader of the client.
//!
//! Every value that the client gives to the core (an input, an output, a published or a recorded value, a signal
//! payload, a reply, the data of a declared error) is written here, and every value that comes back is read here. So
//! each one follows the strict JSON rules of a stored text: a float that is not finite is refused, never written as
//! `null`, and a value that was written reads back. An object keeps its members in the order in which the value gives
//! them, so two `HashMap`s with the same entries can have two texts.

use horsies_core::host::end_path_step;
use horsies_core::values::{JsonText, to_json_writer_strict};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Deserializer, Serialize};

/// The stored JSON text of `value`, written by the strict writer of the core.
///
/// Errors: the text of why `value` has no such text: a float that is not finite (`NaN`, an infinity), a map key that
/// is no text, a repeated key, more levels than `horsies_core::values::MAX_JSON_DEPTH`, or a `Serialize` that fails.
/// Pure.
pub(crate) fn json_text_of<V: Serialize + ?Sized>(value: &V) -> Result<JsonText, String> {
    JsonText::of(&value).map_err(|refused| refused.to_string())
}

/// The bytes of [`json_text_of`]. Pure.
pub(crate) fn json_bytes_of<V: Serialize + ?Sized>(value: &V) -> Result<Vec<u8>, String> {
    json_text_of(value).map(|text| text.get().as_bytes().to_vec())
}

/// Why the output of a body gives no bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum OutputRefused {
    /// Its JSON text is above the limit of `limit` bytes. The write stopped there: the rest of the value was not read.
    AboveLimit { limit: usize },
    /// It does not write as JSON, for this cause.
    NotJson(String),
}

/// The bytes of a JSON text between two counts of its progress. Engine tuning: a smaller value counts more often, and
/// the text is the same.
const COUNTED_BYTES: usize = 64 * 1024;

/// Takes the bytes of a JSON text up to a limit, and refuses the first write that passes it. After each
/// `COUNTED_BYTES` it counts the work for the core: a run whose body returned must show progress until its end is
/// written.
struct BytesUpTo {
    bytes: Vec<u8>,
    limit: Option<usize>,
    is_above: bool,
    not_counted: usize,
}

impl std::io::Write for BytesUpTo {
    fn write(&mut self, part: &[u8]) -> std::io::Result<usize> {
        let length = self.bytes.len().saturating_add(part.len());
        if self.limit.is_some_and(|limit| length > limit) {
            self.is_above = true;
            return Err(std::io::Error::other("the text is above its limit"));
        }
        self.bytes.extend_from_slice(part);
        self.not_counted = self.not_counted.saturating_add(part.len());
        if self.not_counted >= COUNTED_BYTES {
            // A stop changes nothing here: the core drops what the encode gives. A body that a test calls outside a
            // run has no count.
            let _stop_or_no_run = end_path_step(self.not_counted as u64);
            self.not_counted = 0;
        }
        Ok(part.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The bytes of the JSON text of the output `value` of a body, at most `limit` of them (`None`: no limit).
///
/// Errors: [`OutputRefused`]. Pure.
pub(crate) fn output_bytes_up_to<V: Serialize + ?Sized>(
    value: &V,
    limit: Option<usize>,
) -> Result<Vec<u8>, OutputRefused> {
    let mut taken = BytesUpTo {
        bytes: Vec::new(),
        limit,
        is_above: false,
        not_counted: 0,
    };
    let written = to_json_writer_strict(value, &mut taken);
    match (written, limit) {
        (Err(_stopped), Some(limit)) if taken.is_above => {
            return Err(OutputRefused::AboveLimit { limit });
        }
        (Err(cause), _) => return Err(OutputRefused::NotJson(cause.to_string())),
        (Ok(()), _) => {}
    }
    let not_json = |cause: String| OutputRefused::NotJson(cause);
    let text = std::str::from_utf8(&taken.bytes).map_err(|cause| not_json(cause.to_string()))?;
    let _checked = JsonText::parse(text).map_err(|cause| not_json(cause.to_string()))?;
    Ok(taken.bytes)
}

/// The value of the stored JSON text `bytes`.
///
/// `serde_json` refuses a text of more than 128 levels, and a stored text may have more. So a text that it refuses is
/// read again under the strict read rule of the core, which bounds the levels at
/// `horsies_core::values::MAX_JSON_DEPTH`. A text that reads the first time is read once.
///
/// Errors: the text of why `bytes` do not read as `V`, with no part of the value ([`text_without_the_value`]). Pure.
pub(crate) fn value_of_json<V: DeserializeOwned>(bytes: &[u8]) -> Result<V, String> {
    serde_json::from_slice::<V>(bytes).or_else(|refused| read_again(bytes, &refused))
}

/// [`value_of_json`] with its value on the heap. A type that holds itself in its input (the input of an end hook of an end
/// hook) reads one level inside the other: a level that keeps its value on the stack while it reads the next one needs a
/// stack that grows with the square of the levels.
#[inline(never)]
pub(crate) fn boxed_value_of_json<V: DeserializeOwned>(bytes: &[u8]) -> Result<Box<V>, String> {
    value_of_json(bytes).map(Box::new)
}

/// The second read of [`value_of_json`], after the first one refused `bytes` with `refused`. A function of its own: the
/// first read holds no stack for it.
#[inline(never)]
fn read_again<V: DeserializeOwned>(bytes: &[u8], refused: &serde_json::Error) -> Result<V, String> {
    let cause = match std::str::from_utf8(bytes).map(JsonText::parse) {
        Ok(Ok(text)) => match text.decode::<V>() {
            Ok(value) => return Ok(value),
            Err(cause) => cause.to_string(),
        },
        Ok(Err(_)) | Err(_) => refused.to_string(),
    };
    Err(text_without_the_value(&cause))
}

/// The kinds of values that serde names in its texts (`serde::de::Unexpected`), and the `null` and the `number` of
/// `serde_json` (`number` with its feature `arbitrary_precision`).
const FOUND_KINDS: [&str; 18] = [
    "boolean",
    "integer",
    "floating point",
    "character",
    "string",
    "byte array",
    "unit value",
    "null",
    "number",
    "Option value",
    "newtype struct",
    "sequence",
    "map",
    "enum",
    "unit variant",
    "newtype variant",
    "tuple variant",
    "struct variant",
];

/// What stands between the value and the wish of the type in a text of serde.
const EXPECTED: &str = ", expected ";

/// The text `refused` of a JSON text that does not read as a type, with no part of the value.
///
/// serde writes the value into its text: `invalid type: string "a name", expected u32 at line 1 column 8`. The text of a
/// refused read is stored, and the value codec of the app does not cover it. So this function keeps the kind that was
/// found and what follows the value: what the type wants, and the place in the JSON text as its line and its column. The
/// value can hold the words of serde, so its end is the last place where the text of serde goes on. Every other text stays:
/// it names a declared member, or it is the text of the program's own reader. Pure.
fn text_without_the_value(refused: &str) -> String {
    let first = [
        "invalid type: ",
        "invalid value: ",
        "unknown variant `",
        "unknown field `",
    ]
    .into_iter()
    .filter_map(|form| refused.find(form).map(|at| (at, form)))
    .min_by_key(|(at, _)| *at);
    let Some((at, form)) = first else {
        return refused.to_owned();
    };
    let (before, value_on) = refused.split_at(at + form.len());
    let shown = match form.strip_suffix(" `") {
        Some(unknown_name) => format!("{}{unknown_name}", &refused[..at]),
        None => {
            let kind = FOUND_KINDS
                .into_iter()
                .find(|kind| value_on.starts_with(kind));
            format!("{before}{}", kind.unwrap_or("a value"))
        }
    };
    let goes_on = [EXPECTED, ", there are no variants", ", there are no fields"]
        .into_iter()
        .filter_map(|follows| value_on.rfind(follows))
        .max();
    match goes_on {
        Some(goes_on) => format!("{shown}{}", &value_on[goes_on..]),
        None => refused.to_owned(),
    }
}

/// Reads a member that may be absent (`#[serde(default, deserialize_with = "present")]`), and keeps a JSON `null` that
/// is there. The value of a run or a step of the type `()` is `null`, and `Option` alone reads it as an absent member.
///
/// Errors: the error of `V` for a member that is there. Pure.
pub(crate) fn present<'de, V: Deserialize<'de>, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<V>, D::Error> {
    V::deserialize(deserializer).map(Some)
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};

    use super::*;

    /// A row that counts how often it was written.
    struct CountedRow<'a>(&'a std::cell::Cell<usize>);

    impl Serialize for CountedRow<'_> {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            self.0.set(self.0.get() + 1);
            serializer.serialize_str(&"x".repeat(98))
        }
    }

    #[test]
    fn an_output_above_its_limit_stops_the_write_and_no_later_row_is_read() {
        let written = std::cell::Cell::new(0);
        let rows: Vec<CountedRow<'_>> = (0..1_000).map(|_| CountedRow(&written)).collect();
        assert_eq!(
            output_bytes_up_to(&rows, Some(1_000)),
            Err(OutputRefused::AboveLimit { limit: 1_000 })
        );
        assert_eq!(written.get(), 10);
    }

    #[test]
    fn an_output_of_the_limit_has_the_bytes_of_the_strict_text() {
        let value = vec!["a", "b"];
        let text = json_bytes_of(&value).expect("the text");
        assert_eq!(
            output_bytes_up_to(&value, Some(text.len())),
            Ok(text.clone())
        );
        assert_eq!(output_bytes_up_to(&value, None), Ok(text.clone()));
        assert_eq!(
            output_bytes_up_to(&value, Some(text.len() - 1)),
            Err(OutputRefused::AboveLimit {
                limit: text.len() - 1
            })
        );
        assert!(matches!(
            output_bytes_up_to(&f64::NAN, Some(1_000)),
            Err(OutputRefused::NotJson(_))
        ));
    }

    /// A value of the levels that its number of nested lists gives.
    fn nested(levels: usize) -> serde_json::Value {
        (0..levels).fold(serde_json::json!(1), |inner, _| {
            serde_json::Value::Array(vec![inner])
        })
    }

    #[test]
    fn a_float_that_is_not_finite_has_no_text() {
        for refused in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(json_bytes_of(&refused).is_err(), "{refused}");
            assert!(json_bytes_of(&Some(vec![refused])).is_err(), "{refused}");
        }
        assert!(json_bytes_of(&f32::NAN).is_err());
    }

    /// A list of pairs that is written as an object: the order of the pairs is a part of the value.
    struct Pairs(Vec<(&'static str, i64)>);

    impl Serialize for Pairs {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.collect_map(self.0.iter().copied())
        }
    }

    #[test]
    fn an_object_keeps_the_order_in_which_the_value_gives_its_members() {
        let text = r#"{"second":2,"first":{"b":1,"a":[{"z":0,"y":0}]}}"#;
        let value: serde_json::Value = value_of_json(text.as_bytes()).expect("reads");
        assert_eq!(json_text_of(&value).expect("writes").get(), text);
        assert_eq!(
            json_text_of(&Pairs(vec![("b", 1), ("a", 2)]))
                .expect("writes")
                .get(),
            r#"{"b":1,"a":2}"#
        );
    }

    #[test]
    fn a_map_key_that_is_no_text_has_no_text() {
        let map = HashMap::from([((1, 2), "pair")]);
        assert!(json_bytes_of(&map).is_err());
    }

    #[test]
    fn integers_of_every_width_read_back_with_every_digit() {
        let value = (u64::MAX, u128::MAX, i128::MIN, (1_i64 << 53) + 1);
        let bytes = json_bytes_of(&value).expect("writes");
        assert_eq!(
            value_of_json::<(u64, u128, i128, i64)>(&bytes).expect("reads"),
            value
        );
    }

    #[test]
    fn a_value_of_more_levels_than_the_default_limit_of_the_reader_reads_back() {
        let value = nested(200);
        let bytes = json_bytes_of(&value).expect("writes");
        assert_eq!(
            value_of_json::<serde_json::Value>(&bytes).expect("reads"),
            value
        );
    }

    /// A node value holds its value in the body of a later node, and where a program makes one for a check or a test.
    #[test]
    fn a_node_value_that_holds_its_value_follows_the_rules_of_every_user_value() {
        use crate::graph::NodeValue;
        use serde::de::IntoDeserializer;

        type Plain = serde::de::value::Error;
        let not_finite = <f64 as IntoDeserializer<'_, Plain>>::into_deserializer(f64::NAN);
        let price =
            NodeValue::<f64>::deserialize(not_finite).expect("holds each value of its type");
        assert!(json_bytes_of(&price).is_err());
        assert!(json_bytes_of(&[Some(price)]).is_err());

        let text = r#"{"b":2,"c":3,"a":1}"#;
        let stock: NodeValue<serde_json::Value> = value_of_json(text.as_bytes()).expect("reads");
        assert_eq!(json_text_of(&stock).expect("writes").get(), text);

        let written = json_bytes_of(&nested(200)).expect("writes");
        let page: NodeValue<serde_json::Value> = value_of_json(&written).expect("reads");
        assert_eq!(json_bytes_of(&page).expect("writes"), written);
    }

    #[derive(Debug, PartialEq, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Named {
        note: String,
        prices: Option<BTreeMap<String, u32>>,
    }

    /// A type that holds itself: its values have any number of levels.
    #[derive(Debug, PartialEq, Deserialize)]
    struct Nest(Vec<Nest>);

    #[derive(Debug, PartialEq, Eq, Hash, Deserialize)]
    enum Color {
        #[serde(rename = "red")]
        Red,
        #[serde(rename = "blue")]
        Blue,
    }

    #[derive(Debug, Deserialize)]
    enum NoColor {}

    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct NoFields {}

    /// A type whose reader has its own words.
    #[derive(Debug)]
    struct Even;

    impl<'de> Deserialize<'de> for Even {
        fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
            use serde::de::Error;

            match u64::deserialize(deserializer)? % 2 {
                0 => Ok(Self),
                _ => Err(D::Error::custom("the number is odd")),
            }
        }
    }

    const TEXT: &str = "secretMARKER";
    const NUMBER: &str = "7316498205";

    fn refusal_of<V: DeserializeOwned>(stored: &str) -> String {
        match value_of_json::<V>(stored.as_bytes()) {
            Ok(_) => panic!("the text reads"),
            Err(refused) => refused,
        }
    }

    #[test]
    fn the_text_of_a_refused_read_holds_no_part_of_the_value() {
        let text = format!("\"{TEXT}\"");
        let words_of_serde = format!("\"{TEXT}, expected {TEXT}\"");
        let cases = [
            (
                refusal_of::<u32>(&text),
                "invalid type: string, expected u32",
            ),
            (
                refusal_of::<u32>(&words_of_serde),
                "invalid type: string, expected u32",
            ),
            (
                refusal_of::<String>(NUMBER),
                "invalid type: integer, expected a string",
            ),
            (
                refusal_of::<String>("731649.8205"),
                "invalid type: floating point, expected a string",
            ),
            (
                refusal_of::<u32>("true"),
                "invalid type: boolean, expected u32",
            ),
            (
                refusal_of::<u32>(NUMBER),
                "invalid value: integer, expected u32",
            ),
            (
                refusal_of::<char>(&text),
                "invalid value: string, expected a character",
            ),
            (
                refusal_of::<Color>(&text),
                "unknown variant, expected `red` or `blue`",
            ),
            (
                refusal_of::<NoColor>(&words_of_serde),
                "unknown variant, there are no variants",
            ),
            (
                refusal_of::<Named>(&format!("{{\"note\":\"n\",{text}:{NUMBER}}}")),
                "unknown field, expected `note` or `prices`",
            ),
            (
                refusal_of::<NoFields>(&format!("{{{text}:{NUMBER}}}")),
                "unknown field, there are no fields",
            ),
            (
                refusal_of::<Named>(&format!("{{\"note\":\"n\",\"prices\":{{{text}:{text}}}}}")),
                "invalid type: string, expected u32",
            ),
            (
                refusal_of::<HashMap<Color, u32>>(&format!("{{{text}:1}}")),
                "unknown variant, expected `red` or `blue`",
            ),
        ];
        for (refused, starts) in cases {
            assert!(refused.starts_with(starts), "{refused}");
            assert!(refused.contains(" at line 1 column "), "{refused}");
            for part in [TEXT, NUMBER, "8205"] {
                assert!(!refused.contains(part), "{refused}");
            }
        }
    }

    #[test]
    fn a_text_that_names_a_declared_member_or_is_the_word_of_the_program_stays() {
        let read = value_of_json::<Named>(br#"{"note":"n","prices":{"a":1}}"#).expect("reads");
        let prices = Some(BTreeMap::from([("a".to_owned(), 1)]));
        let note = "n".to_owned();
        assert_eq!(read, Named { note, prices });

        let missing = refusal_of::<Named>("{}");
        assert!(missing.starts_with("missing field `note`"), "{missing}");
        let short = refusal_of::<(u32, u32)>("[1]");
        let wish = "invalid length 1, expected a tuple of size 2";
        assert!(short.starts_with(wish), "{short}");
        assert_eq!(refusal_of::<Even>("3"), "the number is odd");
    }

    /// The reader of the core gives the refusal of a value of more than 128 levels.
    #[test]
    fn the_text_of_a_refused_deep_value_holds_no_part_of_the_value() {
        let leaves = value_of_json::<Nest>(b"[[],[]]").expect("reads");
        assert_eq!(leaves, Nest(vec![Nest(Vec::new()), Nest(Vec::new())]));

        let deep = format!("{}\"{TEXT}\"{}", "[".repeat(200), "]".repeat(200));
        let refused = refusal_of::<Nest>(&deep);
        let wish = "invalid type: string, expected a sequence";
        assert!(refused.starts_with(wish), "{refused}");
        assert!(!refused.contains(TEXT), "{refused}");
    }

    #[test]
    fn the_words_before_the_text_of_serde_stay() {
        let refused = format!("the input: invalid type: string \"{TEXT}\", expected u32");
        assert_eq!(
            text_without_the_value(&refused),
            "the input: invalid type: string, expected u32"
        );
    }

    #[test]
    fn a_text_that_is_no_value_of_the_type_is_refused_with_its_cause() {
        let refused = value_of_json::<u32>(b"\"seven\"").expect_err("a text is no number");
        assert!(refused.contains("invalid type"), "{refused}");
        assert!(value_of_json::<u32>(b"{").is_err());
        assert!(value_of_json::<u32>(&[0xff]).is_err());
    }
}

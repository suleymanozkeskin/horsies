//! The one-pass writer against the path that writes a value and then checks its text: the same bytes, the same shape, and
//! no proof for a value that the path refuses.

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use super::*;
use crate::core::codec::{to_json_string, JsonText};

/// The text and the depth that the checked path gives; `None` for a refused value.
fn checked<T: Serialize + ?Sized>(value: &T) -> Option<ProvenText> {
    let text = to_json_string(&value).ok()?;
    let shape = text_shape(&text).ok()?;
    match shape.engine_key {
        Some(_) => None,
        None => Some(ProvenText {
            deepest: shape.deepest,
            text,
        }),
    }
}

/// Asserts that the writer proves `value` with the text and the depth of the checked path.
#[track_caller]
fn assert_proven<T: Serialize + ?Sized>(value: &T) {
    let expected = checked(value).expect("the checked path takes the value");
    assert_eq!(proven_text_of(value), Ok(expected));
}

/// Asserts that the checked path refuses `value` and that the writer does not prove it.
#[track_caller]
fn assert_not_proven<T: Serialize + ?Sized>(value: &T) {
    assert_eq!(checked(value), None);
    assert_eq!(proven_text_of(value), Err(GaveUp));
}

#[derive(Serialize)]
struct Unit;

#[derive(Serialize)]
struct Wrapped(u8);

#[derive(Serialize)]
struct Pair(u8, Option<&'static str>);

#[derive(Serialize)]
struct Record {
    id: i128,
    #[serde(skip_serializing_if = "Option::is_none")]
    note: Option<&'static str>,
    #[serde(flatten)]
    more: BTreeMap<&'static str, Kind>,
}

#[derive(Serialize)]
enum Kind {
    Plain,
    One(Wrapped),
    Two(u8, Unit),
    Named { value: Vec<Kind>, at: f32 },
}

#[derive(Serialize, PartialEq, Eq, PartialOrd, Ord)]
enum Color {
    Red,
}

#[derive(Serialize, PartialEq, Eq, PartialOrd, Ord)]
struct Name(&'static str);

/// Written with `collect_str`.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Shown(&'static str);

impl Serialize for Shown {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&format_args!("{}\n{}", self.0, self.0))
    }
}

struct Bytes(&'static [u8]);

impl Serialize for Bytes {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(self.0)
    }
}

/// The members in the order of the list, also the ones with equal names.
struct Members<K>(Vec<(K, u8)>);

impl<K: Serialize> Serialize for Members<K> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.0.iter().map(|(key, value)| (key, value)))
    }
}

#[test]
fn each_kind_of_value_has_the_text_of_the_checked_path() {
    assert_proven(&());
    assert_proven(&Unit);
    assert_proven(&(
        true,
        false,
        'é',
        '"',
        Wrapped(7),
        Pair(1, None),
        Pair(2, Some("x")),
    ));
    assert_proven(&(i8::MIN, i16::MIN, i32::MIN, i64::MIN, i128::MIN));
    assert_proven(&(u8::MAX, u16::MAX, u32::MAX, u64::MAX, u128::MAX));
    assert_proven(&(Bytes(b""), Bytes(b"\x00\xff"), Shown("a\"\u{1}")));
    assert_proven(&Record {
        id: -5,
        note: None,
        more: BTreeMap::from([
            (
                "empty",
                Kind::Named {
                    value: vec![],
                    at: 0.1,
                },
            ),
            ("one", Kind::One(Wrapped(1))),
            ("plain", Kind::Plain),
            ("two", Kind::Two(3, Unit)),
        ]),
    });
    assert_proven(&vec![Kind::Named {
        value: vec![
            Kind::Named {
                value: vec![Kind::Two(1, Unit)],
                at: 5.0,
            },
            Kind::Plain,
        ],
        at: -1e30,
    }]);
}

#[test]
fn each_kind_of_key_has_the_text_of_the_checked_path() {
    assert_proven(&BTreeMap::from([(1_i8, 1), (-1, 2)]));
    assert_proven(&BTreeMap::from([(u128::MAX, 1), (0, 2)]));
    assert_proven(&BTreeMap::from([(true, 1), (false, 2)]));
    assert_proven(&BTreeMap::from([('"', 1), ('é', 2)]));
    assert_proven(&BTreeMap::from([(Color::Red, 1)]));
    assert_proven(&BTreeMap::from([(Name("a\\b"), 1), (Name(""), 2)]));
    assert_proven(&BTreeMap::from([(Shown("a"), 1), (Shown("\t"), 2)]));
    assert_proven(&Members(vec![(1.5_f64, 1), (1e-7, 2)]));
    assert_proven(&Members(vec![(1.5_f32, 1)]));
}

#[test]
fn a_key_that_is_no_text_is_not_proven() {
    assert_not_proven(&Members(vec![((1, 2), 1)]));
    assert_not_proven(&Members(vec![((), 1)]));
    assert_not_proven(&Members(vec![(vec![1], 1)]));
    assert_not_proven(&Members(vec![(f64::NAN, 1)]));
}

#[test]
fn a_float_that_is_not_finite_is_not_proven() {
    for refused in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert_not_proven(&vec![Some(refused)]);
    }
    assert_not_proven(&f32::NAN);
}

#[test]
fn a_repeated_key_is_not_proven_in_a_small_and_in_a_large_object() {
    for keys in [
        2,
        KEYS_COMPARED_ONE_BY_ONE,
        KEYS_COMPARED_ONE_BY_ONE + 1,
        500,
    ] {
        let mut members: Vec<(String, u8)> =
            (0..keys).map(|key| (format!("key {key}"), 0)).collect();
        assert_proven(&Members(members.clone()));
        for repeated in [0, keys / 2, keys - 1] {
            members.push((format!("key {repeated}"), 1));
            assert_not_proven(&Members(members.clone()));
            members.pop();
        }
    }
    // The same key in another object is no repeat, also after an object with many keys.
    let many: HashMap<String, u8> = (0..100).map(|key| (key.to_string(), 0)).collect();
    assert_proven(&vec![
        BTreeMap::from([("a", many.clone()), ("b", many.clone())]),
        BTreeMap::from([("a", many)]),
    ]);
}

#[derive(Serialize)]
struct TwoNamesInOne {
    #[serde(rename = "same")]
    first: u8,
    #[serde(rename = "same")]
    second: u8,
}

#[derive(Serialize)]
struct EngineField {
    #[serde(rename = "__h_task_result__")]
    field: u8,
}

#[derive(Serialize)]
enum EngineVariant {
    #[serde(rename = "__horsies_x")]
    One(u8),
}

#[test]
fn a_repeated_or_a_reserved_name_of_a_type_is_not_proven() {
    assert_not_proven(&TwoNamesInOne {
        first: 1,
        second: 2,
    });
    assert_not_proven(&EngineField { field: 1 });
    assert_not_proven(&vec![EngineVariant::One(1)]);
    assert_not_proven(&BTreeMap::from([("__builtin_task_code__", 1)]));
    assert_proven(&BTreeMap::from([("_h_", 1), ("a__h_", 2)]));
}

/// A value of `levels` nested lists.
fn nested(levels: usize) -> serde_json::Value {
    (0..levels).fold(serde_json::json!(1), |inner, _| {
        serde_json::Value::Array(vec![inner])
    })
}

#[test]
fn the_depth_is_proven_up_to_the_bound_of_a_stored_text() {
    assert_proven(&nested(0));
    assert_proven(&nested(MAX_JSON_DEPTH));
    assert_not_proven(&nested(MAX_JSON_DEPTH + 1));
    let raw = |levels: usize| {
        RawValue::from_string(nested(levels).to_string()).expect("the text of a value")
    };
    assert_proven(&vec![raw(MAX_JSON_DEPTH - 1)]);
    assert_not_proven(&vec![raw(MAX_JSON_DEPTH)]);
}

#[test]
fn a_raw_text_is_proven_by_a_read_of_it() {
    let raw = |text: &str| RawValue::from_string(text.to_owned()).expect("the text of a value");
    assert_proven(&vec![raw(r#"{"a": [1, 2.50] }"#), raw("1e5")]);
    assert_proven(&BTreeMap::from([(
        "held",
        JsonText::parse("[ 1 ]").expect("strict"),
    )]));
    assert_not_proven(&vec![raw(r#"{"a":1,"a":2}"#)]);
    assert_not_proven(&vec![raw(r#""\ud800""#)]);
    assert_not_proven(&vec![raw(r#"{"__h_x":1}"#)]);
}

#[test]
fn the_text_of_a_json_value_is_the_text_of_the_checked_path() {
    let text = r#"{"b":[1,-0,1.0,1e-7,18446744073709551615,-9223372036854775808],"a":{"":null,"\u0001\"\\\/é":[{}]}}"#;
    let value: serde_json::Value = serde_json::from_str(text).expect("reads");
    assert_proven(&value);
}

/// Random numbers from a fixed seed (the generator "splitmix64").
struct Dice(u64);

impl Dice {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    fn below(&mut self, sides: u64) -> u64 {
        self.next() % sides
    }
}

/// Enough values that each exponent of an `f64` comes several times. Engine tuning: more values find a rarer fault.
const RANDOM_FLOATS: usize = 200_000;

#[test]
fn a_random_float_has_the_text_of_python() {
    let written = |push: &dyn Fn(&mut String)| {
        let mut text = String::new();
        push(&mut text);
        text
    };
    let mut dice = Dice(20_261_226);
    let edges = [
        0.0,
        -0.0,
        1e-4,
        9.999e-5,
        1e15,
        1e16,
        9_999_999_999_999_998.0,
        5e-324,
        f64::MAX,
    ];
    let random = std::iter::repeat_with(|| match dice.below(3) {
        // Any bits; a number near the range that Python writes without an exponent; one with few digits.
        0 => f64::from_bits(dice.next()),
        1 => f64::from_bits(dice.next() >> 12 | (1023 - 20 + dice.below(80)) << 52),
        _ => dice.below(1_000_000) as f64 / 1e6,
    });
    for float in edges
        .into_iter()
        .chain(random.take(RANDOM_FLOATS))
        .filter(|float| float.is_finite())
    {
        assert_eq!(
            written(&|text| push_float(text, float)),
            super::super::strict::python_float_text(&format!("{float:e}")),
        );
        let narrow = float as f32;
        if narrow.is_finite() {
            assert_eq!(
                written(&|text| push_float(text, narrow)),
                super::super::strict::python_float_text(&format!("{narrow:e}")),
            );
        }
    }
}

/// Texts with an escape at each place of the eight bytes that the writer reads at one time.
#[test]
fn an_escape_at_each_place_of_a_text_is_written() {
    for length in 0..20 {
        for place in 0..=length {
            for special in [
                "\"", "\\", "\n", "\u{0}", "\u{1f}", "\u{7f}", "\u{80}", "é", "🐎", " ",
            ] {
                let text = format!(
                    "{}{special}{}",
                    "a".repeat(place),
                    "z".repeat(length - place)
                );
                assert_proven(&text);
            }
        }
    }
}

/// A random JSON value with at most `levels` levels.
fn random_value(dice: &mut Dice, levels: u64) -> serde_json::Value {
    use serde_json::{json, Value};

    let text = |dice: &mut Dice| -> String {
        (0..dice.below(12))
            .map(|_| {
                char::from_u32(u32::try_from(dice.below(0x500)).expect("fits"))
                    .expect("a character")
            })
            .collect()
    };
    match dice.below(if levels == 0 { 6 } else { 8 }) {
        0 => Value::Null,
        1 => json!(dice.below(2) == 1),
        2 => json!(dice.next()),
        3 => json!(dice.next().cast_signed()),
        4 => json!(f64::from_bits(dice.next())),
        5 => json!(text(dice)),
        6 => (0..dice.below(5))
            .map(|_| random_value(dice, levels - 1))
            .collect(),
        _ => Value::Object(
            (0..dice.below(5))
                .map(|_| (text(dice), random_value(dice, levels - 1)))
                .collect(),
        ),
    }
}

#[test]
fn a_random_value_has_the_text_of_the_checked_path_and_reads_back() {
    let mut dice = Dice(20_261_227);
    for _ in 0..3_000 {
        let value = random_value(&mut dice, 6);
        assert_proven(&value);
        let text = JsonText::of(&value).expect("strict JSON");
        assert_eq!(text.decode::<serde_json::Value>().expect("reads"), value);
    }
}

#[derive(Serialize, Deserialize)]
struct Priced {
    price: f64,
}

/// The refusal of a value is the refusal of the checked path, with its text.
#[test]
fn a_refused_value_has_the_refusal_of_the_checked_path() {
    let refusal = JsonText::of(&Priced { price: f64::NAN })
        .expect_err("not finite")
        .to_string();
    assert!(refusal.contains("non-finite f64 float"), "{refusal}");
    let refusal = JsonText::of(&TwoNamesInOne {
        first: 1,
        second: 2,
    })
    .expect_err("repeated")
    .to_string();
    assert!(refusal.contains("breaks the strict read rule"), "{refusal}");
}

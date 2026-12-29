//! The writer against its oracle, the path that writes a value with `serde_json` and then checks its text: the same bytes,
//! the same shape, and the same refusal. Below them, the rules of a stored text one by one.

use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use super::oracle::{checked_text_of, python_float_text, shortest_text};
use super::*;
use crate::core::codec::{to_json_bytes, to_json_string, JsonText, MAX_JSON_DEPTH};

/// Asserts that the writer writes `value` as the oracle does.
#[track_caller]
fn assert_written<T: Serialize + ?Sized>(value: &T) {
    let expected = checked_text_of(value).expect("the oracle writes the value");
    assert_eq!(
        strict_text_of(value, TextRule::Stored).expect("the writer writes the value"),
        expected
    );
}

/// Asserts that the writer refuses `value` with the refusal of the oracle.
#[track_caller]
fn assert_refused<T: Serialize + ?Sized>(value: &T) {
    let expected = checked_text_of(value).expect_err("the oracle refuses the value");
    let refused =
        strict_text_of(value, TextRule::Stored).expect_err("the writer refuses the value");
    assert_eq!(refused.to_string(), expected.to_string());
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
fn each_kind_of_value_has_the_text_of_the_oracle() {
    assert_written(&());
    assert_written(&Unit);
    assert_written(&(
        true,
        false,
        'é',
        '"',
        Wrapped(7),
        Pair(1, None),
        Pair(2, Some("x")),
    ));
    assert_written(&(i8::MIN, i16::MIN, i32::MIN, i64::MIN, i128::MIN));
    assert_written(&(u8::MAX, u16::MAX, u32::MAX, u64::MAX, u128::MAX));
    assert_written(&(Bytes(b""), Bytes(b"\x00\xff"), Shown("a\"\u{1}")));
    assert_written(&Record {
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
    assert_written(&vec![Kind::Named {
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
fn each_kind_of_key_has_the_text_of_the_oracle() {
    assert_written(&BTreeMap::from([(1_i8, 1), (-1, 2)]));
    assert_written(&BTreeMap::from([(u128::MAX, 1), (0, 2)]));
    assert_written(&BTreeMap::from([(true, 1), (false, 2)]));
    assert_written(&BTreeMap::from([('"', 1), ('é', 2)]));
    assert_written(&BTreeMap::from([(Color::Red, 1)]));
    assert_written(&BTreeMap::from([(Name("a\\b"), 1), (Name(""), 2)]));
    assert_written(&BTreeMap::from([(Shown("a"), 1), (Shown("\t"), 2)]));
    assert_written(&Members(vec![(1.5_f64, 1), (1e-7, 2)]));
    assert_written(&Members(vec![(1.5_f32, 1)]));
}

#[test]
fn a_key_that_is_no_text_is_refused() {
    assert_refused(&Members(vec![((1, 2), 1)]));
    assert_refused(&Members(vec![((), 1)]));
    assert_refused(&Members(vec![(vec![1], 1)]));
    assert_refused(&Members(vec![(f64::NAN, 1)]));
}

#[test]
fn a_float_that_is_not_finite_is_refused() {
    for refused in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        assert_refused(&vec![Some(refused)]);
    }
    assert_refused(&f32::NAN);
}

#[test]
fn a_repeated_key_is_refused_in_a_small_and_in_a_large_object() {
    for keys in [
        2,
        KEYS_COMPARED_ONE_BY_ONE,
        KEYS_COMPARED_ONE_BY_ONE + 1,
        500,
    ] {
        let mut members: Vec<(String, u8)> =
            (0..keys).map(|key| (format!("key {key}"), 0)).collect();
        assert_written(&Members(members.clone()));
        for repeated in [0, keys / 2, keys - 1] {
            members.push((format!("key {repeated}"), 1));
            assert_refused(&Members(members.clone()));
            members.pop();
        }
    }
    // The same key in another object is no repeat, also after an object with many keys.
    let many: HashMap<String, u8> = (0..100).map(|key| (key.to_string(), 0)).collect();
    assert_written(&vec![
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
    #[serde(rename = "__perennial_x")]
    One(u8),
}

#[test]
fn a_repeated_name_is_refused_and_a_reserved_name_is_noted() {
    assert_refused(&TwoNamesInOne {
        first: 1,
        second: 2,
    });
    assert_written(&EngineField { field: 1 });
    assert_written(&vec![EngineVariant::One(1)]);
    assert_written(&BTreeMap::from([("__builtin_task_code__", 1)]));
    assert_written(&BTreeMap::from([("_h_", 1), ("a__h_", 2)]));
}

/// A value of `levels` nested lists.
fn nested(levels: usize) -> serde_json::Value {
    (0..levels).fold(serde_json::json!(1), |inner, _| {
        serde_json::Value::Array(vec![inner])
    })
}

#[test]
fn the_depth_is_bounded_as_in_a_stored_text() {
    assert_written(&nested(0));
    assert_written(&nested(MAX_JSON_DEPTH));
    assert_refused(&nested(MAX_JSON_DEPTH + 1));
    let raw = |levels: usize| {
        RawValue::from_string(nested(levels).to_string()).expect("the text of a value")
    };
    assert_written(&vec![raw(MAX_JSON_DEPTH - 1)]);
    assert_refused(&vec![raw(MAX_JSON_DEPTH)]);
}

#[test]
fn a_raw_text_is_read_before_it_is_written() {
    let raw = |text: &str| RawValue::from_string(text.to_owned()).expect("the text of a value");
    assert_written(&vec![raw(r#"{"a": [1, 2.50] }"#), raw("1e5")]);
    assert_written(&BTreeMap::from([(
        "held",
        JsonText::parse("[ 1 ]").expect("strict"),
    )]));
    assert_refused(&vec![raw(r#"{"a":1,"a":2}"#)]);
    assert_refused(&vec![raw(r#""\ud800""#)]);
    assert_written(&vec![raw(r#"{"__h_x":1}"#)]);
}

#[test]
fn the_text_of_a_json_value_is_the_text_of_the_oracle() {
    let text = r#"{"b":[1,-0,1.0,1e-7,18446744073709551615,-9223372036854775808],"a":{"":null,"\u0001\"\\\/é":[{}]}}"#;
    let value: serde_json::Value = serde_json::from_str(text).expect("reads");
    assert_written(&value);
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

/// Floats that lie in the middle of two shortest texts. The texts are the ones that Python's `repr` and JavaScript's `String`
/// give: the shortest digits that read back, and of two such texts the one with the even last digit.
///
/// `5.960464477539063e-08` (2^-24) is no exception: the even text `5.960464477539062e-08` does not read back, because below a
/// power of two the floats lie closer.
#[test]
fn a_float_in_the_middle_of_two_texts_has_the_text_of_python() {
    let table: [(f64, &str); 9] = [
        (2.0_f64.powi(-25), "2.9802322387695312e-08"),
        (5.0 * 2.0_f64.powi(-23), "5.960464477539062e-07"),
        (9.0 * 2.0_f64.powi(-23), "1.0728836059570312e-06"),
        (2.0_f64.powi(-24), "5.960464477539063e-08"),
        (3.0 * 2.0_f64.powi(-24), "1.7881393432617188e-07"),
        (-4_276_988_522_146_825.0 / 4.0, "-1069247130536706.2"),
        (5_126_933_103_096_309.0 / 4.0, "1281733275774077.2"),
        (8_514_242_627_359_937.0 / 4.0, "2128560656839984.2"),
        (455_188_041_455_083.0 / 16.0, "28449252590942.688"),
    ];
    for (float, python) in table {
        assert_eq!(to_json_string(&float).expect("finite"), python);
        assert_eq!(
            python_float_text(&shortest_text(float)),
            python,
            "the oracle"
        );
        let mut buffer = [0; STORED_FLOAT_TEXT_MAXIMUM];
        assert_eq!(format_stored_float(float, &mut buffer), Ok(python));
        assert_eq!(serde_json::from_str::<f64>(python).expect("reads"), float);
    }
}

/// The longest text of each notation fits the buffer.
#[test]
fn the_longest_text_of_a_float_fits_its_bound() {
    for (float, text) in [
        (-2.225_073_858_507_201_4e-308, "-2.2250738585072014e-308"),
        (-1.407_470_518_826_136_4e113, "-1.4074705188261364e+113"),
        (-0.000_123_456_789_012_345_67, "-0.00012345678901234567"),
        (-1e15, "-1000000000000000.0"),
        (-0.0, "-0.0"),
        (0.0, "0.0"),
    ] {
        let mut buffer = [0; STORED_FLOAT_TEXT_MAXIMUM];
        assert_eq!(format_stored_float(float, &mut buffer), Ok(text));
    }
}

#[test]
fn a_float_that_is_not_finite_has_no_stored_text() {
    for float in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let mut buffer = [0; STORED_FLOAT_TEXT_MAXIMUM];
        assert_eq!(format_stored_float(float, &mut buffer), Err(FloatNotFinite));
    }
}

/// A float that serde_json's fast reader gives back as the next float.
#[test]
fn a_float_reads_back_with_every_bit() {
    let float = 4.765420593485791e+108_f64;
    let text = JsonText::of(&float, TextRule::Stored).expect("finite");
    assert_eq!(text.get(), "4.765420593485791e+108");
    let back: f64 = text.decode().expect("reads");
    assert_eq!(back.to_bits(), float.to_bits());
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
        let text = written(&|text| push_float(text, float));
        let mut buffer = [0; STORED_FLOAT_TEXT_MAXIMUM];
        assert_eq!(format_stored_float(float, &mut buffer), Ok(text.as_str()));
        assert_eq!(text, python_float_text(&shortest_text(float)));
        let back: f64 = serde_json::from_str(&text).expect("the text of a float reads");
        assert_eq!(back.to_bits(), float.to_bits(), "{text}");
        let narrow = float as f32;
        if narrow.is_finite() {
            let text = written(&|text| push_float(text, narrow));
            assert_eq!(text, python_float_text(&shortest_text(narrow)));
            let back: f32 = serde_json::from_str(&text).expect("the text of a float reads");
            assert_eq!(back.to_bits(), narrow.to_bits(), "{text}");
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
                assert_written(&text);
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
fn a_random_value_has_the_text_of_the_oracle_and_reads_back() {
    let mut dice = Dice(20_261_227);
    for _ in 0..3_000 {
        let value = random_value(&mut dice, 6);
        assert_written(&value);
        let text = JsonText::of(&value, TextRule::Stored).expect("strict JSON");
        let read: serde_json::Value = text.decode().expect("reads");
        let written_again = JsonText::of(&read, TextRule::Stored).expect("strict JSON");
        assert_eq!(written_again.get(), text.get());
        // With the feature on, serde_json compares two numbers by their text: `1e-9` is not `1e-09`.
        if cfg!(not(feature = "arbitrary-precision")) {
            assert_eq!(read, value);
        }
    }
}

/// A `Serialize` that refuses keeps its own words, and a fault inside a raw text has its place in the whole text.
#[test]
fn a_refusal_has_the_words_and_the_place_of_the_oracle() {
    struct Refuses;

    impl Serialize for Refuses {
        fn serialize<S: Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
            Err(ser::Error::custom("the price has no currency"))
        }
    }

    assert_refused(&vec![Some(Refuses)]);
    let raw = RawValue::from_string(r#"{"a":1,"b":{"c":1,"c":2}}"#.to_owned()).expect("a value");
    assert_refused(&("before", raw));
}

/// A value with two faults has the refusal of the first one in the order of its text, as a text with two faults has. The
/// oracle finds a float that is not finite before every other fault, so it does not judge this.
#[test]
fn of_two_faults_the_first_in_the_order_of_the_text_is_the_refusal() {
    let refusal = |value: &dyn Fn() -> Result<(String, TextShape), JsonTextRefused>| {
        value().expect_err("two faults").to_string()
    };
    let repeated = || Members(vec![("a", 1), ("a", 2)]);
    let deep = || nested(MAX_JSON_DEPTH);

    let first = refusal(&|| strict_text_of(&(repeated(), f64::NAN), TextRule::Stored));
    assert!(first.contains("repeats the key at byte 8"), "{first}");
    let first = refusal(&|| strict_text_of(&(f64::NAN, repeated()), TextRule::Stored));
    assert!(first.contains("non-finite f64 float"), "{first}");
    let first = refusal(&|| strict_text_of(&(deep(), f64::NAN), TextRule::Stored));
    assert!(first.contains("nested deeper than 300 levels"), "{first}");
    let first = refusal(&|| strict_text_of(&(f64::NAN, deep()), TextRule::Stored));
    assert!(first.contains("non-finite f64 float"), "{first}");
}

/// The two rules of a user value stand in the same order as every other fault: the writer gives what the check of the text
/// gives for the same bytes.
#[test]
fn a_user_value_has_its_two_rules_in_the_order_of_the_text() {
    use crate::core::codec::{check_json_text_with, from_json_str, MAX_VALUE_JSON_DEPTH};

    let raw = |text: String| RawValue::from_string(text).expect("the text of a value");
    let engine = || BTreeMap::from([("__h_x", 1)]);
    let deep = || nested(MAX_VALUE_JSON_DEPTH);
    let values = [
        serde_json::json!([engine(), deep()]).to_string(),
        serde_json::json!([deep(), engine()]).to_string(),
        nested(MAX_VALUE_JSON_DEPTH).to_string(),
        serde_json::json!({"a": {"__perennial_x": deep()}}).to_string(),
    ];
    for text in values {
        let expected = check_json_text_with(&text, TextRule::UserValue);
        let as_value: serde_json::Value = from_json_str(&text).expect("strict JSON");
        let written = strict_text_of(&as_value, TextRule::UserValue);
        let as_raw = strict_text_of(&raw(text.clone()), TextRule::UserValue);
        for written in [written, as_raw] {
            match (&expected, written) {
                (Ok(()), Ok(_)) => {}
                (Err(expected), Err(JsonTextRefused::NotStrictJson(refused))) => {
                    assert_eq!(&refused, expected, "{text}");
                }
                (expected, written) => panic!("{text}: {expected:?}, {written:?}"),
            }
        }
    }
    let before_nan = strict_text_of(&(engine(), f64::NAN), TextRule::UserValue);
    assert!(matches!(
        before_nan,
        Err(JsonTextRefused::NotStrictJson(StrictJsonError::EngineKey {
            offset: 2
        }))
    ));
    let after_nan = strict_text_of(&(f64::NAN, engine()), TextRule::UserValue);
    assert!(matches!(after_nan, Err(JsonTextRefused::NotJsonNative(_))));
}

thread_local! {
    static COUNTED: std::cell::RefCell<Vec<usize>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// The text of `value` within `limit` bytes, and the counts of its progress for each 100 bytes.
fn within<T: Serialize>(
    value: &T,
    limit: usize,
) -> (Result<usize, BoundedTextRefused>, Vec<usize>) {
    COUNTED.with(|counted| counted.borrow_mut().clear());
    let bound = WriteBound {
        limit,
        count_every: 100,
        counted: |bytes| COUNTED.with(|counted| counted.borrow_mut().push(bytes)),
    };
    let length = strict_text_within(value, TextRule::UserValue, bound).map(|(text, _)| text.len());
    (length, COUNTED.with(|counted| counted.borrow().clone()))
}

#[test]
fn a_write_stops_at_its_limit_and_tells_its_progress() {
    let rows = vec!["a row of text"; 100];
    let whole = to_json_string(&rows).expect("a text").len();

    let (written, counts) = within(&rows, whole);
    assert_eq!(written.expect("the limit is the size"), whole);
    assert!(
        counts.len() >= whole / 200 && counts.iter().all(|bytes| *bytes >= 100),
        "{counts:?}"
    );
    assert!(whole - counts.iter().sum::<usize>() < 200, "{counts:?}");

    let (above, _) = within(&rows, whole - 1);
    assert!(matches!(above, Err(BoundedTextRefused::AboveLimit { limit }) if limit == whole - 1));
    let (above, counts) = within(&rows, 250);
    assert!(matches!(
        above,
        Err(BoundedTextRefused::AboveLimit { limit: 250 })
    ));
    assert!(counts.iter().sum::<usize>() <= 250, "{counts:?}");
    let (above, counts) = within(&"x".repeat(10_000), 1_000);
    assert!(matches!(
        above,
        Err(BoundedTextRefused::AboveLimit { limit: 1_000 })
    ));
    assert!(counts.is_empty(), "{counts:?}");
}

/// Two keys with equal hashes are no repeated key: a read of the object tells.
#[test]
fn a_key_with_the_hash_of_another_key_is_no_repeat() {
    let mut writer = Writer::new(TextRule::Stored, None);
    let mut object = Container::open(&mut writer, ContainerEnd::Object).expect("one level");
    object.key("first").expect("a new key");
    object.writer.text.push_str("1,\"second\":");
    assert!(object.check_repeated().is_ok());
    object.writer.text.push_str("2,\"first\":");
    assert!(object.check_repeated().is_err());
}

/// `serde_json/arbitrary_precision` re-routes every number through a map
/// token, which every serde buffering path then rejects for a typed float.
/// The flag applies to the whole build graph, so turning it on here would
/// break `#[serde(flatten)]`, `#[serde(tag)]` and `#[serde(untagged)]`
/// containers in consumer crates that Perennial never sees. It stays behind
/// the off-by-default `arbitrary-precision` feature.
#[cfg(not(feature = "arbitrary-precision"))]
#[test]
fn default_build_leaves_serde_buffering_paths_usable_for_floats() {
    #[derive(Deserialize)]
    struct Area {
        rooms: f64,
    }

    #[derive(Deserialize)]
    #[serde(tag = "category")]
    enum Tagged {
        Flat(Area),
    }

    #[derive(Deserialize)]
    struct Flattened {
        #[serde(flatten)]
        area: Area,
    }

    let tagged: Tagged =
        serde_json::from_str(r#"{"category":"Flat","rooms":1.5}"#).expect("tagged enum");
    let Tagged::Flat(area) = tagged;
    assert_eq!(area.rooms, 1.5);

    let flattened: Flattened = serde_json::from_str(r#"{"rooms":1.5}"#).expect("flattened struct");
    assert_eq!(flattened.area.rooms, 1.5);
}

#[derive(Serialize, Deserialize)]
struct Metric {
    name: String,
    value: f64,
}

#[derive(Serialize)]
struct Nested {
    inner: Vec<Metric>,
    ratio: f32,
}

#[test]
fn finite_floats_serialize_identically_to_serde_json() {
    let m = Metric {
        name: "ok".to_owned(),
        value: 1.5,
    };
    let strict = to_json_bytes(&m).expect("finite serializes");
    let plain = serde_json::to_vec(&m).expect("serde_json");
    assert_eq!(strict, plain, "finite output must be byte-identical");
}

/// Each float is written as Python 3.13's `json.dumps` writes it (the
/// texts come from `json.dumps(value)`), and reads back to itself.
#[test]
fn floats_are_written_as_python_writes_them() {
    let table: [(f64, &str); 20] = [
        (0.1, "0.1"),
        (123.0, "123.0"),
        (-0.0, "-0.0"),
        (0.0, "0.0"),
        (-2.5, "-2.5"),
        (12.5, "12.5"),
        (1_234_567.0, "1234567.0"),
        (0.0001, "0.0001"),
        (1e-05, "1e-05"),
        (2.5e-05, "2.5e-05"),
        (1.5e-07, "1.5e-07"),
        (1e15, "1000000000000000.0"),
        (1e16, "1e+16"),
        (1.2345e22, "1.2345e+22"),
        (123_456_789_012_345_680.0, "1.2345678901234568e+17"),
        (1e100, "1e+100"),
        (-1e-300, "-1e-300"),
        (5e-324, "5e-324"),
        (f64::MAX, "1.7976931348623157e+308"),
        (0.300_000_000_000_000_04, "0.30000000000000004"),
    ];
    for (value, python) in table {
        let text = to_json_string(&value).expect("a finite float encodes");
        assert_eq!(text, python, "{value:e}");
        let back: f64 = serde_json::from_str(&text).expect("the text reads back");
        assert_eq!(back.to_bits(), value.to_bits(), "{python}");
    }
}

/// An `f32` takes the same notation, with its own shortest digits.
#[test]
fn an_f32_is_written_in_python_notation() {
    assert_eq!(to_json_string(&0.1_f32).unwrap(), "0.1");
    assert_eq!(to_json_string(&1e-7_f32).unwrap(), "1e-07");
    assert_eq!(to_json_string(&2.0_f32).unwrap(), "2.0");
}

/// A float inside a `serde_json::Value` takes the same notation.
#[test]
fn a_float_inside_a_json_value_is_written_in_python_notation() {
    let value = serde_json::json!({"f": 1e-05, "g": [1e16, 0.5]});
    assert_eq!(
        to_json_string(&value).unwrap(),
        r#"{"f":1e-05,"g":[1e+16,0.5]}"#
    );
}

#[test]
fn f64_max_and_min_round_trip() {
    for value in [f64::MAX, f64::MIN, f64::MIN_POSITIVE, 0.0, -0.0] {
        let m = Metric {
            name: "edge".to_owned(),
            value,
        };
        let bytes = to_json_bytes(&m).expect("finite edge serializes");
        let back: Metric = serde_json::from_slice(&bytes).expect("round-trip");
        assert_eq!(back.value.to_bits(), value.to_bits());
    }
}

#[test]
fn nan_in_struct_field_is_rejected() {
    let m = Metric {
        name: "bad".to_owned(),
        value: f64::NAN,
    };
    let err = to_json_bytes(&m).expect_err("NaN must be rejected");
    assert!(err.to_string().contains("non-finite"), "{err}");
}

#[test]
fn infinity_variants_are_rejected() {
    for value in [f64::INFINITY, f64::NEG_INFINITY] {
        let m = Metric {
            name: "bad".to_owned(),
            value,
        };
        assert!(to_json_bytes(&m).is_err(), "±Infinity must be rejected");
    }
}

#[test]
fn non_finite_f32_is_rejected() {
    let n = Nested {
        inner: vec![],
        ratio: f32::INFINITY,
    };
    let err = to_json_bytes(&n).expect_err("non-finite f32 must be rejected");
    assert!(err.to_string().contains("non-finite"), "{err}");
}

#[test]
fn non_finite_is_rejected_at_any_depth() {
    // Nested inside a Vec inside a struct.
    let n = Nested {
        inner: vec![Metric {
            name: "deep".to_owned(),
            value: f64::NAN,
        }],
        ratio: 1.0,
    };
    assert!(to_json_bytes(&n).is_err(), "nested NaN must be rejected");

    // Inside a map value.
    let mut map: HashMap<String, f64> = HashMap::new();
    map.insert("k".to_owned(), f64::INFINITY);
    assert!(
        to_json_bytes(&map).is_err(),
        "map-value Inf must be rejected"
    );

    // As a bare positional value (top-level).
    assert!(
        to_json_bytes(&f64::NAN).is_err(),
        "top-level NaN must be rejected"
    );
}

#[test]
fn integers_and_strings_pass_through() {
    // i128/u128 must not regress to the trait's "unsupported" default.
    let big: i128 = i128::MAX;
    assert_eq!(
        to_json_bytes(&big).unwrap(),
        serde_json::to_vec(&big).unwrap()
    );
    let s = "hello";
    assert_eq!(to_json_bytes(&s).unwrap(), serde_json::to_vec(&s).unwrap());
}

/// The rules of a user value, checked while the value is written.
mod user_value_rules {
    use std::collections::BTreeMap;

    use serde::Serialize;

    use super::super::{token_form, TokenForm, NUMBER_TOKEN};
    use crate::core::codec::{
        check_json_bytes_with, check_user_value_text, to_json_bytes, JsonText, JsonTextRefused,
        StrictJsonError, TextRule, UserValueRefused, MAX_INT_DIGITS, MAX_VALUE_JSON_DEPTH,
    };

    fn nested(levels: usize) -> serde_json::Value {
        let mut value = serde_json::json!([1]);
        for _ in 1..levels {
            value = serde_json::Value::Array(vec![value]);
        }
        value
    }

    /// Why a value is no user value.
    #[derive(Debug)]
    enum UserValueEncodeError {
        Encode(JsonTextRefused),
        Rule(UserValueRefused),
    }

    /// The bytes of `value`, written and then judged by the rules of a user value.
    fn encoded<T: Serialize>(value: &T) -> Result<Vec<u8>, UserValueEncodeError> {
        let text = JsonText::of(value, TextRule::Stored).map_err(UserValueEncodeError::Encode)?;
        check_user_value_text(&text, MAX_VALUE_JSON_DEPTH).map_err(UserValueEncodeError::Rule)?;
        Ok(text.into_bytes())
    }

    /// Whether `serde_json` of this process writes a struct of the token
    /// name as a number (it runs with `arbitrary_precision`). The tests
    /// of the token arm gate on what `serde_json` does, not on the
    /// feature flag of core: another crate of a workspace build can turn
    /// the flag of `serde_json` on.
    fn token_is_a_number() -> bool {
        match token_form() {
            TokenForm::Number => true,
            TokenForm::Object => false,
        }
    }

    /// A value at the depth bound is written; one level deeper is the
    /// refusal, with the bytes before it written.
    #[test]
    fn the_depth_bound_is_the_bound_of_a_user_value() {
        let at_bound = encoded(&nested(MAX_VALUE_JSON_DEPTH)).expect("the bound is allowed");
        assert_eq!(
            at_bound,
            to_json_bytes(&nested(MAX_VALUE_JSON_DEPTH)).unwrap()
        );
        match encoded(&nested(MAX_VALUE_JSON_DEPTH + 1)) {
            Err(UserValueEncodeError::Rule(UserValueRefused::DeeperThanValueBound { limit })) => {
                assert_eq!(limit, MAX_VALUE_JSON_DEPTH);
            }
            other => panic!("the level past the bound was not refused: {other:?}"),
        }
    }

    #[test]
    fn an_engine_key_is_refused_in_a_map_a_struct_and_a_variant() {
        #[derive(Serialize)]
        #[allow(non_snake_case, dead_code)]
        struct Holds {
            __h_task_result__: u8,
        }

        #[derive(Serialize)]
        #[allow(non_snake_case, non_camel_case_types, dead_code)]
        enum Named {
            __perennial_variant(u8),
            Tuple(u8, u8),
            Struct { __builtin_task_code__: u8 },
        }

        let by_map: BTreeMap<String, u8> = BTreeMap::from([("__h_x".to_owned(), 1)]);
        let inside_array = serde_json::json!([{ "ok": [{ "__builtin_task_code__": 1 }] }]);
        let results = [
            encoded(&by_map),
            encoded(&Holds {
                __h_task_result__: 1,
            }),
            encoded(&Named::__perennial_variant(1)),
            encoded(&Named::Struct {
                __builtin_task_code__: 1,
            }),
            encoded(&inside_array),
        ];
        for result in results {
            assert!(
                matches!(
                    result,
                    Err(UserValueEncodeError::Rule(
                        UserValueRefused::EngineKey { .. }
                    ))
                ),
                "{result:?}"
            );
        }
        // A value that holds the key text, and a key that only starts like
        // one, are not engine keys.
        assert!(encoded(&serde_json::json!({ "note": "__h_task_result__" })).is_ok());
        assert!(encoded(&serde_json::json!({ "_h_x": 1, "h__": 2 })).is_ok());
        assert!(encoded(&Named::Tuple(1, 2)).is_ok());
    }

    /// A key that is not text is the serializer's refusal, not a rule.
    #[test]
    fn a_key_that_is_not_text_is_left_to_the_serializer() {
        let by_number: BTreeMap<(u8, u8), u8> = BTreeMap::from([((1, 2), 3)]);
        assert!(matches!(
            encoded(&by_number),
            Err(UserValueEncodeError::Encode(_))
        ));
        let by_integer: BTreeMap<u8, u8> = BTreeMap::from([(1, 3)]);
        assert_eq!(encoded(&by_integer).unwrap(), br#"{"1":3}"#);
    }

    /// The levels that the text of a value has are the levels that the
    /// encode counts: a variant writes one object around its value, a
    /// tuple or struct variant two.
    #[test]
    fn the_levels_counted_while_writing_are_the_levels_of_the_text() {
        #[derive(Serialize)]
        enum Chain {
            End,
            Newtype(Box<Chain>),
            Tuple(u8, Box<Chain>),
            Struct { next: Box<Chain> },
        }

        fn chain(links: usize, link: fn(Box<Chain>) -> Chain) -> Chain {
            (0..links).fold(Chain::End, |inner, _| link(Box::new(inner)))
        }

        let makers: [fn(Box<Chain>) -> Chain; 3] = [
            Chain::Newtype,
            |inner| Chain::Tuple(0, inner),
            |inner| Chain::Struct { next: inner },
        ];
        for make in makers {
            for links in [10, 49, 50, 51, 66, 67, 68, 99, 100, 101, 150] {
                let value = chain(links, make);
                let text = to_json_bytes(&value).unwrap();
                let by_text = check_json_bytes_with(&text, TextRule::UserValue);
                let by_encode = encoded(&value);
                match (by_text, by_encode) {
                    (Ok(()), Ok(_)) => {}
                    (
                        Err(StrictJsonError::TooDeep { limit }),
                        Err(UserValueEncodeError::Rule(UserValueRefused::DeeperThanValueBound {
                            limit: encode_limit,
                        })),
                    ) => assert_eq!(limit, encode_limit),
                    (by_text, by_encode) => panic!(
                        "{links} links: the check of the text gave {by_text:?}, the encode \
                         gave {by_encode:?}"
                    ),
                }
            }
        }
    }

    /// A leaf inside `arrays` arrays, written by its own `Serialize`.
    struct Inside<'a, L> {
        arrays: usize,
        leaf: &'a L,
    }

    impl<L: Serialize> Serialize for Inside<'_, L> {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            use serde::ser::SerializeSeq;
            match self.arrays {
                0 => self.leaf.serialize(serializer),
                arrays => {
                    let mut seq = serializer.serialize_seq(Some(1))?;
                    seq.serialize_element(&Inside {
                        arrays: arrays - 1,
                        leaf: self.leaf,
                    })?;
                    seq.end()
                }
            }
        }
    }

    /// The bytes of a `serialize_bytes` call: serde_json writes an array.
    struct Bytes;

    impl Serialize for Bytes {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            serializer.serialize_bytes(&[1, 2])
        }
    }

    /// A `serialize_bytes` leaf inside 199 levels is accepted; inside 200
    /// it is refused with the error that the read side gives.
    #[test]
    fn bytes_are_one_level_like_the_text() {
        let at_bound = Inside {
            arrays: MAX_VALUE_JSON_DEPTH - 1,
            leaf: &Bytes,
        };
        let text = encoded(&at_bound).expect("bytes inside 199 levels make 200");
        assert_eq!(check_json_bytes_with(&text, TextRule::UserValue), Ok(()));
        let past_bound = Inside {
            arrays: MAX_VALUE_JSON_DEPTH,
            leaf: &Bytes,
        };
        let text = to_json_bytes(&past_bound).unwrap();
        let by_text = check_json_bytes_with(&text, TextRule::UserValue);
        assert_eq!(
            by_text,
            Err(StrictJsonError::TooDeep {
                limit: MAX_VALUE_JSON_DEPTH
            })
        );
        match encoded(&past_bound) {
            Err(UserValueEncodeError::Rule(UserValueRefused::DeeperThanValueBound { limit })) => {
                assert_eq!(limit, MAX_VALUE_JSON_DEPTH);
            }
            other => panic!("bytes inside 200 levels were not refused: {other:?}"),
        }
    }

    struct NumberToken(&'static str);

    impl Serialize for NumberToken {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            use serde::ser::SerializeStruct;
            let mut token = serializer.serialize_struct(NUMBER_TOKEN, 1)?;
            token.serialize_field(NUMBER_TOKEN, self.0)?;
            token.end()
        }
    }

    /// The token opens no level and holds a number that the strict read
    /// accepts: the rule of the reader, in the encode.
    #[test]
    fn a_number_token_opens_no_level_and_holds_a_number() {
        if !token_is_a_number() {
            return;
        }
        let token_inside = |arrays: usize, text: &'static str| {
            encoded(&Inside {
                arrays,
                leaf: &NumberToken(text),
            })
        };
        assert!(token_inside(MAX_VALUE_JSON_DEPTH, "1").is_ok());
        assert!(matches!(
            token_inside(MAX_VALUE_JSON_DEPTH + 1, "1"),
            Err(UserValueEncodeError::Rule(
                UserValueRefused::DeeperThanValueBound { .. }
            ))
        ));
        for accepted in ["0", "-12", "1.5", "-0.25e3", "1e308", "5e-324", "1E+2"] {
            assert!(token_inside(0, accepted).is_ok(), "{accepted}");
        }
        let at_limit: &'static str = "9".repeat(MAX_INT_DIGITS).leak();
        let over_limit: &'static str = "9".repeat(MAX_INT_DIGITS + 1).leak();
        assert!(token_inside(0, at_limit).is_ok());
        let refused = [over_limit, "1e400", "-1e400", "1.5.5", "abc"];
        for text in refused {
            match token_inside(0, text) {
                Err(UserValueEncodeError::Encode(error)) => {
                    assert!(error.to_string().contains("a number is refused"), "{error}");
                }
                other => panic!("the number text was not refused: {other:?}"),
            }
        }
        // The reader refuses the same texts, with the same rules.
        assert!(matches!(
            check_json_bytes_with(over_limit.as_bytes(), TextRule::UserValue),
            Err(StrictJsonError::IntegerTooLong { .. })
        ));
        assert!(matches!(
            check_json_bytes_with(b"1e400", TextRule::UserValue),
            Err(StrictJsonError::NonFiniteFloat { .. })
        ));
    }

    /// Where `serde_json` writes the token as a number, the token is
    /// written as the number.
    #[test]
    fn a_number_token_is_written_as_its_text() {
        if !token_is_a_number() {
            return;
        }
        let value = Inside {
            arrays: 2,
            leaf: &NumberToken("1.5"),
        };
        assert_eq!(encoded(&value).unwrap(), b"[[1.5]]");
        assert_eq!(encoded(&value).unwrap(), to_json_bytes(&value).unwrap());
    }

    /// A token whose text has a fraction or an exponent is written as the
    /// float it reads as, in the notation of every other float: the
    /// stored bytes do not depend on whether `serde_json` keeps the text
    /// of a number.
    #[test]
    fn a_float_token_is_written_in_python_notation() {
        if !token_is_a_number() {
            return;
        }
        let table = [
            ("1e-05", "1e-05"),
            ("0.00001", "1e-05"),
            ("1E5", "100000.0"),
            ("0.1", "0.1"),
            ("1.0", "1.0"),
            ("-0.0", "-0.0"),
            ("1e16", "1e+16"),
            ("1.5E-7", "1.5e-07"),
            ("12345678901234567890.5", "1.2345678901234567e+19"),
        ];
        for (text, expected) in table {
            let written = encoded(&NumberToken(text)).expect(text);
            assert_eq!(String::from_utf8(written).unwrap(), expected, "{text}");
            let strict = to_json_bytes(&NumberToken(text)).expect(text);
            assert_eq!(String::from_utf8(strict).unwrap(), expected, "{text}");
        }
    }

    /// Text that is not a JSON number is refused, also where Rust's float
    /// parser reads it.
    #[test]
    fn a_number_token_holds_the_json_number_grammar() {
        if !token_is_a_number() {
            return;
        }
        let refused = [
            "5.", ".5", "+1", "01", "-01", "1e", "1e+", "1.e5", "-", "", "1 ", "0x10", "inf",
            "NaN", "1_0", "1.5.5", "--1",
        ];
        for text in refused {
            match encoded(&NumberToken(text)) {
                Err(UserValueEncodeError::Encode(error)) => {
                    assert!(error.to_string().contains("a number is refused"), "{text}");
                }
                other => panic!("`{text}` was not refused: {other:?}"),
            }
        }
    }

    /// Where `serde_json` has no `arbitrary_precision`, a
    /// `serde_json::Value` parsed from a text holds an `i64`, a `u64` or
    /// an `f64`: an integer above `u64::MAX` becomes the nearest `f64`,
    /// `-0` becomes a float, and a text that no `f64` holds is a read
    /// error. The bytes of the plain path.
    #[test]
    fn a_value_without_the_feature_writes_what_the_float_holds() {
        if token_is_a_number() {
            return;
        }
        let table = [
            ("-0", "-0.0"),
            ("0", "0"),
            ("1E5", "100000.0"),
            ("1e-05", "1e-05"),
            ("0.1", "0.1"),
            ("1.0", "1.0"),
            ("18446744073709551615", "18446744073709551615"),
            ("18446744073709551616", "1.8446744073709552e+19"),
        ];
        for (text, expected) in table {
            let value: serde_json::Value = serde_json::from_str(text).expect(text);
            let written = encoded(&value).expect(text);
            assert_eq!(String::from_utf8(written).unwrap(), expected, "{text}");
        }
        for text in ["1e400".to_owned(), "9".repeat(MAX_INT_DIGITS + 1)] {
            assert!(serde_json::from_str::<serde_json::Value>(&text).is_err());
        }
    }

    /// Where `serde_json` has `arbitrary_precision`, a `serde_json::Value`
    /// parsed from a text is written with the float notation of the plain
    /// path, and an integer keeps its digits (`-0` is `0`).
    #[test]
    fn a_value_with_the_feature_on_keeps_integer_digits_and_writes_floats_in_python_notation() {
        if !token_is_a_number() {
            return;
        }
        let big = "18446744073709551616";
        let digits_4300: &'static str = "9".repeat(MAX_INT_DIGITS).leak();
        let table: [(&str, &str); 9] = [
            ("-0", "0"),
            ("0", "0"),
            ("1E5", "100000.0"),
            ("1e-05", "1e-05"),
            ("0.1", "0.1"),
            ("1.0", "1.0"),
            (big, big),
            ("-18446744073709551616", "-18446744073709551616"),
            (digits_4300, digits_4300),
        ];
        for (text, expected) in table {
            let value: serde_json::Value = serde_json::from_str(text).expect(text);
            let written = encoded(&value).expect(text);
            assert_eq!(String::from_utf8(written).unwrap(), expected, "{text}");
        }
        let over = "9".repeat(MAX_INT_DIGITS + 1);
        let refused: Result<serde_json::Value, _> = serde_json::from_str(&over);
        assert!(encoded(&refused.expect("parses")).is_err());
        let huge: Result<serde_json::Value, _> = serde_json::from_str("1e400");
        assert!(encoded(&huge.expect("parses")).is_err());
    }

    /// A struct of the token name that is not a number token is refused.
    #[test]
    fn a_struct_of_the_token_name_holds_only_the_text_of_a_number() {
        if !token_is_a_number() {
            return;
        }
        struct WrongField;
        struct NotText;

        impl Serialize for WrongField {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeStruct;
                let mut token = serializer.serialize_struct(NUMBER_TOKEN, 1)?;
                token.serialize_field("other", "1")?;
                token.end()
            }
        }

        impl Serialize for NotText {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                use serde::ser::SerializeStruct;
                let mut token = serializer.serialize_struct(NUMBER_TOKEN, 1)?;
                token.serialize_field(NUMBER_TOKEN, &1_u8)?;
                token.end()
            }
        }

        assert!(matches!(
            encoded(&WrongField),
            Err(UserValueEncodeError::Encode(_))
        ));
        assert!(matches!(
            encoded(&NotText),
            Err(UserValueEncodeError::Encode(_))
        ));
    }

    /// An integer token that 64 bits hold is written by `serialize_i64` or
    /// `serialize_u64`: `-0` is `0`, as in every client. Where `serde_json`
    /// writes the token as an object, the token is an ordinary struct and
    /// its text is a string.
    #[test]
    fn a_negative_zero_integer_token_is_zero() {
        let table = [
            ("-0", "0"),
            ("0", "0"),
            ("-9223372036854775808", "-9223372036854775808"),
            ("18446744073709551615", "18446744073709551615"),
        ];
        for (text, as_a_number) in table {
            let written =
                String::from_utf8(encoded(&NumberToken(text)).expect(text)).expect("UTF-8");
            match token_form() {
                TokenForm::Number => assert_eq!(written, as_a_number, "{text}"),
                TokenForm::Object => {
                    assert_eq!(written, format!("{{\"{NUMBER_TOKEN}\":\"{text}\"}}"));
                }
            }
        }
    }

    /// Where `serde_json` writes the token struct as an object, the encode
    /// counts it as one level and gives, for the text it wrote, the
    /// verdict of the check of that text.
    #[test]
    fn a_token_struct_is_an_object_where_serde_json_writes_an_object() {
        if token_is_a_number() {
            return;
        }
        for text in ["1", "abc", "5."] {
            for arrays in [
                MAX_VALUE_JSON_DEPTH - 2,
                MAX_VALUE_JSON_DEPTH - 1,
                MAX_VALUE_JSON_DEPTH,
            ] {
                let value = Inside {
                    arrays,
                    leaf: &NumberToken(text),
                };
                let written = to_json_bytes(&value).expect(text);
                let by_text = check_json_bytes_with(&written, TextRule::UserValue);
                let by_encode = encoded(&value);
                match (by_text, by_encode) {
                    (Ok(()), Ok(bytes)) => assert_eq!(bytes, written, "{text} {arrays}"),
                    (
                        Err(StrictJsonError::TooDeep { limit }),
                        Err(UserValueEncodeError::Rule(UserValueRefused::DeeperThanValueBound {
                            limit: encode_limit,
                        })),
                    ) => assert_eq!(limit, encode_limit),
                    (by_text, by_encode) => panic!(
                        "`{text}` in {arrays} arrays: the check of the text gave \
                         {by_text:?}, the encode gave {by_encode:?}"
                    ),
                }
            }
        }
    }
}

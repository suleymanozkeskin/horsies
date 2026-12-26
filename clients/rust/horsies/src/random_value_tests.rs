//! A program gets back each value that it gives, for nested types and random values. The Python twin is
//! `clients/python/tests/unit/test_random_unions.py`, and the TypeScript twin
//! `clients/typescript/tests/unit/random_values.test.ts`.
//!
//! A Rust type is made at compile time, so the types here are not random: each container stands around each leaf type,
//! and each container around each container of three leaf types. The values are random, from a fixed seed.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Debug;

use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::json_values::{json_bytes_of, value_of_json};
use crate::{TaskRunId, TaskRunRef};

/// Fixed: the test tries the same values at each run, so a failure repeats.
const SEED: u32 = 20_261_223;
/// Engine tuning: more values find a rarer fault, and the test takes longer.
const VALUES_OF_A_TYPE: usize = 40;

/// Random numbers from a fixed seed (the generator "mulberry32").
pub(crate) struct Dice(pub(crate) u32);

impl Dice {
    /// A number from 0 to below `sides`.
    pub(crate) fn below(&mut self, sides: usize) -> usize {
        self.0 = self.0.wrapping_add(0x6d2b_79f5);
        let mut mixed = (self.0 ^ (self.0 >> 15)).wrapping_mul(1 | self.0);
        mixed ^= mixed.wrapping_add((mixed ^ (mixed >> 7)).wrapping_mul(61 | mixed));
        let drawn = usize::try_from(mixed ^ (mixed >> 14)).expect("32 bits fit");
        drawn % sides
    }

    pub(crate) fn one_of<T: Clone>(&mut self, values: &[T]) -> T {
        values[self.below(values.len())].clone()
    }
}

/// A type of a user value, and how to make a random value of it.
trait Sampled: Serialize + DeserializeOwned + PartialEq + Debug {
    /// Whether a value of the type is `null` in JSON. serde reads `null` as the `None` of an `Option` around it, so no
    /// `Option` stands around such a type here.
    const HOLDS_NULL: bool = false;
    /// Whether serde reads the type inside an enum with its tag beside the value (`#[serde(tag = "...")]`). It reads no
    /// integer of 128 bits there.
    const READS_BESIDE_A_TAG: bool = true;

    fn sample(dice: &mut Dice) -> Self;
}

macro_rules! leaf {
    ($($ty:ty: [$($value:expr),+ $(,)?]),+ $(,)?) => {$(
        impl Sampled for $ty {
            fn sample(dice: &mut Dice) -> Self {
                dice.one_of(&[$($value),+])
            }
        }
    )+};
}

fn at(micros: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(micros).expect("an instant in range")
}

fn day(year: i32) -> NaiveDate {
    NaiveDate::from_ymd_opt(year, 2, 28).expect("a date")
}

fn time(micro: u32) -> NaiveTime {
    NaiveTime::from_hms_micro_opt(23, 59, 59, micro).expect("a time")
}

fn run() -> TaskRunId {
    "tr_AQEBkvawAABwAIAAAAAAAAChlCcyPA"
        .parse()
        .expect("the text of a run id")
}

leaf! {
    bool: [true, false],
    i64: [0, 5, -7, i64::MIN, i64::MAX],
    u64: [0, u64::MAX],
    f64: [0.0, 5.0, 1.5, 0.1, -2.5e-300, 1e21, f64::MAX, 123_456_789_012_345_680_000.0],
    f32: [0.0, 0.1, f32::MAX],
    char: ['a', '"', '\u{e9}'],
    String: [String::new(), "red".to_owned(), "null".to_owned(), "a\"b\\c\n".to_owned(), "\u{1f40e}".to_owned()],
    DateTime<Utc>: [at(0), at(-1), at(1_700_000_000_123_456)],
    NaiveDate: [day(1), day(2026)],
    NaiveTime: [time(0), time(1)],
    NaiveDateTime: [day(2026).and_time(time(500_000))],
    std::time::Duration: [std::time::Duration::ZERO, std::time::Duration::new(5, 1)],
    TaskRunId: [run()],
    TaskRunRef<i64, i64, crate::NoError>: [TaskRunRef::of_parts(run(), "sample_task".to_owned())],
    Color: [Color::Red, Color::DarkBlue],
}

impl Sampled for i128 {
    const READS_BESIDE_A_TAG: bool = false;

    fn sample(dice: &mut Dice) -> Self {
        dice.one_of(&[0, i128::MIN, i128::MAX])
    }
}

impl Sampled for () {
    const HOLDS_NULL: bool = true;

    fn sample(_dice: &mut Dice) -> Self {}
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Color {
    Red,
    DarkBlue,
}

/// A record that can hold itself.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Page<T> {
    items: Vec<T>,
    after: Option<Box<Page<T>>>,
}

/// An enum with its tag around the value.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
enum Choice<T> {
    Nothing,
    One(T),
    Two(T, T),
    Named { value: T },
}

/// An enum with its tag beside the value.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind")]
enum Tagged<T> {
    Nothing,
    Named { value: T },
}

/// The keys of a map: the core orders none of them, and JSON writes each as a text.
const KEYS: [&str; 6] = ["x", "note", "10", "2", "", "\u{e9}"];

fn several<T: Sampled>(dice: &mut Dice) -> Vec<T> {
    (0..dice.below(3)).map(|_| T::sample(dice)).collect()
}

fn entries<T: Sampled>(dice: &mut Dice) -> Vec<(String, T)> {
    (0..dice.below(3))
        .map(|_| (dice.one_of(&KEYS).to_owned(), T::sample(dice)))
        .collect()
}

impl<T: Sampled> Sampled for Vec<T> {
    fn sample(dice: &mut Dice) -> Self {
        several(dice)
    }
}

impl<T: Sampled> Sampled for Option<T> {
    const HOLDS_NULL: bool = true;

    fn sample(dice: &mut Dice) -> Self {
        (dice.below(3) > 0).then(|| T::sample(dice))
    }
}

impl<T: Sampled> Sampled for BTreeMap<String, T> {
    fn sample(dice: &mut Dice) -> Self {
        entries(dice).into_iter().collect()
    }
}

impl<T: Sampled> Sampled for HashMap<String, T> {
    fn sample(dice: &mut Dice) -> Self {
        entries(dice).into_iter().collect()
    }
}

impl<T: Sampled> Sampled for (T, String) {
    fn sample(dice: &mut Dice) -> Self {
        (T::sample(dice), String::sample(dice))
    }
}

impl<T: Sampled> Sampled for Page<T> {
    fn sample(dice: &mut Dice) -> Self {
        let after = (dice.below(3) == 0).then(|| Box::new(Page::sample(dice)));
        Page {
            items: several(dice),
            after,
        }
    }
}

impl<T: Sampled> Sampled for Choice<T> {
    fn sample(dice: &mut Dice) -> Self {
        match dice.below(4) {
            0 => Choice::Nothing,
            1 => Choice::One(T::sample(dice)),
            2 => Choice::Two(T::sample(dice), T::sample(dice)),
            _ => Choice::Named {
                value: T::sample(dice),
            },
        }
    }
}

impl<T: Sampled> Sampled for Tagged<T> {
    fn sample(dice: &mut Dice) -> Self {
        match dice.below(3) {
            0 => Tagged::Nothing,
            _ => Tagged::Named {
                value: T::sample(dice),
            },
        }
    }
}

/// The types that were tried, and the values that did not come back.
struct Tried {
    dice: Dice,
    types: usize,
    changed: Vec<String>,
}

impl Tried {
    fn values_of<T: Sampled>(&mut self) {
        self.types += 1;
        for _ in 0..VALUES_OF_A_TYPE {
            let value = T::sample(&mut self.dice);
            let read = json_bytes_of(&value).and_then(|bytes| value_of_json::<T>(&bytes));
            if read.as_ref() != Ok(&value) {
                let name = std::any::type_name::<T>();
                self.changed
                    .push(format!("{name}: {value:?} reads as {read:?}"));
            }
        }
    }

    /// `T`, and each container around it.
    fn around<T: Sampled>(&mut self) {
        self.values_of::<T>();
        self.values_of::<Vec<T>>();
        self.values_of::<BTreeMap<String, T>>();
        self.values_of::<HashMap<String, T>>();
        self.values_of::<(T, String)>();
        self.values_of::<Page<T>>();
        self.values_of::<Choice<T>>();
        if T::READS_BESIDE_A_TAG {
            self.values_of::<Tagged<T>>();
        }
        if !T::HOLDS_NULL {
            self.values_of::<Option<T>>();
        }
    }

    /// Each container around `T`, and each container around that.
    fn twice_around<T: Sampled>(&mut self) {
        self.around::<Vec<T>>();
        self.around::<Option<T>>();
        self.around::<BTreeMap<String, T>>();
        self.around::<(T, String)>();
        self.around::<Page<T>>();
        self.around::<Choice<T>>();
        self.around::<Tagged<T>>();
    }
}

#[test]
fn each_value_of_a_nested_type_reads_back_from_its_stored_text() {
    let mut tried = Tried {
        dice: Dice(SEED),
        types: 0,
        changed: Vec::new(),
    };
    macro_rules! around_each {
        ($($leaf:ty),+ $(,)?) => { $(tried.around::<$leaf>();)+ };
    }
    around_each!(
        bool, i64, u64, i128, f64, f32, char, String, DateTime<Utc>, NaiveDate, NaiveTime, NaiveDateTime,
        std::time::Duration, TaskRunId, TaskRunRef<i64, i64, crate::NoError>, Color, (),
    );
    tried.twice_around::<i64>();
    tried.twice_around::<f64>();
    tried.twice_around::<DateTime<Utc>>();
    tried.changed.sort_by_key(String::len);
    let first: Vec<&str> = tried.changed.iter().take(20).map(String::as_str).collect();
    assert!(
        first.is_empty(),
        "{} values of {} types changed:\n{}",
        tried.changed.len(),
        tried.types,
        first.join("\n")
    );
}

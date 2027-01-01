//! The short texts of one decode: a text that repeats is one `str` object.
//!
//! A stored value repeats many short texts: states, currencies, labels, the keys of maps. A `str` cannot change, so
//! the decode gives the object again that it made for the same letters. That takes less time than a new object, and
//! the value needs less memory. The objects are kept for one decode and by nothing else.
//!
//! The reuse must not make a decode slower, so it has three limits:
//!
//! - **Short inputs make each text** ([`LEAST_INPUT_BYTES`]): the table costs more than the repeats save.
//! - **Only the shortest texts are looked up** ([`LONGEST_TEXT_BYTES`]). They repeat in 57 to 100 % of the cases in the
//!   benchmark corpus. Longer texts repeat less, and a look at each one costs more time than it saves.
//! - **A decode whose texts do not repeat stops the reuse.** A miss costs 6 ns and a hit saves 8 to 11 ns (release
//!   build, AMD EPYC Milan, texts of 5 and 11 bytes). So each hit pays for one miss, and the table goes when the
//!   misses are not paid ([`FREE_MISSES`]).

use pyo3::prelude::*;
use pyo3::types::PyString;

/// The fewest bytes of an input whose texts are looked up. Engine tuning: from 100 KB on, no shape of the benchmark corpus
/// takes more time with the reuse; at 66 KB one shape gains nothing, and at 20 KB it takes more. No value depends on it.
const LEAST_INPUT_BYTES: usize = 96 * 1024;

/// The shortest text that is looked up: Python itself keeps the empty text and each text of one Latin-1 letter.
const SHORTEST_TEXT_BYTES: usize = 2;

/// The longest text that is looked up: its letters and its length are one number of 8 bytes ([`key_of`]).
const LONGEST_TEXT_BYTES: usize = 7;

/// The places of the table, as a power of two: 256 places of 16 bytes are 4 KiB. Engine tuning: they find 52 to
/// 100 % of these texts in the benchmark corpus. 128 places find up to 7 % fewer, and 512 at most 6 % more. No value
/// depends on it.
const PLACES_LOG2: u32 = 8;

/// The misses that a decode may have before its first hit. Engine tuning: they cost at most 0.4 microseconds, and a
/// decode of [`LEAST_INPUT_BYTES`] takes some hundred. No value depends on it.
const FREE_MISSES: u32 = 64;

/// One place of the table.
struct Place {
    /// The text as [`key_of`] gives it. No text has the key 0, so an empty place matches none.
    key: u64,
    text: Option<Py<PyString>>,
}

/// The short texts of one decode.
#[derive(Default)]
pub(super) enum ShortTexts {
    /// Each text is a new object: the input is short, or its texts do not repeat.
    #[default]
    MakesEach,
    Reuses(Table),
}

pub(super) struct Table {
    places: Box<[Place]>,
    /// The misses that the hits so far have paid for, and the free ones. The table goes when it is 0.
    paid_misses: u32,
}

impl ShortTexts {
    /// The texts of a decode of `input_bytes` bytes.
    pub(super) fn for_input(input_bytes: usize) -> Self {
        if input_bytes < LEAST_INPUT_BYTES {
            return Self::MakesEach;
        }
        Self::Reuses(Table {
            places: (0..1_usize << PLACES_LOG2)
                .map(|_| Place { key: 0, text: None })
                .collect(),
            paid_misses: FREE_MISSES,
        })
    }

    /// The `str` of `text`: the one that this decode made before, when the table has it, else a new one.
    #[inline]
    pub(super) fn text(&mut self, py: Python<'_>, text: &str) -> Py<PyString> {
        let Self::Reuses(table) = self else {
            return PyString::new(py, text).unbind();
        };
        if !(SHORTEST_TEXT_BYTES..=LONGEST_TEXT_BYTES).contains(&text.len()) {
            return PyString::new(py, text).unbind();
        }
        let key = key_of(text.as_bytes());
        let place = &mut table.places[place_of(key)];
        if let (true, Some(made_before)) = (place.key == key, &place.text) {
            table.paid_misses = table.paid_misses.saturating_add(1);
            return made_before.clone_ref(py);
        }
        let made = PyString::new(py, text).unbind();
        table.paid_misses -= 1;
        if table.paid_misses == 0 {
            *self = Self::MakesEach;
        } else {
            place.key = key;
            place.text = Some(made.clone_ref(py));
        }
        made
    }
}

/// The letters of a text of [`SHORTEST_TEXT_BYTES`] to [`LONGEST_TEXT_BYTES`] bytes in the low 7 bytes, and its length in
/// the highest one. So two texts have one key only when they are the same text. It reads the first and the last bytes of
/// the text, which overlap in the middle, and needs no loop. Pure.
#[inline]
fn key_of(text: &[u8]) -> u64 {
    let len = text.len();
    let letters = match (text.first_chunk::<4>(), text.last_chunk::<4>()) {
        (Some(first), Some(last)) => {
            let first = u64::from(u32::from_le_bytes(*first));
            first | (u64::from(u32::from_le_bytes(*last)) << (8 * (len - 4)))
        }
        (_, _) => {
            let [first, second, last] = [text[0], text[1], text[len - 1]].map(u64::from);
            first | (second << 8) | (last << (8 * (len - 1)))
        }
    };
    letters | ((len as u64) << 56)
}

/// The place of `key` in the table: the highest bits of its product with the golden ratio, which every bit of the key
/// reaches. Pure.
#[inline]
fn place_of(key: u64) -> usize {
    const GOLDEN_RATIO: u64 = 0x9E37_79B9_7F4A_7C15;
    (key.wrapping_mul(GOLDEN_RATIO) >> (u64::BITS - PLACES_LOG2)) as usize
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reuses() -> ShortTexts {
        ShortTexts::for_input(LEAST_INPUT_BYTES)
    }

    /// The key is the letters with their length, as a copy into 8 bytes gives it, for each length.
    #[test]
    fn the_key_of_a_text_is_its_letters_and_its_length() {
        let letters: Vec<u8> = (1..=7).map(|byte| byte * 33).collect();
        for len in SHORTEST_TEXT_BYTES..=LONGEST_TEXT_BYTES {
            let mut copied = [0_u8; 8];
            copied[..len].copy_from_slice(&letters[..len]);
            copied[7] = len as u8;
            assert_eq!(
                key_of(&letters[..len]),
                u64::from_le_bytes(copied),
                "{len} bytes"
            );
        }
    }

    /// A text that ends with zero letters is not the shorter text.
    #[test]
    fn a_zero_letter_is_a_letter_of_the_key() {
        assert_ne!(key_of(b"ab"), key_of(b"ab\0"));
        assert_ne!(key_of(b"abcd"), key_of(b"abcd\0"));
    }

    #[test]
    fn a_repeated_short_text_is_one_object_and_no_other_text_is() {
        Python::initialize();
        Python::attach(|py| {
            let mut texts = reuses();
            for text in ["ab", "EUR", "OPEN", "shipped", "\u{9ad8}\u{8010}", "a\0"] {
                let first = texts.text(py, text);
                assert!(first.is(&texts.text(py, text)), "{text:?}");
                assert_eq!(first.bind(py).to_str().expect("UTF-8"), text);
            }
            let long = "delivery";
            assert!(!texts.text(py, long).is(&texts.text(py, long)));
        });
    }

    #[test]
    fn a_short_input_makes_each_text() {
        Python::initialize();
        Python::attach(|py| {
            let mut texts = ShortTexts::for_input(LEAST_INPUT_BYTES - 1);
            assert!(!texts.text(py, "EUR").is(&texts.text(py, "EUR")));
        });
    }

    /// Texts that do not repeat end the reuse after the free misses, and each hit pays for one miss more.
    #[test]
    fn the_reuse_stops_when_the_misses_are_not_paid() {
        Python::initialize();
        Python::attach(|py| {
            let mut texts = reuses();
            let _first = texts.text(py, "EUR");
            for _hit in 0..10 {
                let _again = texts.text(py, "EUR");
            }
            let misses_left = FREE_MISSES - 1 + 10;
            for miss in 1..misses_left {
                let _made = texts.text(py, &format!("n{miss}"));
            }
            assert!(matches!(texts, ShortTexts::Reuses(_)), "one miss is left");
            let _last = texts.text(py, "last");
            assert!(matches!(texts, ShortTexts::MakesEach));
            assert_eq!(
                texts.text(py, "EUR").bind(py).to_str().expect("UTF-8"),
                "EUR"
            );
        });
    }
}

//! Rust twin of the refusal matrix for the types of the Rust API.
//!
//! The Rust client accepts any `Serialize + DeserializeOwned` value as a wire type (`Value`). Its wire form is
//! `serde_json`: the write side of definition, send, graph binding and return is `serde_json::to_vec`, and the read
//! side of read and deploy is `serde_json::from_slice` (`bodies.rs`, `error_codec.rs`, `compile.rs`). The tests pin
//! that each common type round-trips through those functions and that a nearby invalid JSON text is refused.
//! Bytes, instant, plain date, plain time, decimal and uuid are not wire kinds of the Rust client: it has no base64
//! or text-format encoder for serde types, so their Python and TypeScript rows have no Rust row here.

use std::collections::BTreeMap;
use std::fmt::Debug;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    x: i64,
    name: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Color {
    Red,
    Green,
}

fn round_trip<T>(value: &T, json: &str)
where
    T: Serialize + DeserializeOwned + PartialEq + Debug,
{
    let written = serde_json::to_string(value).expect("the value encodes");
    assert_eq!(written, json);
    let read: T = serde_json::from_str(json).expect("the stored text reads back");
    assert_eq!(&read, value);
}

fn refuses<T>(json: &str)
where
    T: DeserializeOwned + Debug,
{
    assert!(
        serde_json::from_str::<T>(json).is_err(),
        "the stored text {json:?} was accepted"
    );
}

#[test]
fn every_supported_serde_kind_round_trips_through_its_wire_json() {
    round_trip(&(), "null");
    round_trip(&false, "false");
    round_trip(&0_i64, "0");
    round_trip(&9_007_199_254_740_991_i64, "9007199254740991");
    round_trip(&1.5_f64, "1.5");
    round_trip(&String::from("héllo 😀"), "\"héllo 😀\"");
    round_trip(&vec![1_i64, 2, 3], "[1,2,3]");
    round_trip(&BTreeMap::from([(String::from("a"), 1_i64)]), "{\"a\":1}");
    round_trip(&Some(7_i64), "7");
    round_trip(&None::<i64>, "null");
    round_trip(
        &Record {
            x: 1,
            name: String::from("a"),
        },
        "{\"x\":1,\"name\":\"a\"}",
    );
    round_trip(&Color::Red, "\"red\"");
}

#[test]
fn every_supported_serde_kind_refuses_a_nearby_invalid_stored_text() {
    refuses::<()>("0");
    refuses::<()>("\"\"");
    refuses::<bool>("0");
    refuses::<bool>("\"true\"");
    refuses::<i64>("1.5");
    refuses::<i64>("\"7\"");
    refuses::<i64>("9223372036854775808");
    refuses::<f64>("\"1.5\"");
    refuses::<f64>("true");
    refuses::<String>("7");
    refuses::<String>("false");
    refuses::<Vec<i64>>("\"x\"");
    refuses::<Vec<i64>>("[1,\"x\"]");
    refuses::<BTreeMap<String, i64>>("[1,2]");
    refuses::<BTreeMap<String, i64>>("{\"a\":\"x\"}");
    refuses::<Option<i64>>("1.5");
    refuses::<Option<i64>>("\"7\"");
    refuses::<Record>("{\"x\":1}");
    refuses::<Record>("{\"x\":1,\"name\":\"a\",\"extra\":2}");
    refuses::<Record>("5");
    refuses::<Color>("\"blue\"");
    refuses::<Color>("5");
}

#[test]
fn a_type_whose_serializer_refuses_fails_the_write() {
    struct RefusesToEncode;

    impl Serialize for RefusesToEncode {
        fn serialize<S: serde::Serializer>(&self, _serializer: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("the value cannot cross the wire"))
        }
    }

    assert!(serde_json::to_vec(&RefusesToEncode).is_err());
}

//! The packed layout: round trips, refusals, and the vector file that pins
//! the bytes of `perennial_feed_event(...)`.

use chrono::{DateTime, TimeZone, Utc};
use serde::Deserialize;
use uuid::Uuid;

use super::packed::{
    decode_group, encode_event, PackedDecodeError, PackedEncodeError, PackedEvent,
    FIXED_EVENT_BYTES,
};
use perennial_core_model::events::feed_codes::FeedEventKind;

fn at() -> DateTime<Utc> {
    Utc.timestamp_micros(1_796_000_000_123_456)
        .single()
        .expect("a time")
}

fn sample(kind: FeedEventKind) -> PackedEvent {
    PackedEvent {
        kind,
        subject: Some(Uuid::from_u128(0x0198_a1b2_c3d4_7e5f_8a6b_7c8d_9e0f_1a2b)),
        other: Some(Uuid::from_u128(0x0198_a1b2_c3d4_7e5f_8a6b_7c8d_9e0f_1a2c)),
        code: 3,
        detail: 2,
        number: 41,
        at: at(),
        data: vec![1, 2, 3],
        reason: Some("a reason".to_owned()),
    }
}

fn group_of(events: &[PackedEvent]) -> Vec<u8> {
    events
        .iter()
        .flat_map(|event| encode_event(event).expect("an event within the maxima"))
        .collect()
}

#[test]
fn every_kind_round_trips_through_their_packed_bytes_in_order() {
    let events: Vec<PackedEvent> = FeedEventKind::ALL
        .iter()
        .map(|kind| sample(*kind))
        .collect();
    let decoded = decode_group(&group_of(&events), 11).expect("a group of eleven events");
    assert_eq!(decoded, events);
    for kind in FeedEventKind::ALL {
        assert_eq!(FeedEventKind::from_db_code(kind.to_db_code()), Some(kind));
    }
    assert_eq!(FeedEventKind::from_db_code(0), None);
    assert_eq!(
        FeedEventKind::from_db_code(6),
        None,
        "the code 6 is retired"
    );
    assert_eq!(FeedEventKind::from_db_code(13), None);
}

#[test]
fn an_event_without_subject_other_data_or_reason_is_the_fixed_head_only() {
    let mut event = sample(FeedEventKind::ChildProcessIncident);
    event.subject = None;
    event.other = None;
    event.data = Vec::new();
    event.reason = None;
    let bytes = encode_event(&event).expect("encode");
    assert_eq!(bytes.len(), FIXED_EVENT_BYTES);
    assert_eq!(decode_group(&bytes, 1).expect("decode"), vec![event]);
}

#[test]
fn a_data_element_or_a_reason_over_1024_bytes_is_not_packed() {
    let mut event = sample(FeedEventKind::WorkflowRunEvent);
    event.data = vec![0; 1_025];
    assert_eq!(
        encode_event(&event),
        Err(PackedEncodeError::DataTooLong { length: 1_025 })
    );
    event.data = Vec::new();
    event.reason = Some("x".repeat(1_025));
    assert_eq!(
        encode_event(&event),
        Err(PackedEncodeError::ReasonTooLong { length: 1_025 })
    );
}

#[test]
fn a_group_that_does_not_decode_is_refused_whole_with_the_event_and_the_cause() {
    let good = group_of(&[sample(FeedEventKind::TaskRunSent)]);
    assert_eq!(
        decode_group(&good, 0),
        Err(PackedDecodeError::EventCountOutOfRange { event_count: 0 })
    );
    assert_eq!(
        decode_group(&good, 1_001),
        Err(PackedDecodeError::EventCountOutOfRange { event_count: 1_001 })
    );
    assert!(matches!(
        decode_group(&good[..good.len() - 1], 1),
        Err(PackedDecodeError::Truncated { event_index: 0, .. })
    ));
    assert!(matches!(
        decode_group(&good, 2),
        Err(PackedDecodeError::Truncated { event_index: 1, .. })
    ));
    let mut with_tail = good.clone();
    with_tail.push(0);
    assert_eq!(
        decode_group(&with_tail, 1),
        Err(PackedDecodeError::TrailingBytes {
            event_count: 1,
            extra: 1
        })
    );
    let mut unknown_kind = good.clone();
    unknown_kind[1] = 13;
    assert_eq!(
        decode_group(&unknown_kind, 1),
        Err(PackedDecodeError::UnknownKind {
            event_index: 0,
            code: 13
        })
    );
}

#[test]
fn a_length_field_over_its_maximum_or_a_reason_that_is_not_utf8_is_refused() {
    let mut event = sample(FeedEventKind::SignalReceived);
    event.data = Vec::new();
    event.reason = Some("ab".to_owned());
    let good = encode_event(&event).expect("encode");
    let data_length_at = 54;
    let mut long_data = good.clone();
    long_data[data_length_at] = 0x7f;
    assert!(matches!(
        decode_group(&long_data, 1),
        Err(PackedDecodeError::DataLengthInvalid { event_index: 0, .. })
    ));
    let mut negative = good.clone();
    negative[data_length_at] = 0xff;
    negative[data_length_at + 1] = 0xff;
    assert!(matches!(
        decode_group(&negative, 1),
        Err(PackedDecodeError::DataLengthInvalid { length: -1, .. })
    ));
    let reason_at = good.len() - 2;
    let mut bad_utf8 = good.clone();
    bad_utf8[reason_at] = 0xff;
    assert_eq!(
        decode_group(&bad_utf8, 1),
        Err(PackedDecodeError::ReasonNotUtf8 { event_index: 0 })
    );
}

#[test]
fn a_time_outside_the_readable_range_is_refused() {
    let mut bytes = encode_event(&sample(FeedEventKind::TaskRunSent)).expect("encode");
    bytes[46..54].copy_from_slice(&i64::MAX.to_be_bytes());
    assert!(matches!(
        decode_group(&bytes, 1),
        Err(PackedDecodeError::TimeOutOfRange { event_index: 0, .. })
    ));
}

#[derive(Deserialize)]
struct VectorFile {
    vectors: Vec<Vector>,
}

#[derive(Deserialize)]
struct Vector {
    name: String,
    kind: i16,
    subject: Option<Uuid>,
    other: Option<Uuid>,
    code: i16,
    detail: i16,
    number: i64,
    at: DateTime<Utc>,
    data_hex: String,
    reason: Option<String>,
    hex: String,
}

fn bytes_of(text: &str) -> Vec<u8> {
    (0..text.len() / 2)
        .map(|index| {
            u8::from_str_radix(&text[2 * index..2 * index + 2], 16)
                .unwrap_or_else(|error| panic!("hex byte of {text}: {error}"))
        })
        .collect()
}

fn vectors() -> Vec<Vector> {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("tests/fixtures/stored_forms_v57/feed_packed_v57.json");
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read the vector file {}: {error}", path.display()));
    serde_json::from_str::<VectorFile>(&text)
        .unwrap_or_else(|error| panic!("parse the vector file: {error}"))
        .vectors
}

fn event_of_vector(vector: &Vector) -> PackedEvent {
    PackedEvent {
        kind: FeedEventKind::from_db_code(vector.kind).expect("a kind of the vector"),
        subject: vector.subject,
        other: vector.other,
        code: vector.code,
        detail: vector.detail,
        number: vector.number,
        at: vector.at,
        data: bytes_of(&vector.data_hex),
        reason: vector.reason.clone(),
    }
}

#[test]
fn the_rust_encoder_and_decoder_agree_with_every_vector_of_the_file() {
    let vectors = vectors();
    assert_eq!(vectors.len(), 12);
    for vector in &vectors {
        let event = event_of_vector(vector);
        let bytes = encode_event(&event).unwrap_or_else(|error| panic!("{}: {error}", vector.name));
        assert_eq!(
            bytes,
            bytes_of(&vector.hex),
            "the encoded bytes of {}",
            vector.name
        );
        assert_eq!(
            decode_group(&bytes, 1).unwrap_or_else(|error| panic!("{}: {error}", vector.name)),
            vec![event],
            "the decode of {}",
            vector.name
        );
    }
}

#[tokio::test]
async fn the_bytes_of_the_sql_function_equal_every_vector_of_the_file() {
    let database = crate::test_support::installed_database().await;
    for vector in &vectors() {
        let data = bytes_of(&vector.data_hex);
        let row = database
            .client()
            .query_one(
                "SELECT perennial.perennial_feed_event($1::smallint, $2::uuid, $3::uuid, $4::smallint, \
                 $5::smallint, $6::bigint, $7::timestamptz, $8::bytea, $9::text)",
                &[
                    &vector.kind,
                    &vector.subject,
                    &vector.other,
                    &vector.code,
                    &vector.detail,
                    &vector.number,
                    &vector.at,
                    &data,
                    &vector.reason,
                ],
            )
            .await
            .unwrap_or_else(|error| panic!("{}: {error}", vector.name));
        let bytes: Vec<u8> = row.get(0);
        assert_eq!(
            bytes,
            bytes_of(&vector.hex),
            "the SQL bytes of {}",
            vector.name
        );
    }
}

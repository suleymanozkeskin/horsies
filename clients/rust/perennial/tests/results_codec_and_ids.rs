//! Offline unit tests for `#[derive(PerennialError)]`, `NoError`, ID `FromStr` /
//! `Display`, `std::error::Error` impls on wait & refusal errors, `AnyHeldCall`
//! and lost-call text parsing, and `ValueCodec`.

use std::error::Error;
use std::str::FromStr;
use std::time::Duration;

use perennial::{
    AnyHeldCall, Attempt, AttemptStop, CallName, ChangeToken, ChildProcessIncidentId, CodecContext,
    CodecFailure, Config, Database, Decoded, Definitions, Execution, FeedPosition, InvalidCall,
    NoError, PageCursor, PerennialError, QuarantineId, Queue, ReasonCode, Retention, Retry, Task,
    TaskRunId, TaskSpec, ValueCodec, WorkerId, WorkflowRunId,
    sets::{ParseInvalid, ParseLostInvalid},
};
use perennial_core::text_forms::TextFormKind;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
enum BillingErr {
    #[perennial(code = "CARD_DECLINED")]
    CardDeclined { reason: String },
    #[perennial(code = "RATE_LIMITED")]
    RateLimited(u64),
    #[perennial(code = "OFFLINE")]
    Offline,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ChargeIn {
    amount: i64,
}

const Q: Queue = Queue::new("billing", 5);

struct ChargeTask;
#[perennial::task]
impl Task for ChargeTask {
    const NAME: &'static str = "charge_task";
    type Input = ChargeIn;
    type Output = String;
    type Error = BillingErr;
    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
            .queue(Q)
            .retry(Retry::none())
            .retention(Retention::days(7))
    }
    async fn run(_attempt: Attempt, input: ChargeIn) -> Result<String, AttemptStop<BillingErr>> {
        Ok(format!("charged:{}", input.amount))
    }
}

#[test]
fn derive_perennial_error_codes_constants_and_serde_round_trip() {
    assert_eq!(
        BillingErr::CODES,
        &["CARD_DECLINED", "RATE_LIMITED", "OFFLINE"]
    );
    assert_eq!(BillingErr::CARD_DECLINED.text(), "CARD_DECLINED");
    assert_eq!(BillingErr::RATE_LIMITED.text(), "RATE_LIMITED");
    assert_eq!(BillingErr::OFFLINE.text(), "OFFLINE");

    let e1 = BillingErr::CardDeclined {
        reason: "expired".to_owned(),
    };
    let e2 = BillingErr::RateLimited(42);
    let e3 = BillingErr::Offline;
    assert_eq!(e1.code(), "CARD_DECLINED");
    assert_eq!(e2.code(), "RATE_LIMITED");
    assert_eq!(e3.code(), "OFFLINE");

    let encoded = serde_json::to_string(&e1).expect("serialize");
    let decoded: BillingErr = serde_json::from_str(&encoded).expect("deserialize");
    assert_eq!(decoded, e1);

    assert_eq!(NoError::CODES, &[] as &[&str]);
}

#[test]
fn id_types_round_trip_through_display_and_from_str() {
    let uuid = uuid::Uuid::from_u128(0x11111111_2222_4333_8444_555555555555);
    let raw_task = perennial_core::text_forms::TaskRunIdText(uuid)
        .to_text()
        .expect("format task run id");
    let raw_wf = perennial_core::text_forms::WorkflowRunIdText(uuid)
        .to_text()
        .expect("format workflow run id");

    let task_id = TaskRunId::from_str(&raw_task).expect("valid task run id");
    assert_eq!(task_id.to_string(), raw_task);

    let wf_id = WorkflowRunId::from_str(&raw_wf).expect("valid workflow run id");
    assert_eq!(wf_id.to_string(), raw_wf);

    // Passing a WorkflowRunId text to TaskRunId::from_str must refuse with TextOfAnotherKind
    let wrong_kind = TaskRunId::from_str(&raw_wf).expect_err("wrong kind must fail");
    assert_eq!(wrong_kind.code, ParseInvalid::TextOfAnotherKind);

    let bad_task = TaskRunId::from_str("not-a-valid-id").expect_err("invalid task id must fail");
    assert_eq!(bad_task.code, ParseInvalid::TextFormMalformed);

    let bad_wf = WorkflowRunId::from_str("").expect_err("empty workflow id must fail");
    assert_eq!(bad_wf.code, ParseInvalid::TextFormMalformed);
}

/// A text of `length` bytes with `kind`'s prefix and a 4-char base64url header
/// carrying `[version, kind_byte, 0]`, padded with `'A'`.
fn filled_with_version(kind: TextFormKind, version: u8, length: usize) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let kind_byte = kind.kind_byte();
    let n = (u32::from(version) << 16) | (u32::from(kind_byte) << 8);
    let header = [
        ALPHABET[((n >> 18) & 0x3f) as usize],
        ALPHABET[((n >> 12) & 0x3f) as usize],
        ALPHABET[((n >> 6) & 0x3f) as usize],
        ALPHABET[(n & 0x3f) as usize],
    ];
    let mut bytes = vec![b'A'; length];
    bytes[..3].copy_from_slice(kind.prefix().as_bytes());
    bytes[3..7].copy_from_slice(&header);
    String::from_utf8(bytes).expect("an ASCII text")
}

/// A text of `length` bytes with the prefix and known-version header of `kind`,
/// padded with `'A'`. It is no text that Perennial wrote.
fn filled(kind: TextFormKind, length: usize) -> String {
    filled_with_version(kind, kind.format_version(), length)
}

/// A text of `length` bytes with `kind`'s prefix and a newer envelope format
/// version (`format_version + 1`), padded with `'A'`.
fn filled_newer_version(kind: TextFormKind, length: usize) -> String {
    filled_with_version(kind, kind.format_version() + 1, length)
}

/// Why the id `Id` refuses `text`.
fn refusal_of_id<Id>(text: &str) -> InvalidCall<ParseInvalid>
where
    Id: FromStr<Err = InvalidCall<ParseInvalid>> + std::fmt::Debug,
{
    text.parse::<Id>().expect_err("the text is no id")
}

/// Fails unless `detail` gives the `size` of the refused text and the bound of its `kind`.
#[track_caller]
fn names_the_size(detail: &str, kind: TextFormKind, size: usize) {
    for bytes in [size, kind.max_bytes()] {
        assert!(detail.contains(&format!("{bytes} ")), "{kind:?}: {detail}");
    }
}

/// An id comes from outside, for example from a URL. A text above the bound of its kind is refused like every other text
/// that is no id.
#[test]
fn an_id_text_above_the_bound_of_its_kind_is_refused_as_malformed_with_its_size() {
    type RefusalOf = fn(&str) -> InvalidCall<ParseInvalid>;
    let ids: [(TextFormKind, RefusalOf); 8] = [
        (TextFormKind::TaskRunId, refusal_of_id::<TaskRunId>),
        (TextFormKind::WorkflowRunId, refusal_of_id::<WorkflowRunId>),
        (TextFormKind::QuarantineId, refusal_of_id::<QuarantineId>),
        (TextFormKind::WorkerId, refusal_of_id::<WorkerId>),
        (
            TextFormKind::ChildProcessIncidentId,
            refusal_of_id::<ChildProcessIncidentId>,
        ),
        (TextFormKind::FeedPosition, refusal_of_id::<FeedPosition>),
        (TextFormKind::ChangeToken, refusal_of_id::<ChangeToken>),
        (TextFormKind::PageCursor, refusal_of_id::<PageCursor>),
    ];
    for (kind, refusal_of) in ids {
        for size in [kind.max_bytes() + 1, 5_003] {
            let refused = refusal_of(&filled(kind, size));
            assert_eq!(refused.code, ParseInvalid::TextFormMalformed, "{kind:?}");
            names_the_size(&refused.detail, kind, size);
        }
        // A text of exactly the bound is read, and refused for what it holds.
        let refused = refusal_of(&filled(kind, kind.max_bytes()));
        assert_eq!(refused.code, ParseInvalid::TextFormMalformed, "{kind:?}");
        let detail = refused.detail;
        assert!(detail.starts_with("malformed "), "{kind:?}: {detail}");
    }
}

#[test]
fn a_document_with_an_id_text_above_its_bound_does_not_read() {
    let kind = TextFormKind::TaskRunId;
    let document = format!("\"{}\"", filled(kind, 5_003));
    let refused = serde_json::from_str::<TaskRunId>(&document).expect_err("the text is no id");
    names_the_size(&refused.to_string(), kind, 5_003);
}

#[test]
fn failure_and_refusal_types_implement_std_error() {
    fn assert_is_error<E: Error + Send + Sync + 'static>() {}

    assert_is_error::<perennial::WaitError<BillingErr, perennial::sets::TaskRunEndReason>>();
    assert_is_error::<perennial::WaitError<BillingErr, perennial::sets::DurableRunEndReason>>();
    assert_is_error::<perennial::InvalidConfig>();
    assert_is_error::<perennial::InvalidCall>();
    assert_is_error::<perennial::InvalidCall<ParseInvalid>>();
    assert_is_error::<perennial::sets::ReadReason>();

    // Verify `?` into Box<dyn Error> works ergonomically
    let err: Result<(), Box<dyn Error>> = (|| -> Result<(), Box<dyn Error>> {
        let _id: TaskRunId = "bad".parse()?;
        Ok(())
    })();
    assert!(err.is_err());
}

#[test]
fn held_call_and_lost_send_parse_refuse_corrupt_text() {
    let err = "not-valid-held-call"
        .parse::<AnyHeldCall>()
        .expect_err("corrupt text must fail");
    assert_eq!(
        err.code,
        perennial::sets::ParseHeldCallInvalid::TextFormMalformed
    );

    let err = ChargeTask::parse_lost_send("corrupt-lost-send")
        .expect_err("corrupt lost send text must fail");
    assert_eq!(err.code, ParseLostInvalid::TextFormMalformed);
}

#[test]
fn a_held_call_text_above_its_bound_is_refused_as_malformed_with_its_size() {
    let kind = TextFormKind::HeldCall;
    let size = kind.max_bytes() + 1;
    let refused = filled(kind, size)
        .parse::<AnyHeldCall>()
        .expect_err("the text is no held call");
    assert_eq!(
        refused.code,
        perennial::sets::ParseHeldCallInvalid::TextFormMalformed
    );
    names_the_size(&refused.detail, kind, size);
}

/// The bound of a lost call text is 344 MiB, and this test holds one text of that size.
#[test]
fn a_lost_call_text_above_its_bound_is_refused_as_malformed_with_its_size() {
    let kind = TextFormKind::OutcomeUnknown;
    let size = kind.max_bytes() + 1;
    let text = filled(kind, size);
    let refused = text
        .parse::<perennial::LostCall>()
        .expect_err("the text is no lost call");
    assert_eq!(refused.code, ParseInvalid::TextFormMalformed);
    names_the_size(&refused.detail, kind, size);
    let refused = ChargeTask::parse_lost_send(&text).expect_err("the text is no lost send");
    assert_eq!(refused.code, ParseLostInvalid::TextFormMalformed);
    names_the_size(&refused.detail, kind, size);
}

#[test]
fn a_newer_format_text_longer_than_current_cap_gives_text_from_newer_format() {
    type RefusalOf = fn(&str) -> InvalidCall<ParseInvalid>;
    let ids: [(TextFormKind, RefusalOf); 8] = [
        (TextFormKind::TaskRunId, refusal_of_id::<TaskRunId>),
        (TextFormKind::WorkflowRunId, refusal_of_id::<WorkflowRunId>),
        (TextFormKind::QuarantineId, refusal_of_id::<QuarantineId>),
        (TextFormKind::WorkerId, refusal_of_id::<WorkerId>),
        (
            TextFormKind::ChildProcessIncidentId,
            refusal_of_id::<ChildProcessIncidentId>,
        ),
        (TextFormKind::FeedPosition, refusal_of_id::<FeedPosition>),
        (TextFormKind::ChangeToken, refusal_of_id::<ChangeToken>),
        (TextFormKind::PageCursor, refusal_of_id::<PageCursor>),
    ];
    for (kind, refusal_of) in ids {
        let refused = refusal_of(&filled_newer_version(kind, kind.max_bytes() + 1_024));
        assert_eq!(refused.code, ParseInvalid::TextFromNewerFormat, "{kind:?}");
    }
    let held_refused = filled_newer_version(
        TextFormKind::HeldCall,
        TextFormKind::HeldCall.max_bytes() + 1_024,
    )
    .parse::<AnyHeldCall>()
    .expect_err("newer held call must fail");
    assert_eq!(
        held_refused.code,
        perennial::sets::ParseHeldCallInvalid::TextFromNewerFormat
    );
    let ou_text = filled_newer_version(
        TextFormKind::OutcomeUnknown,
        TextFormKind::OutcomeUnknown.max_bytes() + 1,
    );
    let ou_refused = ou_text
        .parse::<perennial::LostCall>()
        .expect_err("newer lost call must fail");
    assert_eq!(ou_refused.code, ParseInvalid::TextFromNewerFormat);
    let send_refused = ChargeTask::parse_lost_send(&ou_text).expect_err("newer lost send");
    assert_eq!(send_refused.code, ParseLostInvalid::TextFromNewerFormat);
}

#[test]
fn custom_value_codec_wires_into_client_config() {
    struct PrefixCodec;
    impl ValueCodec for PrefixCodec {
        fn encode(&self, data: &[u8], _context: &CodecContext) -> Result<Vec<u8>, CodecFailure> {
            let mut out = Vec::with_capacity(data.len() + 2);
            out.extend_from_slice(b"V1");
            out.extend_from_slice(data);
            Ok(out)
        }
        fn decode(&self, data: &[u8], _context: &CodecContext) -> Result<Decoded, CodecFailure> {
            match data.strip_prefix(b"V1") {
                Some(bytes) => Ok(Decoded::Bytes(bytes.to_owned())),
                None => Ok(Decoded::KeyDestroyed),
            }
        }
    }

    let cfg = Config::new(Database::new(
        "postgresql://postgres@127.0.0.1:55433/unused",
    ))
    .value_codec(PrefixCodec);
    let _client = perennial::Client::create(Definitions::new().task::<ChargeTask>(), cfg)
        .expect("client with custom ValueCodec should create");
}

#[test]
fn reason_code_text_and_call_name_debug_are_non_empty() {
    assert!(!format!("{:?}", CallName::Send).is_empty());
    assert!(!format!("{:?}", CallName::Start).is_empty());
    assert!(!ReasonCode::RunNotFound.to_string().is_empty());
    assert!(!ReasonCode::LostReply.to_string().is_empty());
}

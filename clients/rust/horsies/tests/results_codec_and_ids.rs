//! Offline unit tests for `#[derive(HorsiesError)]`, `NoError`, ID `FromStr` /
//! `Display`, `std::error::Error` impls on wait & refusal errors, `DeferredCall`
//! text round-trip, `OutcomeUnknown` parsing, and `ValueCodec`.

use std::error::Error;
use std::str::FromStr;
use std::time::Duration;

use horsies::{
    Attempt, CallName, ChangeWaitError, CodecContext, Config, Database, DeferredCall, Definitions,
    Execution, HorsiesError, InvalidCallCode, NoError, OutputWaitError, Queue, Refusal,
    RefusalCode, ReplyWaitError, Retention, Retry, StateWaitError, StepError, Task,
    TaskDefinitionSpec, TaskRunId, TaskWaitError, ValueCodec, WorkflowRunId, WorkflowWaitError,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, HorsiesError, Serialize, Deserialize)]
enum BillingErr {
    #[horsies(code = "CARD_DECLINED")]
    CardDeclined { reason: String },
    #[horsies(code = "RATE_LIMITED")]
    RateLimited(u64),
    #[horsies(code = "OFFLINE")]
    Offline,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ChargeIn {
    amount: i64,
}

const Q: Queue = Queue::new("billing", 5);

struct ChargeTask;
impl Task for ChargeTask {
    const NAME: &'static str = "charge_task";
    type Input = ChargeIn;
    type Output = String;
    type Error = BillingErr;
    fn spec() -> TaskDefinitionSpec<Self> {
        TaskDefinitionSpec::new(
            Execution::shared_async(Q, Duration::from_secs(2)),
            Duration::from_secs(30),
            Retry::none(),
            Retention::days(7),
        )
    }
    async fn run(_attempt: Attempt, input: ChargeIn) -> Result<String, BillingErr> {
        Ok(format!("charged:{}", input.amount))
    }
}

#[test]
fn derive_horsies_error_codes_constants_and_serde_round_trip() {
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
    let raw_task = horsies_core::text_forms::TaskRunIdText(uuid)
        .to_text()
        .expect("format task run id");
    let raw_wf = horsies_core::text_forms::WorkflowRunIdText(uuid)
        .to_text()
        .expect("format workflow run id");

    let task_id = TaskRunId::from_str(&raw_task).expect("valid task run id");
    assert_eq!(task_id.to_string(), raw_task);
    assert_eq!(task_id.to_text(), raw_task);

    let wf_id = WorkflowRunId::from_str(&raw_wf).expect("valid workflow run id");
    assert_eq!(wf_id.to_string(), raw_wf);
    assert_eq!(wf_id.to_text(), raw_wf);

    // Passing a WorkflowRunId text to TaskRunId::from_str must refuse with TextOfAnotherKind
    let wrong_kind = TaskRunId::from_str(&raw_wf).expect_err("wrong kind must fail");
    assert_eq!(wrong_kind.code, InvalidCallCode::TextOfAnotherKind);

    let bad_task = TaskRunId::from_str("not-a-valid-id").expect_err("invalid task id must fail");
    assert_eq!(bad_task.code, InvalidCallCode::TextFormMalformed);

    let bad_wf = WorkflowRunId::from_str("").expect_err("empty workflow id must fail");
    assert_eq!(bad_wf.code, InvalidCallCode::TextFormMalformed);
}

#[test]
fn wait_and_step_and_config_errors_implement_std_error() {
    fn assert_is_error<E: Error + Send + Sync + 'static>() {}

    assert_is_error::<TaskWaitError<BillingErr>>();
    assert_is_error::<WorkflowWaitError<BillingErr>>();
    assert_is_error::<StepError<BillingErr>>();
    assert_is_error::<StateWaitError>();
    assert_is_error::<OutputWaitError<horsies::TaskRunStateCode>>();
    assert_is_error::<ChangeWaitError<horsies::TaskRunStateCode, horsies::ReadRefusal>>();
    assert_is_error::<ReplyWaitError>();
    assert_is_error::<horsies::InvalidConfig>();
    assert_is_error::<horsies::InvalidCall>();
    assert_is_error::<horsies::ReadRefusal>();
    assert_is_error::<horsies::InfrastructureRefusal>();

    // Verify `?` into Box<dyn Error> works ergonomically
    let err: Result<(), Box<dyn Error>> = (|| -> Result<(), Box<dyn Error>> {
        let _id: TaskRunId = "bad".parse()?;
        Ok(())
    })();
    assert!(err.is_err());
}

#[test]
fn deferred_call_and_lost_send_parse_refuse_corrupt_text() {
    let err = DeferredCall::parse("not-valid-deferred-call").expect_err("corrupt text must fail");
    assert_eq!(
        err.code(),
        RefusalCode::InvalidCall(InvalidCallCode::TextFormMalformed)
    );
    assert_eq!(err.code, InvalidCallCode::TextFormMalformed);

    let err = ChargeTask::parse_lost_send("corrupt-lost-send")
        .expect_err("corrupt lost send text must fail");
    assert_eq!(
        err.code(),
        RefusalCode::InvalidCall(InvalidCallCode::TextFormMalformed)
    );
    assert_eq!(err.code, InvalidCallCode::TextFormMalformed);
}

#[test]
fn custom_value_codec_wires_into_client_config() {
    struct PrefixCodec;
    impl ValueCodec for PrefixCodec {
        fn encode(&self, data: &[u8], _context: &CodecContext) -> Vec<u8> {
            let mut out = Vec::with_capacity(data.len() + 2);
            out.extend_from_slice(b"V1");
            out.extend_from_slice(data);
            out
        }
        fn decode(&self, data: &[u8], _context: &CodecContext) -> Option<Vec<u8>> {
            data.strip_prefix(b"V1").map(ToOwned::to_owned)
        }
    }

    let cfg = Config::new(Database::new(
        "postgresql://postgres@127.0.0.1:55433/unused",
    ))
    .value_codec(PrefixCodec);
    let _client = horsies::Client::create(Definitions::new().task::<ChargeTask>(), cfg)
        .expect("client with custom ValueCodec should create");
}

#[test]
fn refusal_code_text_and_call_name_debug_are_non_empty() {
    assert!(!format!("{:?}", CallName::Send).is_empty());
    assert!(!format!("{:?}", CallName::Start).is_empty());
    assert!(
        !RefusalCode::InvalidCall(InvalidCallCode::TextFormMalformed)
            .as_text()
            .is_empty()
    );
    assert!(!RefusalCode::KeyConflict.as_text().is_empty());
}

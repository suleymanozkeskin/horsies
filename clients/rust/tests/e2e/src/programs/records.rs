//! Scenario DAT-01: customer records through every edge.
//!
//! `customer_import` (a graph) has two child durable nodes and a report task:
//! - `echo` runs the durable `echo_all`, which runs eleven task steps. Each step takes one value of a kind and returns
//!   a changed value of the same kind: an int, a float, a str, a bool, a list, a dict, a tuple, a frozenset, a record
//!   with defaults and a customer record (a struct with every scalar kind, an enum, nested structs, and fields with
//!   defaults), once with every field given and once with the defaulted fields left out.
//! - `reject` runs the durable `reject_flow`, whose step returns the declared error `DataRejected` with nested data;
//!   the durable returns it, and the graph node reads it.
//! - `report` is a task that takes the value of `echo` and the outcome of `reject`.
//!
//! `blob_relay` (a graph) passes a value of the registered limit minus 1 KiB from the caller through a child durable
//! to a step and back. `text_length` and `inflate_text` are the tasks that the caller sends directly to meet the
//! limit.

use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, NaiveDate, NaiveTime, TimeZone, Utc};
use perennial::{
    AllOf, Attempt, AttemptStop, Cluster, Definitions, DurableFunction, DurableFunctionSpec,
    DurableRunRef, Execution, Graph, GraphBuilder, GraphCall, GraphEnd, GraphRunRef, GraphSpec,
    NoError, NodeOutcome, NodeOutcomeValue, NodeValue, PerennialError, RunStop,
    SharedAsyncProcesses, SharedProcessSpec, StepError, StoredValueLimit, Task, TaskCall,
    TaskRunRef, TaskSpec, Worker, WorkflowContext, WorkflowPolicy,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use uuid::Uuid;

use crate::liveness::{
    BEAT_INTERVAL, CLAIM_LEASE, LIVENESS_MARGIN, MAX_DRAIN_TIME, SELF_STOP_AFTER,
    SHUTDOWN_WAIT_LIMIT, WAKE_UP_CRASH_LIMIT,
};
use crate::programs::common::{BODY_TIMEOUT, WORKFLOW_DEADLINE, apply, start_only};
use crate::selection::Mode;

pub const STORED_VALUE_LIMIT_BYTES: u64 = 64 * 1024;
pub const NEAR_LIMIT_MARGIN_BYTES: u64 = 1024;
pub const SEATS: u32 = 8;
pub const STEP_INCREMENT_CENTS: i64 = 10;
pub const STEP_GRACE: i64 = 3_600_000_000;
pub const STEP_AGE_YEARS: i64 = 1;
pub const STEP_JOINED_SHIFT_DAYS: i64 = 1;
pub const SEEN_TAG: &str = "seen";
pub const SEEN_NOTE: &str = "aged";
pub const REJECT_FIELD: &str = "balance";
pub const REJECT_LIMIT: &str = "1000.50";

fn seen_at() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 18, 9, 30, 0)
        .single()
        .expect("SEEN_AT")
}

fn checked_at() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 18, 11, 45, 30)
        .single()
        .expect("CHECKED_AT")
        + chrono::Duration::microseconds(123_456)
}

/// A decimal carried as its text (the JSON text form of the scenario's decimal values).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Decimal(pub String);

impl Decimal {
    pub fn new(text: &str) -> Decimal {
        Decimal(text.to_owned())
    }
}
impl Serialize for Decimal {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}
impl<'de> Deserialize<'de> for Decimal {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(Decimal)
    }
}

/// Add a number of cents to a decimal text; gives the text with the same 2-decimal shape when the fraction is non-zero.
pub fn add_cents(text: &str, cents: i64) -> Decimal {
    let (whole, fraction) = match text.split_once('.') {
        Some((whole, fraction)) => (whole, fraction),
        None => (text, ""),
    };
    let whole: i64 = whole.parse().expect("a decimal whole part");
    let mut scale = fraction.len().max(2);
    let mut fraction_value: i64 = if fraction.is_empty() {
        0
    } else {
        fraction.parse().expect("a decimal fraction")
    };
    while scale > 2 {
        fraction_value /= 10;
        scale -= 1;
    }
    let total = whole * 100 + fraction_value + cents;
    let sign = if total < 0 { "-" } else { "" };
    let total = total.abs();
    let result = if total % 100 == 0 && fraction.is_empty() {
        format!("{sign}{}", total / 100)
    } else {
        format!("{sign}{}.{:02}", total / 100, total % 100)
    };
    Decimal(result)
}

/// A length of time carried as whole microseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Micros(pub i64);

impl Serialize for Micros {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_i64(self.0)
    }
}
impl<'de> Deserialize<'de> for Micros {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        i64::deserialize(deserializer).map(Micros)
    }
}

/// A byte string carried as an array of byte values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bytes(pub Vec<u8>);

impl Serialize for Bytes {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for Bytes {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Vec::<u8>::deserialize(deserializer).map(Bytes)
    }
}

/// A tuple of scores carried as an array.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Scores(pub Vec<i64>);

impl Serialize for Scores {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for Scores {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Vec::<i64>::deserialize(deserializer).map(Scores)
    }
}

/// A frozenset of texts: an ordered set with no duplicate.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrozenSet(pub BTreeSet<String>);

impl Serialize for FrozenSet {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.0.serialize(serializer)
    }
}
impl<'de> Deserialize<'de> for FrozenSet {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        BTreeSet::<String>::deserialize(deserializer).map(FrozenSet)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Tier {
    Gold,
    Silver,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rank {
    Low,
    High,
}
impl Serialize for Rank {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_u8(match self {
            Rank::Low => 1,
            Rank::High => 2,
        })
    }
}
impl<'de> Deserialize<'de> for Rank {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match u8::deserialize(deserializer)? {
            1 => Ok(Rank::Low),
            2 => Ok(Rank::High),
            other => Err(serde::de::Error::custom(format!("no rank {other}"))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Channel {
    Phone,
    Mail,
}

fn default_postcode() -> String {
    "00000".to_owned()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Address {
    pub street: String,
    pub city: String,
    #[serde(default = "default_postcode")]
    pub postcode: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Contact {
    pub email: String,
    #[serde(default)]
    pub phone: Option<String>,
    #[serde(default)]
    pub verified: bool,
    #[serde(default)]
    pub labels: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Interaction {
    pub at: DateTime<Utc>,
    pub channel: Channel,
    #[serde(default)]
    pub note: String,
}

fn empty_string() -> String {
    String::new()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Customer {
    pub customer_id: Uuid,
    pub name: String,
    pub age: i64,
    pub balance: Decimal,
    pub credit: Credit,
    pub active: bool,
    pub tier: Tier,
    pub rank: Rank,
    pub joined: DateTime<Utc>,
    pub birthday: NaiveDate,
    pub call_window: NaiveTime,
    pub grace: Micros,
    pub avatar: Bytes,
    pub tags: Vec<String>,
    pub scores: Scores,
    pub labels: FrozenSet,
    pub attributes: BTreeMap<String, i64>,
    pub addresses: Vec<Address>,
    pub contact: Contact,
    pub history: Vec<Interaction>,
    #[serde(default)]
    pub nickname: Option<String>,
    #[serde(default = "empty_string")]
    pub notes: String,
    #[serde(default)]
    pub limit_override: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Credit(pub f64);

impl Serialize for Credit {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_f64(self.0)
    }
}
impl<'de> Deserialize<'de> for Credit {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        f64::deserialize(deserializer).map(Credit)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EchoIn {
    pub number: i64,
    pub ratio: f64,
    pub text: String,
    pub flag: bool,
    pub numbers: Vec<i64>,
    pub table: BTreeMap<String, i64>,
    pub pair: [i64; 3],
    pub unique: FrozenSet,
    pub contact: Contact,
    pub customer_full: Customer,
    pub customer_sparse: Customer,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EchoOut {
    pub number: i64,
    pub ratio: f64,
    pub text: String,
    pub flag: bool,
    pub numbers: Vec<i64>,
    pub table: BTreeMap<String, i64>,
    pub pair: [i64; 3],
    pub unique: FrozenSet,
    pub contact: Contact,
    pub customer_full: Customer,
    pub customer_sparse: Customer,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Violation {
    pub field: String,
    pub limit: Decimal,
    pub seen_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum DataRejected {
    #[perennial(code = "DATA_REJECTED")]
    Rejected {
        customer_id: Uuid,
        tier: Tier,
        violations: Vec<Violation>,
        context: BTreeMap<String, Vec<i64>>,
        contact: Contact,
        checked_at: DateTime<Utc>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, PerennialError, Serialize, Deserialize)]
pub enum UnexpectedOutcome {
    #[perennial(code = "UNEXPECTED_OUTCOME")]
    Seen { seen: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cleared {
    pub customer_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RejectIn {
    pub customer: Customer,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ImportIn {
    pub echo: EchoIn,
    pub reject: RejectIn,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReportIn {
    pub echoed: NodeValue<EchoOut>,
    pub rejection: NodeOutcomeValue<Cleared, DataRejected>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReportOut {
    pub echoed: EchoOut,
    pub rejection: DataRejected,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobIn {
    pub blob: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobOut {
    pub blob: String,
}

async fn begin(attempt: &Attempt, key: &str) {
    start_only("step", key, attempt).await;
    apply("step", key, attempt).await;
}

macro_rules! simple_step {
    ($struct:ident, name = $name:literal, input = $input:ty, output = $output:ty, key = $key:expr, body = $body:expr) => {
        pub struct $struct;
        #[perennial::task]
        impl Task for $struct {
            const NAME: &'static str = $name;
            type Input = $input;
            type Output = $output;
            type Error = NoError;

            fn spec() -> TaskSpec<Self> {
                TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
            }

            async fn run(attempt: Attempt, input: $input) -> Result<$output, AttemptStop<NoError>> {
                let key: String = ($key)(&input);
                begin(&attempt, &key).await;
                Ok(($body)(input))
            }
        }
    };
}

simple_step!(
    DoubleInt,
    name = "dat01_double_int",
    input = i64,
    output = i64,
    key = |_: &i64| "double_int".to_owned(),
    body = |value: i64| value * 2
);
simple_step!(
    HalveFloat,
    name = "dat01_halve_float",
    input = f64,
    output = f64,
    key = |_: &f64| "halve_float".to_owned(),
    body = |value: f64| value / 2.0
);
simple_step!(
    ExclaimText,
    name = "dat01_exclaim_text",
    input = String,
    output = String,
    key = |_: &String| "exclaim_text".to_owned(),
    body = |value: String| format!("{value}!")
);
simple_step!(
    NegateFlag,
    name = "dat01_negate_flag",
    input = bool,
    output = bool,
    key = |_: &bool| "negate_flag".to_owned(),
    body = |value: bool| !value
);
simple_step!(
    ReverseNumbers,
    name = "dat01_reverse_numbers",
    input = Vec<i64>,
    output = Vec<i64>,
    key = |_: &Vec<i64>| "reverse_numbers".to_owned(),
    body = |mut value: Vec<i64>| {
        value.reverse();
        value
    }
);
simple_step!(
    BumpTable,
    name = "dat01_bump_table",
    input = BTreeMap<String, i64>,
    output = BTreeMap<String, i64>,
    key = |_: &BTreeMap<String, i64>| "bump_table".to_owned(),
    body = |value: BTreeMap<String, i64>| value
        .into_iter()
        .map(|(key, count)| (key, count + 1))
        .collect()
);
simple_step!(
    SortPair,
    name = "dat01_sort_pair",
    input = [i64; 3],
    output = [i64; 3],
    key = |_: &[i64; 3]| "sort_pair".to_owned(),
    body = |value: [i64; 3]| {
        let mut sorted = value;
        sorted.sort_unstable();
        sorted
    }
);
simple_step!(
    UpperUnique,
    name = "dat01_upper_unique",
    input = FrozenSet,
    output = FrozenSet,
    key = |_: &FrozenSet| "upper_unique".to_owned(),
    body = |value: FrozenSet| FrozenSet(
        value
            .0
            .into_iter()
            .map(|item| item.to_uppercase())
            .collect()
    )
);
simple_step!(
    VerifyContact,
    name = "dat01_verify_contact",
    input = Contact,
    output = Contact,
    key = |_: &Contact| "verify_contact".to_owned(),
    body = |mut value: Contact| {
        value.verified = true;
        value.labels.push(SEEN_TAG.to_owned());
        value
    }
);
simple_step!(
    AgeCustomer,
    name = "dat01_age_customer",
    input = Customer,
    output = Customer,
    key = |value: &Customer| format!("age_customer:{}", value.customer_id),
    body = |mut value: Customer| {
        value.age += STEP_AGE_YEARS;
        value.balance = add_cents(&value.balance.0, STEP_INCREMENT_CENTS);
        value.joined += chrono::Duration::days(STEP_JOINED_SHIFT_DAYS);
        value.grace = Micros(value.grace.0 + STEP_GRACE);
        value.tags.push(SEEN_TAG.to_owned());
        value.history.push(Interaction {
            at: seen_at(),
            channel: Channel::Mail,
            note: String::new(),
        });
        value.notes.push_str(SEEN_NOTE);
        value
    }
);
simple_step!(
    RelayBlob,
    name = "dat01_relay_blob",
    input = BlobIn,
    output = BlobOut,
    key = |_: &BlobIn| "relay_blob".to_owned(),
    body = |value: BlobIn| BlobOut { blob: value.blob }
);
simple_step!(
    TextLength,
    name = "dat01_text_length",
    input = String,
    output = i64,
    key = |value: &String| format!("text_length:{}", value.chars().count()),
    body = |value: String| value.chars().count() as i64
);
simple_step!(
    InflateText,
    name = "dat01_inflate_text",
    input = i64,
    output = String,
    key = |value: &i64| format!("inflate_text:{value}"),
    body = |value: i64| "a".repeat(value as usize)
);

pub struct RejectCustomer;
#[perennial::task]
impl Task for RejectCustomer {
    const NAME: &'static str = "dat01_reject_customer";
    type Input = Customer;
    type Output = Cleared;
    type Error = DataRejected;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(attempt: Attempt, value: Customer) -> Result<Cleared, AttemptStop<DataRejected>> {
        begin(&attempt, "reject_customer").await;
        let mut context = BTreeMap::new();
        let _previous = context.insert("scores".to_owned(), value.scores.0.clone());
        let _previous = context.insert("empty".to_owned(), Vec::new());
        Err(DataRejected::Rejected {
            customer_id: value.customer_id,
            tier: value.tier,
            violations: vec![
                Violation {
                    field: REJECT_FIELD.to_owned(),
                    limit: Decimal::new(REJECT_LIMIT),
                    seen_at: checked_at(),
                },
                Violation {
                    field: "age".to_owned(),
                    limit: Decimal::new(&value.age.to_string()),
                    seen_at: checked_at(),
                },
            ],
            context,
            contact: value.contact,
            checked_at: checked_at(),
        }
        .into())
    }
}

pub struct Report;
#[perennial::task]
impl Task for Report {
    const NAME: &'static str = "dat01_report";
    type Input = ReportIn;
    type Output = ReportOut;
    type Error = UnexpectedOutcome;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, BODY_TIMEOUT)
    }

    async fn run(
        attempt: Attempt,
        value: ReportIn,
    ) -> Result<ReportOut, AttemptStop<UnexpectedOutcome>> {
        begin(&attempt, "report").await;
        match value.rejection.into_inner() {
            NodeOutcome::Failed(rejected) => Ok(ReportOut {
                echoed: value.echoed.into_inner(),
                rejection: rejected,
            }),
            NodeOutcome::Completed(_) => Err(UnexpectedOutcome::Seen {
                seen: "Cleared".to_owned(),
            }
            .into()),
            NodeOutcome::NotCompleted(_) => Err(UnexpectedOutcome::Seen {
                seen: "NotCompleted".to_owned(),
            }
            .into()),
            NodeOutcome::NodeNotEnded(_) => Err(UnexpectedOutcome::Seen {
                seen: "NodeNotEnded".to_owned(),
            }
            .into()),
        }
    }
}

pub struct EchoAll;
#[perennial::workflow]
impl DurableFunction for EchoAll {
    const NAME: &'static str = "dat01_echo_all";
    const VERSION: u16 = 1;
    type Input = EchoIn;
    type Output = EchoOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: EchoIn) -> Result<EchoOut, RunStop<NoError>> {
        let number = ctx.run_step(DoubleInt::step_call(value.number)).await?;
        let ratio = ctx.run_step(HalveFloat::step_call(value.ratio)).await?;
        let text = ctx.run_step(ExclaimText::step_call(value.text)).await?;
        let flag = ctx.run_step(NegateFlag::step_call(value.flag)).await?;
        let numbers = ctx
            .run_step(ReverseNumbers::step_call(value.numbers))
            .await?;
        let table = ctx.run_step(BumpTable::step_call(value.table)).await?;
        let pair = ctx.run_step(SortPair::step_call(value.pair)).await?;
        let unique = ctx.run_step(UpperUnique::step_call(value.unique)).await?;
        let contact = ctx
            .run_step(VerifyContact::step_call(value.contact))
            .await?;
        let customer_full = ctx
            .run_step(AgeCustomer::step_call(value.customer_full))
            .await?;
        let customer_sparse = ctx
            .run_step(AgeCustomer::step_call(value.customer_sparse))
            .await?;
        Ok(EchoOut {
            number,
            ratio,
            text,
            flag,
            numbers,
            table,
            pair,
            unique,
            contact,
            customer_full,
            customer_sparse,
        })
    }
}

pub struct RejectFlow;
#[perennial::workflow]
impl DurableFunction for RejectFlow {
    const NAME: &'static str = "dat01_reject_flow";
    const VERSION: u16 = 1;
    type Input = RejectIn;
    type Output = Cleared;
    type Error = DataRejected;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: RejectIn) -> Result<Cleared, RunStop<DataRejected>> {
        match ctx
            .run_step(RejectCustomer::step_call(value.customer))
            .await
        {
            Ok(cleared) => Ok(cleared),
            Err(StepError::Failed(rejected)) => Err(RunStop::Failed(rejected)),
            Err(StepError::NotCompleted(failure)) => Err(failure.into()),
        }
    }
}

pub struct BlobSession;
#[perennial::workflow]
impl DurableFunction for BlobSession {
    const NAME: &'static str = "dat01_blob_session";
    const VERSION: u16 = 1;
    type Input = BlobIn;
    type Output = BlobOut;
    type Error = NoError;

    fn spec() -> DurableFunctionSpec<Self> {
        DurableFunctionSpec::new(Execution::Shared, WORKFLOW_DEADLINE)
    }

    async fn run(ctx: WorkflowContext, value: BlobIn) -> Result<BlobOut, RunStop<NoError>> {
        match ctx.run_step(RelayBlob::step_call(value)).await {
            Ok(out) => Ok(out),
            Err(failure) => Err(failure.into()),
        }
    }
}

pub fn check_import_input() -> ImportIn {
    let customer = Customer {
        customer_id: Uuid::from_u128(1),
        name: "check".to_owned(),
        age: 1,
        balance: Decimal::new("1"),
        credit: Credit(1.0),
        active: true,
        tier: Tier::Gold,
        rank: Rank::Low,
        joined: seen_at(),
        birthday: NaiveDate::from_ymd_opt(2000, 1, 1).expect("a date"),
        call_window: NaiveTime::from_hms_opt(9, 0, 0).expect("a time"),
        grace: Micros(0),
        avatar: Bytes(Vec::new()),
        tags: Vec::new(),
        scores: Scores(Vec::new()),
        labels: FrozenSet(BTreeSet::new()),
        attributes: BTreeMap::new(),
        addresses: Vec::new(),
        contact: Contact {
            email: "c@example.test".to_owned(),
            phone: None,
            verified: false,
            labels: Vec::new(),
        },
        history: Vec::new(),
        nickname: None,
        notes: String::new(),
        limit_override: None,
    };
    let echo = EchoIn {
        number: 1,
        ratio: 1.0,
        text: "check".to_owned(),
        flag: true,
        numbers: Vec::new(),
        table: BTreeMap::new(),
        pair: [0, 0, 0],
        unique: FrozenSet(BTreeSet::new()),
        contact: Contact {
            email: "c@example.test".to_owned(),
            phone: None,
            verified: false,
            labels: Vec::new(),
        },
        customer_full: customer.clone(),
        customer_sparse: customer.clone(),
    };
    ImportIn {
        echo,
        reject: RejectIn { customer },
    }
}

pub struct CustomerImport;
#[perennial::workflow]
impl Graph for CustomerImport {
    const NAME: &'static str = "dat01_customer_import";
    const VERSION: u16 = 1;
    type Input = ImportIn;
    type Output = ReportOut;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(Execution::Shared, WORKFLOW_DEADLINE, check_import_input())
    }

    fn build(g: &mut GraphBuilder, value: ImportIn) -> GraphEnd<ReportOut> {
        let echo = g.child("echo", EchoAll::child_call(value.echo));
        let reject = g.child("reject", RejectFlow::child_call(value.reject));
        let report = g.task_after(
            "report",
            Report::node_call(ReportIn {
                echoed: echo.value(),
                rejection: reject.outcome(),
            }),
            AllOf::new().completed(&echo).ended(&reject),
        );
        g.end(&report, AllOf::new().completed(&report))
    }
}

pub struct BlobRelay;
#[perennial::workflow]
impl Graph for BlobRelay {
    const NAME: &'static str = "dat01_blob_relay";
    const VERSION: u16 = 1;
    type Input = BlobIn;
    type Output = BlobOut;

    fn spec() -> GraphSpec<Self> {
        GraphSpec::new(
            Execution::Shared,
            WORKFLOW_DEADLINE,
            BlobIn {
                blob: "check".to_owned(),
            },
        )
    }

    fn build(g: &mut GraphBuilder, value: BlobIn) -> GraphEnd<BlobOut> {
        let relay = g.child("relay", BlobSession::child_call(value));
        g.end(&relay, AllOf::new().completed(&relay))
    }
}

pub fn definitions(mode: Mode) -> Definitions {
    match mode {
        Mode::SharedAsync => Definitions::new()
            .task::<DoubleInt>()
            .task::<HalveFloat>()
            .task::<ExclaimText>()
            .task::<NegateFlag>()
            .task::<ReverseNumbers>()
            .task::<BumpTable>()
            .task::<SortPair>()
            .task::<UpperUnique>()
            .task::<VerifyContact>()
            .task::<AgeCustomer>()
            .task::<RejectCustomer>()
            .task::<Report>()
            .task::<RelayBlob>()
            .task::<TextLength>()
            .task::<InflateText>()
            .durable_function::<EchoAll>()
            .durable_function::<RejectFlow>()
            .durable_function::<BlobSession>()
            .graph::<CustomerImport>()
            .cluster(
                Cluster::new()
                    .stored_value_limit(StoredValueLimit::AtMostBytes(STORED_VALUE_LIMIT_BYTES)),
            )
            .graph::<BlobRelay>(),
        Mode::Isolated | Mode::SharedThread => panic!("DAT-01 runs on shared_async"),
    }
}

pub fn worker(mode: Mode) -> Worker {
    match mode {
        Mode::SharedAsync => Worker::new("dat01-shared-async")
            .shared_async(SharedAsyncProcesses::new(SharedProcessSpec {
                count: 1,
                seats_per_process: SEATS,
                max_drain_time: MAX_DRAIN_TIME,
            }))
            .workflows(WorkflowPolicy::new(WAKE_UP_CRASH_LIMIT))
            .claim_lease(CLAIM_LEASE)
            .beat_interval(BEAT_INTERVAL)
            .self_stop_after(SELF_STOP_AFTER)
            .liveness_margin(LIVENESS_MARGIN)
            .shutdown_wait_limit(SHUTDOWN_WAIT_LIMIT),
        Mode::Isolated | Mode::SharedThread => panic!("DAT-01 runs on shared_async"),
    }
}

pub fn customer_import_call(mode: Mode, input: ImportIn) -> GraphCall<ImportIn, ReportOut> {
    match mode {
        Mode::SharedAsync => CustomerImport::call(input),
        Mode::Isolated | Mode::SharedThread => panic!("DAT-01 runs on shared_async"),
    }
}

pub fn blob_relay_call(mode: Mode, input: BlobIn) -> GraphCall<BlobIn, BlobOut> {
    match mode {
        Mode::SharedAsync => BlobRelay::call(input),
        Mode::Isolated | Mode::SharedThread => panic!("DAT-01 runs on shared_async"),
    }
}

pub fn text_length_call(mode: Mode, input: String) -> TaskCall<String, i64, NoError> {
    match mode {
        Mode::SharedAsync => TextLength::call(input),
        Mode::Isolated | Mode::SharedThread => panic!("DAT-01 runs on shared_async"),
    }
}

pub fn inflate_text_call(mode: Mode, input: i64) -> TaskCall<i64, String, NoError> {
    match mode {
        Mode::SharedAsync => InflateText::call(input),
        Mode::Isolated | Mode::SharedThread => panic!("DAT-01 runs on shared_async"),
    }
}

pub type CustomerImportRef = GraphRunRef<ImportIn, ReportOut>;
pub type BlobRelayRef = GraphRunRef<BlobIn, BlobOut>;
pub type EchoAllRef = DurableRunRef<EchoIn, EchoOut, NoError>;
pub type RejectFlowRef = DurableRunRef<RejectIn, Cleared, DataRejected>;
pub type BlobSessionRef = DurableRunRef<BlobIn, BlobOut, NoError>;
pub type RejectCustomerRef = TaskRunRef<Customer, Cleared, DataRejected>;
pub type TextLengthRef = TaskRunRef<String, i64, NoError>;
pub type InflateTextRef = TaskRunRef<i64, String, NoError>;

pub fn customer_import_ref(id: perennial::WorkflowRunId) -> CustomerImportRef {
    CustomerImport::ref_of(id)
}

pub fn blob_relay_ref(id: perennial::WorkflowRunId) -> BlobRelayRef {
    BlobRelay::ref_of(id)
}

pub fn echo_all_ref(id: perennial::WorkflowRunId) -> EchoAllRef {
    EchoAll::ref_of(id)
}

pub fn reject_flow_ref(id: perennial::WorkflowRunId) -> RejectFlowRef {
    RejectFlow::ref_of(id)
}

pub fn blob_session_ref(id: perennial::WorkflowRunId) -> BlobSessionRef {
    BlobSession::ref_of(id)
}

pub fn reject_customer_ref(id: perennial::TaskRunId) -> RejectCustomerRef {
    RejectCustomer::ref_of(id)
}

pub fn text_length_ref(id: perennial::TaskRunId) -> TextLengthRef {
    TextLength::ref_of(id)
}

pub fn inflate_text_ref(id: perennial::TaskRunId) -> InflateTextRef {
    InflateText::ref_of(id)
}

pub fn echo_all_definition() -> perennial::DefinitionRef<EchoAllRef> {
    EchoAll::definition()
}

pub fn reject_flow_definition() -> perennial::DefinitionRef<RejectFlowRef> {
    RejectFlow::definition()
}

pub fn reject_customer_definition() -> perennial::DefinitionRef<RejectCustomerRef> {
    RejectCustomer::definition()
}

pub fn blob_relay_definition() -> perennial::DefinitionRef<BlobRelayRef> {
    BlobRelay::definition()
}

pub fn customer_import_definition() -> perennial::DefinitionRef<CustomerImportRef> {
    CustomerImport::definition()
}

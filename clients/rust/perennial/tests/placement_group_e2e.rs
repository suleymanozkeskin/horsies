//! The placement group of a run id through the public calls of the Rust client: a keyed send makes its run in the
//! group of its key. The group is bits 50 to 61 of an id. The key digests and their groups are fixed values, computed
//! outside the crates (SHA-256 with Python's `hashlib`, over the framing of the key digest of the core).

use std::time::Duration;

use perennial::{
    Attempt, AttemptStop, Definitions, Execution, KeyedSendOutcome, NoError, Once, Task, TaskSpec,
    TestRuntime, TestSettings, sets::TestRuntimeReason,
};
use perennial_test_support::database::TestDatabase;
use uuid::Uuid;

/// The key, the digest of (`placement_charge`, key), and its group.
const KEYS: [(&str, &str, u16); 2] = [
    ("inv-42", "e3513c0e-d6ec-a763-2f3b-b95b96dfd13a", 3_022),
    (
        "k\u{e9}y-\u{fc}",
        "58cc1251-ead7-5991-670b-edeafd88ff7e",
        2_498,
    ),
];

struct Charge;

#[perennial::task]
impl Task for Charge {
    const NAME: &'static str = "placement_charge";
    type Input = i64;
    type Output = i64;
    type Error = NoError;

    fn spec() -> TaskSpec<Self> {
        TaskSpec::new(Execution::Shared, Duration::from_secs(30))
    }

    async fn run(_attempt: Attempt, input: i64) -> Result<i64, AttemptStop<NoError>> {
        Ok(input)
    }
}

fn group_of(id: Uuid) -> u16 {
    u16::try_from((id.as_u128() >> 50) & 0xFFF).expect("12 bits")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_keyed_send_makes_its_run_in_the_group_of_its_key() {
    let database = TestDatabase::create().await;
    let scope: Result<(), TestRuntimeReason> = TestRuntime::run(
        Definitions::new().task::<Charge>(),
        TestSettings::new(database.url().to_owned()),
        async |rt| {
            let sql = database.connect().await;
            for (key, digest, group) in KEYS {
                match rt
                    .app()
                    .send_keyed(Charge::call(1), Once::forever(key))
                    .await
                {
                    KeyedSendOutcome::Sent(_) => {}
                    other => panic!("the send of key {key}: {other:?}"),
                }
                let digest = Uuid::parse_str(digest).expect("a digest");
                assert_eq!(group_of(digest), group, "the digest of key {key}");
                let row = sql
                    .query_one(
                        "SELECT subject_id FROM perennial.perennial_idempotency_keys \
                         WHERE key_digest = $1",
                        &[&digest],
                    )
                    .await
                    .expect("the key row");
                let run: Uuid = row.get("subject_id");
                assert_eq!(group_of(run), group, "the run of key {key}");
            }
            Ok(())
        },
    )
    .await;
    scope.expect("scope");
}

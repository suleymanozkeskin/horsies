//! Tests of the operator reset of a restored copy.

#![deny(
    clippy::too_many_lines,
    clippy::too_many_arguments,
    clippy::wildcard_enum_match_arm,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason,
    clippy::unused_result_ok
)]

use uuid::Uuid;

use super::*;
use perennial_core_model::core::client_family::ClientFamily;
use perennial_core_model::core::PostgresConfig;
use perennial_core_store::broker::installation::{read_installation_on, RecordedInstallation};
use perennial_core_store::broker::pools::core_pool_for_test_url;

fn inputs(url: &str) -> ConnectInputs {
    ConnectInputs::parse_config(
        PostgresConfig::from_database_url(url),
        PoolProfile::Producer,
    )
    .expect("the test database settings pass")
}

async fn stored(url: &str) -> InstallationId {
    let pool = core_pool_for_test_url(url);
    let read = read_installation_on(&pool).await.expect("the id reads");
    let RecordedInstallation::Recorded(id) = read else {
        panic!("expected a recorded installation, met {read:?}")
    };
    id
}

#[tokio::test]
async fn a_reset_with_the_stored_id_writes_a_new_id_and_a_second_reset_with_the_old_id_is_refused()
{
    let url = perennial_core_store::test_support::migrated_database_url().await;
    let before = stored(&url).await;
    let answer = reset_installation(&inputs(&url), before, ClientFamily::Rust)
        .await
        .expect("the reset answers");
    let InstallationReset::Reset { previous, current } = answer else {
        panic!("expected Reset, met {answer:?}")
    };
    assert_eq!(previous, before);
    assert_ne!(current, before);
    assert_eq!(stored(&url).await, current);
    let again = reset_installation(&inputs(&url), before, ClientFamily::Rust)
        .await
        .expect("the reset answers");
    assert_eq!(again, InstallationReset::CurrentDiffers { stored: current });
    assert_eq!(stored(&url).await, current);
}

#[tokio::test]
async fn a_reset_with_a_wrong_current_id_changes_nothing_and_names_the_stored_id() {
    let url = perennial_core_store::test_support::migrated_database_url().await;
    let before = stored(&url).await;
    let wrong =
        InstallationId::from_uuid(Uuid::from_u128(0x0194_0000_0000_7000_8000_0000_0000_0001));
    let answer = reset_installation(&inputs(&url), wrong, ClientFamily::Rust)
        .await
        .expect("the reset answers");
    assert_eq!(answer, InstallationReset::CurrentDiffers { stored: before });
    assert_eq!(stored(&url).await, before);
}

#[tokio::test]
async fn a_reset_of_a_database_with_no_installation_row_answers_not_recorded() {
    let url = perennial_core_store::test_support::migrated_database_url().await;
    let client = perennial_core_store::test_support::connect(&url).await;
    client
        .execute("DELETE FROM perennial.perennial_installation", &[])
        .await
        .expect("delete the row");
    let answer = reset_installation(
        &inputs(&url),
        InstallationId::from_uuid(Uuid::nil()),
        ClientFamily::Rust,
    )
    .await
    .expect("the reset answers");
    assert_eq!(answer, InstallationReset::NotRecorded);
}

#[tokio::test]
async fn a_reset_of_a_database_that_cannot_be_reached_has_no_answer_and_wrote_nothing() {
    let unreachable = inputs("postgresql://postgres@127.0.0.1:1/perennial_p4_c2c_unreachable");
    let error = reset_installation(
        &unreachable,
        InstallationId::from_uuid(Uuid::nil()),
        ClientFamily::Rust,
    )
    .await
    .expect_err("the server is not there");
    assert!(
        matches!(error, ResetInstallationError::FamilyAdmission(_)),
        "{error:?}"
    );
    assert_eq!(error.code(), None);
    assert_eq!(error.state_after(), ResetAfterFailure::NothingChanged);
}

#[tokio::test]
async fn a_reset_from_another_client_family_is_refused_with_its_code_and_changes_nothing() {
    let url = perennial_core_store::test_support::migrated_database_url().await;
    let before = stored(&url).await;
    let client = perennial_core_store::test_support::connect(&url).await;
    client
        .execute(
            "UPDATE perennial.perennial_client_family SET family = 'PYTHON'",
            &[],
        )
        .await
        .expect("record the Python family");
    let error = reset_installation(&inputs(&url), before, ClientFamily::Rust)
        .await
        .expect_err("a Rust handle cannot reset a Python database");
    assert!(
        matches!(error, ResetInstallationError::FamilyAdmission(_)),
        "{error:?}"
    );
    assert_eq!(error.code(), Some("DATABASE_OF_OTHER_CLIENT_FAMILY"));
    assert_eq!(error.state_after(), ResetAfterFailure::NothingChanged);
    assert_eq!(stored(&url).await, before);
    let answer = reset_installation(&inputs(&url), before, ClientFamily::Python)
        .await
        .expect("the Python handle resets its own database");
    assert!(matches!(answer, InstallationReset::Reset { previous, .. } if previous == before));
    assert_ne!(stored(&url).await, before);
}

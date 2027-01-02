//! The decoder of the row that an end function returns.

use perennial_core_model::core::lifecycle::attempt::AttemptEndOutcome;

/// A row that the end function returns is decoded by column name: a row
/// of the right shape decodes; a row that misses a column, holds a
/// status outside the five, or holds a retry that is half stated is
/// refused with its cause.
#[tokio::test]
async fn a_row_of_the_wrong_shape_is_refused_by_the_end_decoder() {
    let database = crate::test_support::TestDatabase::create_empty().await;
    let row = |select: &'static str| {
        let client = database.client();
        async move { client.query_one(select, &[]).await.expect("the row") }
    };
    let complete = "SELECT 'APPLIED'::text AS write_status, now() AS ended_at, \
                    NULL::smallint AS next_attempt, NULL::timestamptz AS retry_due_at";

    assert!(matches!(
        crate::broker::terminalization::attempt_end_of_row(&row(complete).await),
        Ok(AttemptEndOutcome::Applied {
            next_attempt: None,
            ..
        })
    ));
    for (case, select, cause) in [
        (
            "a missing column",
            "SELECT 'APPLIED'::text AS write_status, now() AS ended_at, \
             NULL::smallint AS next_attempt",
            "column retry_due_at",
        ),
        (
            "a status outside the five",
            "SELECT 'KEPT'::text AS write_status, now() AS ended_at, \
             NULL::smallint AS next_attempt, NULL::timestamptz AS retry_due_at",
            "unknown write_status",
        ),
        (
            "a retry half stated",
            "SELECT 'APPLIED'::text AS write_status, now() AS ended_at, \
             2::smallint AS next_attempt, NULL::timestamptz AS retry_due_at",
            "populated together",
        ),
    ] {
        let refused = crate::broker::terminalization::attempt_end_of_row(&row(select).await)
            .expect_err("the decoder refuses the row");
        assert!(refused.0.contains(cause), "{case}: {}", refused.0);
    }
    database.drop().await;
}

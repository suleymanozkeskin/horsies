//! The functions of an installed schema that write the end of a run, read from the server. `writer_inventory.rs` reads the same
//! from the source.

use crate::compact_sql::compact_sql;

#[tokio::test]
async fn postgres_catalog_pins_single_end_writer_and_non_terminal_attempt_queue_check() {
    let database = crate::installed_database::installed_database().await;
    let client = database.client();

    let rows = client
        .query(
            "SELECT p.proname::text AS proname,
                    pg_get_functiondef(p.oid) AS definition
             FROM pg_proc p
             JOIN pg_namespace n ON n.oid = p.pronamespace
             WHERE n.nspname = 'perennial' AND p.prokind = 'f'
             ORDER BY p.proname",
            &[],
        )
        .await
        .expect("read the functions of the schema perennial from pg_proc");

    let mut ends_writers = Vec::new();
    let mut superseded_writers = Vec::new();
    let mut workflow_end_writers = Vec::new();
    for row in rows {
        let name: String = row.get("proname");
        let definition: String = row.get("definition");
        let compact = compact_sql(&definition);
        if compact.contains("INSERTINTOPERENNIAL_TASK_RUN_ENDS") {
            ends_writers.push(name.clone());
        }
        if compact.contains("INSERTINTOPERENNIAL_TASK_RUN_SUPERSEDED_ATTEMPTS") {
            superseded_writers.push(name.clone());
        }
        if compact.contains("ENDED_XACT_ID=") {
            workflow_end_writers.push(name);
        }
    }

    assert_eq!(
        ends_writers,
        vec!["perennial_end_task_run_batch".to_owned()]
    );
    assert_eq!(
        superseded_writers,
        vec!["perennial_end_task_run_batch".to_owned()]
    );
    assert_eq!(
        workflow_end_writers,
        vec!["perennial_end_workflow_run".to_owned()]
    );

    // Verify the live rule on perennial_attempt_queue admits only states 1..7: the function that
    // refuses a row of the table holds the rule, and refuses a row that breaks it under the name of its constraint.
    let state_rules: String = client
        .query_one(
            "SELECT p.prosrc AS source
             FROM pg_proc p
             JOIN pg_namespace n ON n.oid = p.pronamespace
             WHERE n.nspname = 'perennial'
               AND p.proname = 'perennial_attempt_queue_refuse_row'",
            &[],
        )
        .await
        .expect("read the refusing function of perennial_attempt_queue")
        .get("source");

    let compact_rules = compact_sql(&state_rules);
    assert!(
        compact_rules.contains(
            "IFNOT(STATEIN(1,2,3,4,5,6,7))THENRAISEEXCEPTIONUSINGERRCODE='CHECK_VIOLATION',\
             SCHEMA='PERENNIAL',TABLE='PERENNIAL_ATTEMPT_QUEUE',CONSTRAINT='PERENNIAL_ATTEMPT_QUEUE_STATE_KNOWN'"
        ),
        "the rule perennial_attempt_queue_state_known must restrict state to 1..7; got:\n{state_rules}"
    );

    // Verify the live rule on perennial_wake_up_queue admits only states 1, 2, 6, 7, in the same way.
    let wake_rules: String = client
        .query_one(
            "SELECT p.prosrc AS source
             FROM pg_proc p
             JOIN pg_namespace n ON n.oid = p.pronamespace
             WHERE n.nspname = 'perennial'
               AND p.proname = 'perennial_wake_up_queue_refuse_row'",
            &[],
        )
        .await
        .expect("read the refusing function of perennial_wake_up_queue")
        .get("source");

    let compact_wake_rules = compact_sql(&wake_rules);
    assert!(
        compact_wake_rules.contains(
            "IFNOT(STATEIN(1,2,6,7))THENRAISEEXCEPTIONUSINGERRCODE='CHECK_VIOLATION',\
             SCHEMA='PERENNIAL',TABLE='PERENNIAL_WAKE_UP_QUEUE',CONSTRAINT='PERENNIAL_WAKE_UP_QUEUE_STATE_KNOWN'"
        ),
        "the rule perennial_wake_up_queue_state_known must restrict state to 1, 2, 6, 7; got:\n{wake_rules}"
    );
}

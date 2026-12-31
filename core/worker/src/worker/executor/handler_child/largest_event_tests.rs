//! The largest stored incident payload in one frame.

use chrono::{DateTime, TimeZone, Utc};
use perennial_core_model::catalog::ChildProcessExitKind;
use perennial_core_model::events::feed_values::{
    FeedEventNotice, IncidentSuspectsNotice, MAX_EVENT_NAME_CHARS, MAX_EVENT_SUSPECT_RUNS,
};
use perennial_core_model::events::records::FeedNotice;
use perennial_core_model::events::schema::EventValue;
use perennial_core_model::events::{decode_event, encode_event, AnyEvent};
use perennial_core_model::model_test_support::largest_event::largest_wire_event_bytes;
use perennial_core_store::feed::event::{
    ChildProcessIncident, FeedEvent, IncidentExecutionMode, IncidentSuspects,
};
use perennial_core_store::feed::notices::notice_of;
use uuid::Uuid;

// ---------------------------------------------------------------------------
// The vectors
// ---------------------------------------------------------------------------

const VECTOR_AT: i64 = 1_700_000_000_123_456_789;

fn time(nanos: i64) -> DateTime<Utc> {
    Utc.timestamp_nanos(nanos)
}

/// A stored incident payload at the most that its column holds (65,536 bytes):
/// task groups with the longest name and a full list of run ids, then
/// workflow groups. Its suspect groups convert to a wire event that the
/// `events` frame takes, and the wire form of its groups is no larger than
/// the stored payload.
#[test]
fn the_largest_stored_incident_payload_has_a_wire_event_inside_the_frame_bound() {
    use crate::worker::executor::protocol::WireEvent;
    use crate::worker::probation::encode_incident_suspects;
    use perennial_core_store::broker::incident_suspects::{
        IncidentSuspectGroup, IncidentSuspectsPayload, WakeUpIncidentSuspectGroup,
    };
    use perennial_core_store::feed::incident_suspects::suspect_groups_of;
    let ids = |first: u128, count: usize| -> Vec<Uuid> {
        (0..count)
            .map(|at| Uuid::from_u128(first + at as u128))
            .collect()
    };
    let mut payload = IncidentSuspectsPayload {
        groups: Vec::new(),
        workflow_groups: Vec::new(),
    };
    let stored = loop {
        let at = payload.groups.len() + payload.workflow_groups.len();
        let adds_task_group = at.is_multiple_of(2);
        match adds_task_group {
            true => payload.groups.push(IncidentSuspectGroup {
                task_name_id: 1,
                task_name: format!("{at:0>3}{}", "t".repeat(MAX_EVENT_NAME_CHARS - 3)),
                count: u32::MAX,
                already_suspects: u32::MAX,
                task_run_ids: ids(at as u128 * 100, MAX_EVENT_SUSPECT_RUNS),
                omitted_ids: u32::MAX,
            }),
            false => payload.workflow_groups.push(WakeUpIncidentSuspectGroup {
                workflow_version_id: 9,
                workflow_name: format!("{at:0>3}{}", "w".repeat(MAX_EVENT_NAME_CHARS - 3)),
                count: u32::MAX,
                already_suspects: u32::MAX,
                workflow_run_ids: ids(at as u128 * 100, MAX_EVENT_SUSPECT_RUNS),
                omitted_ids: u32::MAX,
            }),
        }
        let bytes = serde_json::to_vec(&payload).unwrap();
        if bytes.len() > perennial_core_model::core::defaults::INCIDENT_SUSPECTS_MAXIMUM {
            match adds_task_group {
                true => drop(payload.groups.pop()),
                false => drop(payload.workflow_groups.pop()),
            }
            break encode_incident_suspects(&payload).unwrap();
        }
    };
    assert!(stored.len() <= perennial_core_model::core::defaults::INCIDENT_SUSPECTS_MAXIMUM);
    let versions = std::collections::HashMap::from([(9, ("w".to_owned(), u16::MAX))]);
    let groups = suspect_groups_of(1, &payload, &versions).unwrap();
    let incident = FeedEvent::ChildProcessIncident(ChildProcessIncident {
        incident_id: i64::MAX,
        at: time(VECTOR_AT),
        execution_mode: IncidentExecutionMode::SharedAsync,
        exit_kind: ChildProcessExitKind::ALL[0],
        worker_id: i32::MAX,
        exit_value: Some(i32::MIN),
        suspect_count: 1_000,
        suspects: IncidentSuspects::Groups(groups.clone()),
    });
    let event = AnyEvent::from(notice_of(&incident).expect("the incident converts"));
    let wire = WireEvent::of(&event).expect("the event is inside the frame bound");
    assert!(wire.as_str().len() <= largest_wire_event_bytes());
    let list_bytes = match &event {
        AnyEvent::FeedNotice(FeedNotice {
            event:
                FeedEventNotice::ChildProcessIncident {
                    suspects: IncidentSuspectsNotice::Groups { groups },
                    ..
                },
        }) => groups.to_wire().unwrap().to_string().len(),
        other => panic!("{other:?}"),
    };
    assert!(
        list_bytes <= stored.len(),
        "the wire form of the groups ({list_bytes}) is larger than the stored payload ({})",
        stored.len()
    );
    assert_eq!(decode_event(&encode_event(&event).unwrap()).unwrap(), event);
}

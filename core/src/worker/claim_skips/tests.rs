use std::time::Duration;

use tokio::time::Instant;

use super::*;

#[test]
fn skips_expire_at_span_and_refresh_when_reobserved() {
    let t0 = Instant::now();
    let mut skips = LearnedSkips::with_span(Duration::from_secs(10));

    assert!(skips.current(t0).is_empty());

    let counts = skips.learn_missing_bodies(&[11, 7, 11], t0);
    assert_eq!(counts.skipped, 3);
    assert_eq!(counts.refused, 0);
    assert_eq!(
        skips.current(t0 + Duration::from_secs(5)).as_slice(),
        &[7, 11]
    );

    // Refresh 7 at t0 + 6s so it outlives 11.
    let _ = skips.learn_missing_bodies(&[7], t0 + Duration::from_secs(6));
    assert_eq!(skips.current(t0 + Duration::from_secs(10)).as_slice(), &[7]);
    assert!(skips.current(t0 + Duration::from_secs(16)).is_empty());
}

#[test]
fn skip_list_caps_active_entries_while_snapshot_tracks_uncapped_total() {
    let t0 = Instant::now();
    let mut skips = LearnedSkips::new();

    let ids: Vec<i32> = (1..=(MAX_SKIPPED_TASK_NAME_IDS as i32 + 5)).collect();
    let counts = skips.learn_missing_bodies(&ids, t0);
    assert_eq!(counts.skipped, MAX_SKIPPED_TASK_NAME_IDS);
    assert_eq!(counts.refused, 5);
    assert_eq!(skips.current(t0).len(), MAX_SKIPPED_TASK_NAME_IDS);

    let snap = skips.tasks_without_body_snapshot();
    assert_eq!(snap.ids.len(), MONITORING_LIST_CAP);
    assert_eq!(snap.total_count, MAX_SKIPPED_TASK_NAME_IDS + 5);

    assert!(skips.clear(1));
    assert!(!skips.clear(1));
    assert_eq!(skips.current(t0).len(), MAX_SKIPPED_TASK_NAME_IDS - 1);
}

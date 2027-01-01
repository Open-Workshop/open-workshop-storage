use super::*;

#[test]
fn old_attempt_cannot_report_or_clear_new_work() {
    let registry = Arc::new(Registry::default());
    let id = Uuid::new_v4();
    let first = registry.start(id, 1);
    first.meter.report(Phase::Checking, Some(12), None);
    let next = registry.start(id, 2);
    first.meter.report(Phase::Checking, Some(20), None);
    drop(first);
    assert!(registry.snapshot(id, 1).is_none());
    next.meter.report(Phase::Unpacking, Some(500), Some(2));
    let live = registry.snapshot(id, 2).unwrap();
    assert_eq!(
        (live.phase, live.processed_bytes, live.files),
        (Phase::Unpacking, Some(500), Some(2))
    );
    next.meter.storing();
    let storing = registry.snapshot(id, 2).unwrap();
    assert_eq!(
        (storing.phase, storing.processed_bytes, storing.files),
        (Phase::Storing, None, Some(2))
    );
    drop(next);
    assert!(registry.snapshot(id, 2).is_none());
}

#[test]
fn writes_count_verified_frames_once_across_checkpoints() {
    let registry = Arc::new(Registry::default());
    let id = Uuid::new_v4();
    let task = registry.start(id, 1);
    task.meter.report(Phase::Preparing, None, Some(12));
    let live = || registry.snapshot(id, 1).unwrap();
    task.meter.writes.begin(0, 0);
    assert!(live().write_bytes.is_none());
    task.meter.writes.begin(0, 120);
    assert_eq!(live().phase, Phase::Storing);
    assert_eq!(
        (live().verified_bytes, live().write_bytes),
        (Some(0), Some(120))
    );
    task.meter.writes.confirm(36);
    let resumed = registry.start(id, 2);
    resumed.meter.writes.begin(36, 84);
    task.meter.writes.confirm(84);
    let live = || registry.snapshot(id, 2).unwrap();
    assert_eq!(
        (live().verified_bytes, live().write_bytes),
        (Some(36), Some(120))
    );
    resumed.meter.writes.confirm(84);
    assert_eq!(
        (live().verified_bytes, live().write_bytes),
        (Some(120), Some(120))
    );
}

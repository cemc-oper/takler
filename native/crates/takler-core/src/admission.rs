use crate::Status;

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Decision {
    Skip,
    Complete,
    Descend,
    Submit,
    Time,
    Completion,
    Trigger,
    Capacity,
}

/// A missing observation requests exactly one lazy host predicate. No later
/// hook, expression or limit is touched after an earlier guard rejects a node.
pub fn decide(
    task: bool,
    status: Status,
    suspended: bool,
    time: Option<bool>,
    completion: impl FnOnce() -> Option<bool>,
    trigger: impl FnOnce() -> Option<bool>,
    capacity: impl FnOnce() -> Option<bool>,
) -> Decision {
    use Decision::*;
    if suspended || (task && !matches!(status, Status::Queued | Status::Aborted)) {
        return Skip;
    }
    match time {
        None => return Time,
        Some(false) => return Skip,
        _ => {}
    }
    match completion() {
        None => return Completion,
        Some(true) => return Complete,
        _ => {}
    }
    match trigger() {
        None => return Trigger,
        Some(false) => return Skip,
        _ => {}
    }
    if !task {
        return Descend;
    }
    if status != Status::Queued {
        return Skip;
    }
    match capacity() {
        None => Capacity,
        Some(true) => Submit,
        Some(false) => Skip,
    }
}

#[test]
fn do_not_touch_dependencies_out_of_order() {
    let unexpected = || panic!("unexpected predicate");
    assert_eq!(
        decide(
            true,
            Status::Submitted,
            false,
            None,
            unexpected,
            unexpected,
            unexpected
        ),
        Decision::Skip
    );
    assert_eq!(
        decide(
            true,
            Status::Aborted,
            false,
            Some(true),
            || Some(true),
            unexpected,
            unexpected
        ),
        Decision::Complete
    );
    assert_eq!(
        decide(
            true,
            Status::Queued,
            false,
            Some(true),
            || Some(false),
            || Some(true),
            || None
        ),
        Decision::Capacity
    );
}

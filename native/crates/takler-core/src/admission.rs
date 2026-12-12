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
    check(
        task,
        status,
        suspended,
        || time,
        || Ok(completion()),
        || Ok(trigger()),
        capacity,
    )
    .expect("observation-only decisions cannot fail")
}

pub(super) fn check(
    task: bool,
    status: Status,
    suspended: bool,
    time: impl FnOnce() -> Option<bool>,
    completion: impl FnOnce() -> Result<Option<bool>, crate::Error>,
    trigger: impl FnOnce() -> Result<Option<bool>, crate::Error>,
    capacity: impl FnOnce() -> Option<bool>,
) -> Result<Decision, crate::Error> {
    use Decision::*;
    if suspended || (task && !matches!(status, Status::Queued | Status::Aborted)) {
        return Ok(Skip);
    }
    match time() {
        None => return Ok(Time),
        Some(false) => return Ok(Skip),
        _ => {}
    }
    match completion()? {
        None => return Ok(Completion),
        Some(true) => return Ok(Complete),
        _ => {}
    }
    match trigger()? {
        None => return Ok(Trigger),
        Some(false) => return Ok(Skip),
        _ => {}
    }
    if !task {
        return Ok(Descend);
    }
    if status != Status::Queued {
        return Ok(Skip);
    }
    Ok(match capacity() {
        None => Capacity,
        Some(true) => Submit,
        Some(false) => Skip,
    })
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

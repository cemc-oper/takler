use serde_json::json;
use takler_core::{Control, Engine, Error, Outcome, Report, Slice, Status};

fn engine() -> Engine {
    Engine::new(serde_json::from_value(json!({"kind":"takler.definition","schema_version":1,"root":{
        "type_id":"takler.bunch","name":"","flows":[
        {"type_id":"takler.flow","name":"a","limits":[{"name":"slot","limit":1}],
            "children":[{"type_id":"takler.container","name":"group","children":[
                {"type_id":"takler.task","name":"first","in_limits":[{"limit_name":"slot"}]},
                {"type_id":"takler.task","name":"next"}]}]},
        {"type_id":"takler.flow","name":"b","children":[{"name":"last","type_id":"takler.task"}]}
    ]}})).unwrap()).unwrap()
}

const X: &str = "/a/group/first";
const Y: &str = "/a/group/next";
const Z: &str = "/b/last";

#[test]
fn begin_is_explicit_and_force_revokes_identity_and_occupancy() {
    let mut e = engine();
    e.reset_node(e.key(X).unwrap(), true).unwrap();
    assert!(e.scan().unwrap().is_empty());
    e.control(Y, Control::Suspend).unwrap();
    e.begin_flow("/a").unwrap();
    assert!(!e.begun(Z).unwrap());
    assert!(e.begin().is_err());
    assert!(!e.begun(Z).unwrap());
    assert_eq!(e.scan().unwrap(), [X]);
    assert_eq!(e.usage("/a", "slot").unwrap().0, 1);
    e.begin_selected(None, true).unwrap();
    assert_eq!(e.usage("/a", "slot").unwrap().0, 0);
    assert!(e.node(Y).unwrap().suspended());
    assert_eq!(e.scan().unwrap(), [X, Z]);
    assert_eq!(
        e.report(X, 1, Report::Complete),
        Err(Error::AttemptMismatch)
    );
    assert_eq!(e.node(X).unwrap().execution().try_no, 1);
    for _ in 0..2 {
        e.control(Y, Control::Resume).unwrap();
    }
    assert_eq!(e.scan().unwrap(), [Y]);
}

#[test]
fn begin_flows_validates_the_whole_selection_before_resetting_any_root() {
    let mut e = engine();
    e.begin_flow("/b").unwrap();
    assert_eq!(e.scan().unwrap(), [Z]);
    e.commit();
    let original = e.node(Z).unwrap().runtime().clone();
    for paths in [
        &[][..],
        &["/a", "/missing"],
        &["/a", Z],
        &["/a", "/a"],
        &["/a", "/b"],
    ] {
        assert!(e.begin_flows(paths, false).is_err());
        assert!(!e.begun(X).unwrap());
        assert_eq!(e.node(Z).unwrap().runtime(), &original);
        assert!(e.commit().is_none());
    }
    e.begin_flows(&["/a"], false).unwrap();
    assert_eq!(e.node(Z).unwrap().runtime(), &original);
    assert_eq!(e.scan().unwrap(), [X, Y]);
    e.begin_flows(&["/b", "/a"], true).unwrap();
    assert_eq!(e.scan().unwrap(), [X, Y, Z]);
}

#[test]
fn unresolved_later_flow_prevents_any_begin_reset() {
    let mut e = engine();
    e.begin().unwrap();
    e.start_round(None).unwrap();
    loop {
        match e.next_action(10).unwrap() {
            Slice::Done => break,
            Slice::Yield => continue,
            Slice::Submit(t) => {
                e.authorize(&t).unwrap();
                let outcome = if t.path == Z {
                    Outcome::Unknown("uncertain".into())
                } else {
                    Outcome::Submitted
                };
                e.settle(&t, outcome).unwrap()
            }
        }
    }
    e.commit();
    let before = e.node(X).unwrap().runtime().clone();
    assert!(e.begin_selected(None, true).is_err());
    assert!(e.begin_flows(&["/a", "/b"], true).is_err());
    assert_eq!(e.node(X).unwrap().runtime(), &before);
    assert!(e.commit().is_none());
    e.begin_selected(Some("/a"), true).unwrap();
    assert!(e.node(Z).unwrap().execution().unknown.is_some());
}

#[test]
fn parent_priority_and_status_only_edits_match_python() {
    let mut e = engine();
    e.begin().unwrap();
    let key = |p| e.key(p).unwrap();
    let (x, y, g) = (key(X), key(Y), key("/a/group"));
    for left in [
        Status::Complete,
        Status::Queued,
        Status::Active,
        Status::Aborted,
        Status::Unknown,
    ] {
        for right in [
            Status::Submitted,
            Status::Complete,
            Status::Queued,
            Status::Unknown,
            Status::Aborted,
        ] {
            e.set_status(x, left, false).unwrap();
            e.set_status(y, right, false).unwrap();
            assert_eq!(e.lookup(g).unwrap().computed_status(), left.max(right));
        }
    }
    e.set_status(x, Status::Complete, true).unwrap();
    e.set_status(y, Status::Complete, true).unwrap();
    assert_eq!(e.node("/a").unwrap().status(), Status::Complete);
    e.requeue(X).unwrap();
    assert_eq!(e.lookup(g).unwrap().status(), Status::Complete);
    assert_eq!(e.lookup(g).unwrap().computed_status(), Status::Queued);
    e.set_status(g, Status::Active, true).unwrap();
    assert_eq!(e.lookup(g).unwrap().status(), Status::Queued);
    assert_eq!(e.node("/a").unwrap().status(), Status::Queued);
}

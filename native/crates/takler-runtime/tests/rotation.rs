use serde_json::json;
use takler_core::{Control, Engine, Error, Outcome, Report, Spec, Status, Ticket, Update};
use takler_runtime::{Dispatch, Rotation};

fn sample(size: usize) -> Engine {
    let children: Vec<_> = (0..size)
        .map(|i| json!({"type_id":"takler.task", "name":format!("t{i}")}))
        .collect();
    let mut engine = Engine::new(
        serde_json::from_value(json!({
            "kind":"takler.definition","schema_version":1,
            "root":{"type_id":"takler.bunch","name":"","flows":[
                {"type_id":"takler.flow","name":"a","children":children},
                {"type_id":"takler.flow","name":"b","children":children}
            ]}
        }))
        .unwrap(),
    )
    .unwrap();
    engine.begin().unwrap();
    engine.commit();
    engine
}

#[derive(Default)]
struct Host(Vec<Ticket>, bool);

impl Dispatch for Host {
    fn available(&self, spec: &Spec) -> bool {
        !self.1 || spec.name != "t0"
    }

    fn stage(&mut self, engine: &mut Engine, ticket: Ticket) -> Result<(), Error> {
        engine.authorize(&ticket)?;
        engine.settle(&ticket, Outcome::Submitted)?;
        self.0.push(ticket);
        Ok(())
    }
}

#[test]
fn large_bursts_rotate_at_the_budget_and_consume_each_notification_once() {
    let mut engine = sample(513);
    let mut queue = Rotation::default();
    let mut host = Host::default();
    queue.request(&engine).unwrap();
    assert!(queue.advance(&mut engine, 0, &mut host).is_err());
    for _ in 0..2 {
        let s = queue.advance(&mut engine, 256, &mut host).unwrap().unwrap();
        assert_eq!((s.visited, s.staged), (256, 256));
        assert!(s.started_pass);
        assert!(!s.finished_pass);
    }
    for _ in 0..100 {
        queue.request(&engine).unwrap();
        assert_eq!(queue.len(), 2);
    }
    let mut visits = Vec::new();
    while let Some(s) = queue.advance(&mut engine, 256, &mut host).unwrap() {
        visits.push(s.visited);
    }
    assert_eq!(visits, [256, 256, 1, 1, 256, 256, 256, 256, 1, 1]);
    assert_eq!(host.0.len(), 1026);
    for (i, expected) in [
        (0, "/a/t0"),
        (256, "/b/t0"),
        (512, "/a/t256"),
        (1025, "/b/t512"),
    ] {
        assert_eq!(host.0[i].path, expected);
    }
}

#[test]
fn reopening_capacity_rechecks_control_and_never_busy_polls() {
    let mut engine = sample(3);
    let mut queue = Rotation::default();
    let mut host = Host(vec![], true);
    queue.request(&engine).unwrap();
    for _ in 0..2 {
        let s = queue.advance(&mut engine, 4, &mut host).unwrap().unwrap();
        assert_eq!((s.deferred, s.staged, s.visited), (1, 2, 3));
    }
    assert!(queue.is_empty());
    assert_eq!(host.0[0].attempt, 1);
    engine.control("/a/t0", Control::Suspend).unwrap();
    host.1 = false;
    queue.request(&engine).unwrap();
    while queue.advance(&mut engine, 4, &mut host).unwrap().is_some() {}
    assert_eq!(host.0.len(), 5);
    assert_eq!(host.0.last().unwrap().path, "/b/t0");
    assert_eq!(engine.node("/a/t0").unwrap().status(), Status::Queued);
}

#[test]
fn a_replaced_flow_starts_at_the_back_with_a_new_cursor() {
    let mut engine = sample(3);
    let mut queue = Rotation::default();
    let mut host = Host::default();
    engine.control("/a/t0", Control::Suspend).unwrap();
    queue.request(&engine).unwrap();
    queue.advance(&mut engine, 1, &mut host).unwrap();
    engine
        .replace("/a", engine.definition("/a").unwrap())
        .unwrap();
    if !engine.begun("/a").unwrap() {
        engine.begin_flow("/a").unwrap();
    }
    queue.request(&engine).unwrap();
    assert_eq!(queue.len(), 2);
    queue.advance(&mut engine, 1, &mut host).unwrap();
    queue.advance(&mut engine, 1, &mut host).unwrap();
    assert_eq!(host.0[0].path, "/b/t0");
    assert_eq!(host.0[1].path, "/a/t0");
    assert_eq!(
        host.0[1].generation,
        engine.node("/a").unwrap().generation()
    );
}

#[test]
fn a_suspended_prefix_costs_positions_when_flows_compete_for_one_limit() {
    for (padding, winner, next) in [
        (255, "/a/work", "/b/work"),
        (256, "/b/work", "/a/work"),
        (257, "/b/work", "/a/work"),
    ] {
        let contender = json!({"type_id":"takler.task", "name":"work",
            "in_limits":[{"node_path":"/a","limit_name":"slot"}]});
        let mut left: Vec<_> = (0..padding)
            .map(|i| json!({"type_id":"takler.task","name":format!("t{i}")}))
            .collect();
        left.push(contender.clone());
        let mut engine = Engine::new(
            serde_json::from_value(json!({
                "kind":"takler.definition","schema_version":1,
                "root":{"type_id":"takler.bunch","name":"","flows":[
                    {"type_id":"takler.flow","name":"a","children":left,
                     "limits":[{"name":"slot","limit":1}]},
                    {"type_id":"takler.flow","name":"b","children":[contender]}
                ]}
            }))
            .unwrap(),
        )
        .unwrap();
        engine.begin().unwrap();
        for i in 0..padding {
            engine
                .control(&format!("/a/t{i}"), Control::Suspend)
                .unwrap();
        }
        engine.commit();
        let mut queue = Rotation::default();
        let mut host = Host::default();
        queue.request(&engine).unwrap();
        while queue
            .advance(&mut engine, 256, &mut host)
            .unwrap()
            .is_some()
        {}
        assert_eq!(host.0.len(), 1);
        assert_eq!(host.0[0].path, winner);
        assert_eq!(engine.usage("/a", "slot").unwrap(), (1, vec![winner]));
        let attempt = host.0[0].attempt;
        engine.commit();
        engine.report(winner, attempt, Report::Complete).unwrap();
        assert!(engine.commit().unwrap().scheduling.limit_free);
        queue.request(&engine).unwrap();
        while queue
            .advance(&mut engine, 256, &mut host)
            .unwrap()
            .is_some()
        {}
        assert_eq!(host.0.len(), 2);
        assert_eq!(host.0[1].path, next);
        assert!(engine.report(winner, attempt, Report::Complete).is_err());
        assert_eq!(engine.usage("/a", "slot").unwrap(), (1, vec![next]));
        engine.audit_resources().unwrap();
    }
}

#[test]
fn repeated_changes_on_both_sides_of_a_cursor_preserve_one_followup_pass() {
    let children: Vec<_> = (0..257)
        .map(|i| {
            json!({"type_id":"takler.task",
        "name":format!("t{i}"),"trigger":"/a:go == set"})
        })
        .collect();
    let mut engine = Engine::new(
        serde_json::from_value(json!({
            "kind":"takler.definition","schema_version":1,
            "root":{"type_id":"takler.bunch","name":"","flows":[
                {"type_id":"takler.flow","name":"a","children":children,
                 "events":[{"name":"go"}]}
            ]}
        }))
        .unwrap(),
    )
    .unwrap();
    engine.begin().unwrap();
    for i in 1..256 {
        engine
            .control(&format!("/a/t{i}"), Control::Suspend)
            .unwrap();
    }
    engine.commit();
    let key = engine.key("/a").unwrap();
    let mut queue = Rotation::default();
    let mut host = Host::default();
    queue.request(&engine).unwrap();
    let head = queue.advance(&mut engine, 256, &mut host).unwrap().unwrap();
    assert_eq!(
        (head.visited, head.staged, head.finished_pass),
        (256, 0, false)
    );
    for value in [true, false, true] {
        engine
            .write_attribute(key, Update::Event("go", value))
            .unwrap();
        assert!(engine.commit().unwrap().scheduling.state);
        queue.request(&engine).unwrap();
        assert_eq!(queue.len(), 1);
    }
    let mut passes = 0;
    while let Some(slice) = queue.advance(&mut engine, 256, &mut host).unwrap() {
        passes += usize::from(slice.started_pass);
    }
    assert_eq!(passes, 1);
    assert_eq!(host.0.len(), 2);
    assert_eq!(host.0[0].path, "/a/t256");
    assert_eq!(host.0[1].path, "/a/t0");
}

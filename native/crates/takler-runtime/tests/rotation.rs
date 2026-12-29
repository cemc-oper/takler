use serde_json::json;
use takler_core::{Control, Engine, Error, Outcome, Spec, Status, Ticket};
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

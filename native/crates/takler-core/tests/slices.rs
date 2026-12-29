use serde_json::json;
use std::collections::VecDeque;
use takler_core::{Control, Engine, Outcome, Slice, Status};

fn input(count: usize) -> Engine {
    let flows:Vec<_>=["a","b"].iter().map(|name|json!({
        "name":name,"type_id":"takler.flow","children":(0..count).map(|i|json!({"name":format!("t{i}"),"type_id":"takler.task"})).collect::<Vec<_>>()
    })).collect();
    let mut e = Engine::new(
        serde_json::from_value(json!({"kind":"takler.definition","schema_version":1,
        "root":{"type_id":"takler.bunch","name":"","flows":flows}}))
        .unwrap(),
    )
    .unwrap();
    e.begin().unwrap();
    e
}

#[test]
fn bursts_take_turns_at_the_same_boundaries_as_the_host_deque() {
    let mut e = input(33);
    let mut queue: VecDeque<_> = ["/a", "/b"].map(|p| e.flow_cursor(p).unwrap()).into();
    let mut starts = vec![];
    while let Some(mut cursor) = queue.pop_front() {
        let mut left = 16;
        while left > 0 {
            let step = e.visit(&mut cursor, left).unwrap();
            left -= step.visited;
            match step.action {
                Slice::Done => break,
                Slice::Yield => assert_eq!(left, 0),
                Slice::Submit(t) => {
                    starts.push(t.path.clone());
                    e.authorize(&t).unwrap();
                    e.settle(&t, Outcome::Submitted).unwrap();
                }
            }
        }
        if left == 0 {
            queue.push_back(cursor);
        }
    }
    let expected: Vec<_> = (0..33)
        .step_by(16)
        .flat_map(|start| {
            ["a", "b"]
                .into_iter()
                .flat_map(move |f| (start..(start + 16).min(33)).map(move |i| format!("/{f}/t{i}")))
        })
        .collect();
    assert_eq!(starts, expected);
}

#[test]
fn commands_and_unrelated_index_shifts_between_yields_preserve_tail_progress() {
    let mut e = input(1031);
    for i in 0..1030 {
        e.control(&format!("/b/t{i}"), Control::Suspend).unwrap();
    }
    let mut cursor = e.flow_cursor("/b").unwrap();
    assert!(e.visit(&mut cursor, 0).is_err());
    let first = e.visit(&mut cursor, 16).unwrap();
    assert_eq!(first.visited, 16);
    assert!(matches!(first.action, Slice::Yield));
    e.control("/b/t0", Control::Resume).unwrap(); // already visited
    e.control("/b/t1029", Control::Resume).unwrap();
    e.control("/b/t1030", Control::Suspend).unwrap();
    e.delete_flow("/a").unwrap();
    let mut visits = 16;
    loop {
        let step = e.visit(&mut cursor, 16).unwrap();
        assert!(step.visited <= 16);
        visits += step.visited;
        match step.action {
            Slice::Yield => continue,
            Slice::Submit(t) => {
                assert_eq!(t.path, "/b/t1029");
                assert!(e.visit(&mut cursor, 1).is_err());
                e.authorize(&t).unwrap();
                e.settle(&t, Outcome::Submitted).unwrap();
            }
            Slice::Done => break,
        }
    }
    assert_eq!(visits, 1031);
    assert_eq!(e.node("/b/t0").unwrap().status(), Status::Queued);
    assert_eq!(e.scan().unwrap(), ["/b/t0"]);
}

#[test]
fn cursors_cannot_cross_replacement_instance_or_stop() {
    let mut e = input(4);
    let mut cursor = e.flow_cursor("/b").unwrap();
    assert!(input(4).visit(&mut cursor, 10).is_err());
    e.control("/b/t0", Control::Suspend).unwrap();
    assert!(matches!(
        e.visit(&mut cursor, 1).unwrap().action,
        Slice::Yield
    ));
    e.replace("/b", e.definition("/b").unwrap()).unwrap();
    assert!(matches!(
        e.visit(&mut cursor, 1).unwrap().action,
        Slice::Done
    ));
    let mut cursor = e.flow_cursor("/a").unwrap();
    e.begin_shutdown();
    assert!(matches!(
        e.visit(&mut cursor, 4).unwrap().action,
        Slice::Done
    ));
    assert!(e.nodes().all(|n| n.execution().attempt.is_none()));
}

#[test]
fn a_full_host_queue_skips_preparation_but_advances_the_cursor() {
    let mut e = Engine::new(
        serde_json::from_value(json!({
            "kind":"takler.definition", "schema_version":1,
            "root":{"type_id":"takler.bunch","name":"","flows":[
                {"type_id":"takler.flow","name":"f","children":[
                    {"type_id":"takler.shell","name":"first"},
                    {"type_id":"takler.task","name":"next"}
                ]}
            ]}
        }))
        .unwrap(),
    )
    .unwrap();
    e.begin().unwrap();
    let mut cursor = e.flow_cursor("/f").unwrap();
    let (step, ready) = e
        .visit_available(&mut cursor, 10, |_| false, false)
        .unwrap();
    let key = ready.unwrap();
    assert!(matches!(step.action, Slice::Yield));
    assert_eq!(step.visited, 1);
    assert_eq!(e.lookup(key).unwrap().path(), "/f/first");
    assert!(e.host_ticket(key).is_none());
    let Slice::Submit(ticket) = e.visit(&mut cursor, 10).unwrap().action else {
        panic!()
    };
    assert_eq!(ticket.path, "/f/next");
    assert_eq!(ticket.attempt, 1);
    e.cancel_preparation(&ticket).unwrap();
    let mut cursor = e.flow_cursor("/f").unwrap();
    let Slice::Submit(optimistic) = e.visit(&mut cursor, 10).unwrap().action else {
        panic!()
    };
    e.release_host_action(&optimistic, true).unwrap();
    assert_eq!(e.lookup(key).unwrap().execution().try_no, 0);
    let actual = e.prepare_run(key, false).unwrap();
    assert!(actual.attempt > optimistic.attempt);
    assert_eq!(actual.try_no, 1);
}

#[test]
fn executor_capacity_never_bypasses_dependencies_or_spends_a_ticket() {
    let mut doc: takler_core::Definition = serde_json::from_value(json!({
        "kind":"takler.definition","schema_version":1,
        "root":{"type_id":"takler.bunch","name":"","flows":[
            {"type_id":"takler.flow","name":"f","limits":[{"name":"slot","limit":1}],
             "children":[
                {"type_id":"takler.task","name":"wait"},
                {"type_id":"takler.task","name":"extension","in_limits":[{"limit_name":"slot"}]},
                {"type_id":"takler.shell","name":"shell","in_limits":[{"limit_name":"slot"}]}
            ]}
        ]}
    }))
    .unwrap();
    doc.root.flows[0].children[1]
        .register("demo.worker".into(), vec![])
        .unwrap();
    let mut engine = Engine::new(doc).unwrap();
    engine.begin().unwrap();
    engine.control("/f/wait", Control::Suspend).unwrap();
    let mut cursor = engine.flow_cursor("/f").unwrap();
    let (step, key) = engine
        .visit_with_capacity(
            &mut cursor,
            3,
            |_| false,
            |spec| {
                assert_eq!(spec.extension.as_ref().unwrap().type_id, "demo.worker");
                false
            },
        )
        .unwrap();
    assert_eq!(step.visited, 2);
    assert!(matches!(step.action, Slice::Yield));
    assert_eq!(engine.lookup(key.unwrap()).unwrap().path(), "/f/extension");
    assert!(!engine.preparing());
    assert_eq!(engine.usage("/f", "slot").unwrap().0, 0);

    let Slice::Submit(ticket) = engine.visit(&mut cursor, 1).unwrap().action else {
        panic!()
    };
    assert_eq!(ticket.path, "/f/shell");
    assert_eq!(ticket.attempt, 1);
    engine.authorize(&ticket).unwrap();
    engine.settle(&ticket, Outcome::Submitted).unwrap();
    let mut cursor = engine.flow_cursor("/f").unwrap();
    let (step, key) = engine
        .visit_with_capacity(
            &mut cursor,
            3,
            |_| false,
            |_| panic!("a Limit holder already occupies the slot"),
        )
        .unwrap();
    assert!(matches!(step.action, Slice::Done));
    assert!(key.is_none());
    assert_eq!(engine.node("/f/extension").unwrap().execution().try_no, 0);
}

#[test]
fn resuming_after_ancestor_suspension_skips_only_that_subtree() {
    let mut e = Engine::new(
        serde_json::from_value(json!({
            "kind":"takler.definition", "schema_version":1,
            "root":{"type_id":"takler.bunch","name":"","flows":[
                {"type_id":"takler.flow","name":"f","children":[
                    {"type_id":"takler.container","name":"g","children":[
                        {"type_id":"takler.task","name":"blocked"}
                    ]},
                    {"type_id":"takler.task","name":"next"}
                ]}
            ]}
        }))
        .unwrap(),
    )
    .unwrap();
    e.begin().unwrap();
    let mut cursor = e.flow_cursor("/f").unwrap();
    assert_eq!(e.visit(&mut cursor, 1).unwrap().visited, 1);
    e.control("/f/g", Control::Suspend).unwrap();
    let Slice::Submit(next) = e.visit(&mut cursor, 10).unwrap().action else {
        panic!()
    };
    assert_eq!(next.path, "/f/next");
    assert_eq!(next.attempt, 1);
    e.authorize(&next).unwrap();
    e.settle(&next, Outcome::Submitted).unwrap();
    e.control("/f/g", Control::Resume).unwrap();
    assert_eq!(e.scan().unwrap(), ["/f/g/blocked"]);
}

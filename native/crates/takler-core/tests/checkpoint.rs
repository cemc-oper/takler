use serde_json::{Value, json};
use takler_core::{
    AttemptDetails, Engine, JobPassword, Outcome, Report, Status, checkpoint::TreeImage,
};

fn active() -> Engine {
    let mut engine = Engine::new(
        serde_json::from_value(json!({
            "kind":"takler.definition","schema_version":1,
            "root":{"type_id":"takler.bunch","name":"","flows":[
                {"name":"pool","type_id":"takler.flow","limits":[{"name":"slot","limit":2}]},
                {"name":"f","type_id":"takler.flow","children":[
                    {"name":"g","type_id":"takler.container",
                     "repeat":{"type_id":"takler.repeat.date","name":"D",
                        "start_date":"20260101","end_date":"20260103"},
                     "children":[
                        {"name":"t","type_id":"takler.task","max_tries":2,
                        "meters":[{"name":"m","min_value":1,"max_value":9}],
                        "in_limits":[{"node_path":"/pool","limit_name":"slot","tokens":2}]},
                        {"name":"wait","type_id":"takler.task","initially_suspended":true,
                         "times":[{"time":"10:00"}],"trigger":"/f/g/t == complete"}
                    ]}
                ]}
            ]}
        }))
        .unwrap(),
    )
    .unwrap();
    engine.begin().unwrap();
    engine
        .set_repeat(engine.key("/f/g").unwrap(), 20260102)
        .unwrap();
    engine.update_calendar("/f", 10, 0).unwrap();
    let t = engine
        .prepare_run(engine.key("/f/g/t").unwrap(), false)
        .unwrap();
    engine
        .prepare_identity(
            &t,
            "flow-id",
            AttemptDetails {
                attempt_id: Some("job-id".into()),
                password: Some(JobPassword::new("test-credential".into())),
                ..Default::default()
            },
        )
        .unwrap();
    assert!(engine.pin_checkpoint().is_err());
    engine.authorize(&t).unwrap();
    engine.settle(&t, Outcome::Submitted).unwrap();
    engine
        .report(
            &t.path,
            t.attempt,
            Report::Init {
                task_id: "first".into(),
            },
        )
        .unwrap();
    engine.halt(true);
    engine.commit();
    engine
}

#[test]
fn cut_is_immutable_even_while_the_owner_settles_the_attempt() {
    let mut e = active();
    let revision = e.revision();
    let old = e.key("/f/g/t").unwrap();
    let runtime = e.lookup(old).unwrap().runtime().clone();
    let pinned = e.pin_checkpoint().unwrap();
    e.report("/f/g/t", 1, Report::Complete).unwrap();
    e.commit();
    assert_eq!(
        e.node("/pool").unwrap().runtime().current_tokens("slot"),
        Some(0)
    );
    let image = serde_json::to_vec(&pinned.image().unwrap()).unwrap();
    let mut fresh = serde_json::from_slice::<TreeImage>(&image)
        .unwrap()
        .restore()
        .unwrap();
    assert_eq!(fresh.revision(), revision);
    assert!(fresh.lookup(old).is_err());
    assert!(fresh.service().halted());
    assert_eq!(
        fresh
            .node("/pool")
            .unwrap()
            .runtime()
            .current_tokens("slot"),
        Some(2)
    );
    assert_eq!(
        fresh.node("/f/g").unwrap().runtime().repeat_value(),
        Some(20260102)
    );
    assert!(fresh.node("/f/g/wait").unwrap().suspended());
    assert_eq!(fresh.node("/f/g/wait").unwrap().runtime().time_free, [true]);
    let node = fresh.node("/f/g/t").unwrap();
    assert_eq!(node.runtime(), &runtime);
    assert_eq!(node.attributes().max_tries, 2);
    assert_eq!(node.status(), Status::Active);
    assert!(!format!("{fresh:?}").contains("test-credential"));
    assert!(
        !serde_json::to_string(node.execution())
            .unwrap()
            .contains("test-credential")
    );
    assert_eq!(
        serde_json::to_vec(&fresh.pin_checkpoint().unwrap().image().unwrap()).unwrap(),
        image
    );
    fresh.report("/f/g/t", 1, Report::Complete).unwrap();
    fresh.commit();
    for (a, b) in fresh.nodes().zip(e.nodes()) {
        assert_eq!(a.path(), b.path());
        assert_eq!(a.runtime(), b.runtime());
        assert_eq!(a.computed_status(), b.computed_status());
    }
    fresh.audit_resources().unwrap();
}

#[test]
fn restored_cursor_and_ticket_use_the_new_engine_and_original_attempt() {
    let mut old = active();
    old.halt(false);
    old.commit();
    let mut cursor = old.flow_cursor("/f").unwrap();
    assert_eq!(old.visit(&mut cursor, 1).unwrap().visited, 1);
    let position = old.flow_position("/f", &cursor).unwrap();
    let original = old.bound_ticket("/f/g/t", 1).unwrap();
    let mut new = old
        .pin_checkpoint()
        .unwrap()
        .image()
        .unwrap()
        .restore()
        .unwrap();
    assert_ne!(original, new.bound_ticket("/f/g/t", 1).unwrap());
    assert!(new.bound_ticket("/f/g/t", 2).is_err());
    assert!(new.flow_position("/f", &cursor).is_err());
    assert!(
        new.resume_flow("/pool", old.flow_position("/f", &cursor).unwrap())
            .is_err()
    );
    let mut after = new.resume_flow("/f", position).unwrap();
    let step = new.visit(&mut after, 10).unwrap();
    assert_eq!(step.visited, 2);
    assert_eq!(step.visited, old.visit(&mut cursor, 10).unwrap().visited);
    let done = new.flow_position("/f", &after).unwrap();
    let mut resumed = new.resume_flow("/f", done).unwrap();
    assert_eq!(new.visit(&mut resumed, 1).unwrap().visited, 0);
}

#[test]
fn reconstruction_validates_shape_counters_runtime_and_resource_totals() {
    let image = serde_json::to_value(active().pin_checkpoint().unwrap().image().unwrap()).unwrap();
    for (path, replacement) in [
        ("/revision", json!(0)),
        ("/last_generation", json!(1)),
        ("/last_attempt", json!(0)),
        ("/nodes/1/generation", json!(1)),
        ("/nodes/2/state/repeat", json!(20260131)),
        ("/nodes/3/depth", json!(9)),
        ("/nodes/3/state/credential/1", json!("")),
        ("/nodes/3/state/meters", json!([10])),
        ("/nodes/3/state/meters", json!([])),
        ("/nodes/3/spec/in_limits/0/node_path", json!("/missing")),
        ("/nodes/0/state/used", json!([1])),
    ] {
        let mut changed: Value = image.clone();
        *changed.pointer_mut(path).unwrap() = replacement;
        assert!(
            serde_json::from_value::<TreeImage>(changed)
                .unwrap()
                .restore()
                .is_err(),
            "{path}"
        );
    }
}

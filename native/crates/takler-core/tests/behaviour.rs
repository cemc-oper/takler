use serde_json::{Value, json};
use takler_core::{Engine, Report, Status};

fn build(flows: Value) -> Engine {
    let doc = json!({"kind":"takler.definition","schema_version":1,"root":{
        "name":"","type_id":"takler.bunch","flows":flows,"user_parameters":[{"name":"root","value":true}]
    }});
    Engine::new(serde_json::from_value(doc).unwrap()).unwrap()
}

#[test]
fn requeue_reopens_completed_ancestors_and_keeps_the_sibling_complete() {
    let mut e = build(json!([{"type_id":"takler.flow","name":"f","children":[
        {"type_id":"takler.container","name":"g","children":[{"type_id":"takler.task","name":"t"}]},
        {"type_id":"takler.task","name":"g2"}]}]));
    e.begin().unwrap();
    assert_eq!(e.scan().unwrap(), ["/f/g/t", "/f/g2"]);
    e.report("/f/g/t", 1, Report::Complete).unwrap();
    e.report("/f/g2", 2, Report::Complete).unwrap();
    assert_eq!(e.node("/f").unwrap().status(), Status::Complete);
    e.requeue_and_propagate("/f/g/t").unwrap();
    for path in ["/f", "/f/g", "/f/g/t"] {
        assert_eq!(e.node(path).unwrap().status(), Status::Queued, "{path}");
    }
    assert_eq!(e.node("/f/g2").unwrap().status(), Status::Complete);
    assert_eq!(
        e.subtree("/f/g")
            .unwrap()
            .iter()
            .map(|n| n.path())
            .collect::<Vec<_>>(),
        ["/f/g", "/f/g/t"]
    );
    assert_eq!(e.scan().unwrap(), ["/f/g/t"]);
}

#[test]
fn completion_waits_for_hidden_holders_and_only_then_advances_the_repeat() {
    use takler_core::{Control, SubtreeEffect, Update};
    let mut e = build(json!([{"type_id":"takler.flow","name":"f",
    "events":[{"name":"skip"}],"limits":[{"name":"pool","limit":1}],
    "children":[{"type_id":"takler.container","name":"g","complete_trigger":"/f:skip == set",
      "repeat":{"type_id":"takler.repeat.date","name":"DAY","start_date":"20280228","end_date":"20280229"},
      "children":[
        {"name":"busy","type_id":"takler.task","in_limits":[{"limit_name":"pool"}]},
        {"name":"failed","type_id":"takler.task","trigger":"/f:skip == set"}
    ]}]}]));
    e.manage_subtrees();
    e.begin().unwrap();
    assert_eq!(e.scan().unwrap(), ["/f/g/busy"]);
    e.control(
        "/f/g/failed",
        Control::Force {
            status: Status::Aborted,
            recursive: false,
        },
    )
    .unwrap();
    e.write_attribute(e.key("/f").unwrap(), Update::Event("skip", true))
        .unwrap();
    e.start_checks();
    assert!(e.scan().unwrap().is_empty());
    assert_eq!(
        e.take_checks(),
        [("/f/g".to_string(), "completion_wait", Some(true))]
    );
    assert!(e.take_subtree_effects().is_empty());
    assert_eq!(e.node("/f/g").unwrap().status(), Status::Aborted);
    assert_eq!(e.node("/f/g/busy").unwrap().status(), Status::Submitted);
    assert_eq!(e.usage("/f", "pool").unwrap().0, 1);
    e.report("/f/g/busy", 1, Report::Complete).unwrap();
    e.start_checks();
    assert!(e.scan().unwrap().is_empty());
    assert!(e.take_checks().is_empty()); // previous date's checks were dropped
    assert_eq!(
        e.take_subtree_effects(),
        [
            SubtreeEffect::Completed("/f/g".into()),
            SubtreeEffect::Repeated("/f/g".into())
        ]
    );
    assert_eq!(
        e.node("/f/g").unwrap().runtime().repeat_value(),
        Some(20280229)
    );
    assert_eq!(e.node("/f/g/busy").unwrap().execution().try_no, 0);
    assert_eq!(e.usage("/f", "pool").unwrap().0, 0);
    assert!(e.scan().unwrap().is_empty());
    assert_eq!(e.node("/f").unwrap().status(), Status::Complete);
    assert_eq!(
        e.take_subtree_effects(),
        [SubtreeEffect::Completed("/f/g".into())]
    );
    assert!(e.scan().unwrap().is_empty());
    assert!(e.take_subtree_effects().is_empty());
}

#[test]
fn retries_require_a_matching_terminal_failure_and_preserve_the_attempt_budget() {
    use takler_core::{Control, Dependency, Update};
    for limit in [Value::Null, json!(0), json!(-1), json!(65536), json!(true)] {
        let spec = json!({"name":"x","type_id":"takler.task","max_tries":limit});
        assert!(serde_json::from_value::<takler_core::Spec>(spec).is_err());
    }
    let mut e = build(json!([{"type_id":"takler.flow","name":"f","children":[
        {"type_id":"takler.task","name":"t","max_tries":2,"events":[{"name":"partial"}],
         "meters":[{"name":"count","min_value":2,"max_value":5}],"times":[{"time":"01:30"}]}]}]));
    let t = "/f/t";
    e.begin().unwrap();
    e.control(t, Control::Free(Dependency::Time)).unwrap();
    assert_eq!(e.scan().unwrap(), [t]);
    assert!(!e.retry_failed(t, 1).unwrap());
    e.update(t, 1, t, Update::Meter("count", 5)).unwrap();
    e.update(t, 1, t, Update::Event("partial", true)).unwrap();
    e.report(
        t,
        1,
        Report::Abort {
            reason: "one".into(),
        },
    )
    .unwrap();
    assert!(!e.retry_failed(t, 2).unwrap());
    assert!(e.retry_failed(t, 1).unwrap());
    assert!(!e.retry_failed(t, 1).unwrap());
    assert_eq!(e.node(t).unwrap().event("partial"), Some(false));
    assert_eq!(e.node(t).unwrap().meter("count"), Some(2));
    assert_eq!(e.scan().unwrap(), [t]);
    assert!(e.report(t, 1, Report::Complete).is_err());
    e.report(
        t,
        2,
        Report::Abort {
            reason: "two".into(),
        },
    )
    .unwrap();
    assert!(!e.retry_failed(t, 2).unwrap());
    assert_eq!(e.node("/f").unwrap().status(), Status::Aborted);
    assert!(e.scan().unwrap().is_empty());
}

#[test]
fn scope_and_order() {
    let mut e = build(json!([
        {"type_id":"takler.flow","name":"flow","user_parameters":[{"name":"x","value":1}],
        "children":[
            {"type_id":"takler.task","name":"start"},
            {"type_id":"takler.container","name":"group","trigger":"./start == complete","user_parameters":[{"name":"x","value":2}],
             "children":[{"type_id":"takler.task","name":"child","trigger":"../start == complete"}]}]},
        {"type_id":"takler.flow","name":"next","children":[{"type_id":"takler.task","name":"task","trigger":"/flow/group == complete"}]}
    ]));
    let path = "/flow/group/child";
    assert_eq!(
        e.find_relative(path, "../start").unwrap().path(),
        "/flow/start"
    );
    assert_eq!(e.find_relative(path, "/next/task").unwrap().generation(), 2);
    assert!(e.find_relative(path, "../../next/task").is_err());
    assert_eq!(
        e.parameter(path, "x").unwrap(),
        Some(&takler_core::Value::Integer(2))
    );
    assert_eq!(
        e.parameter("/flow/start", "x").unwrap(),
        Some(&takler_core::Value::Integer(1))
    );
    assert_eq!(
        e.parameter(path, "root").unwrap(),
        Some(&takler_core::Value::Bool(true))
    );
    e.begin().unwrap();
    assert_eq!(e.scan().unwrap(), ["/flow/start"]);
    e.report("/flow/start", 1, Report::Complete).unwrap();
    assert_eq!(e.scan().unwrap(), [path]);
    e.report(path, 2, Report::Complete).unwrap();
    assert_eq!(e.node("/flow").unwrap().status(), Status::Complete);
    assert_eq!(e.scan().unwrap(), ["/next/task"]);
}

#[test]
fn event_meter_and_completion() {
    use takler_core::Update;
    for event_first in [false, true] {
        let mut e = build(json!([{"type_id":"takler.flow","name":"f","children":[
            {"name":"source","type_id":"takler.task","events":[{"name":"ready"}],"meters":[{"name":"step","min_value":0,"max_value":100}]},
            {"name":"next","type_id":"takler.task","trigger":"./source:ready == set and ./source:step >= 50"},
            {"name":"skip","type_id":"takler.task","trigger":"./source == complete","complete_trigger":"./source:step >= 50 or ./source == aborted"}
        ]}]));
        e.begin().unwrap();
        assert_eq!(e.scan().unwrap(), ["/f/source"]);
        let update = |e: &mut Engine, v| e.update("/f/source", 1, "/f/source", v).unwrap();
        update(&mut e, Update::Meter("step", 49));
        if event_first {
            update(&mut e, Update::Event("ready", true));
        }
        assert!(e.scan().unwrap().is_empty());
        assert!(
            e.update("/f/source", 2, "/f/source", Update::Meter("step", 50))
                .is_err()
        );
        assert!(
            e.update("/f/source", 1, "/f/source", Update::Meter("step", 101))
                .is_err()
        );
        update(&mut e, Update::Meter("step", 50));
        if !event_first {
            assert!(e.scan().unwrap().is_empty());
            update(&mut e, Update::Event("ready", true));
        }
        assert_eq!(e.scan().unwrap(), ["/f/next"]);
        assert_eq!(e.node("/f/skip").unwrap().status(), Status::Complete);
        assert_eq!(e.node("/f/skip").unwrap().execution().try_no, 0);
    }
}

#[test]
fn deduplicate_reservations_across_flows_and_requeue_only_one_holder() {
    let mut e = build(json!([
        {"name":"shared","type_id":"takler.flow","limits":[{"name":"slots","limit":2}],
         "children":[{"name":"local","type_id":"takler.task","in_limits":[{"limit_name":"slots"}]}]},
        {"name":"use","type_id":"takler.flow","in_limits":[{"node_path":"/shared","limit_name":"slots","tokens":2}],
         "children":[{"name":"group","type_id":"takler.container",
         "children":[
             {"name":"one","type_id":"takler.task","in_limits":[{"node_path":"/shared","limit_name":"slots","tokens":1}]},
             {"name":"two","type_id":"takler.task"}]}]}
    ]));
    e.begin().unwrap();
    assert_eq!(e.scan().unwrap(), ["/shared/local", "/use/group/one"]);
    assert_eq!(e.usage("/shared", "slots").unwrap().0, 2);
    e.requeue("/use/group").unwrap();
    e.requeue("/use/group").unwrap();
    assert_eq!(
        e.usage("/shared", "slots").unwrap(),
        (1, vec!["/shared/local"])
    );
    assert_eq!(e.scan().unwrap(), ["/use/group/one"]);
    assert!(e.report("/use/group/one", 2, Report::Complete).is_err());
    e.report("/use/group/one", 3, Report::Complete).unwrap();
    assert!(e.scan().unwrap().is_empty());
    e.report("/shared/local", 1, Report::Complete).unwrap();
    assert_eq!(e.scan().unwrap(), ["/use/group/two"]);
    assert_eq!(
        e.usage("/shared", "slots").unwrap(),
        (2, vec!["/use/group/two"])
    );
}

#[test]
fn control_batch_is_ordered_and_force_checks_the_entire_subtree() {
    use takler_core::{Control::*, Dependency};
    let mut e = build(json!([{"type_id":"takler.flow","name":"f","children":[
        {"name":"a","type_id":"takler.task","events":[{"name":"ready"}]},
        {"name":"b","type_id":"takler.task","trigger":"./a:ready == set"}
    ]}]));
    e.control("/f", Suspend).unwrap();
    assert!(e.control("/f/a", Requeue).is_err());
    e.begin().unwrap();
    assert!(e.scan().unwrap().is_empty());
    let results = e.batch(&["/f", "/bad", "/f/a"], Resume);
    assert!(results[0].is_ok() && results[1].is_err() && results[2].is_ok());
    e.halt(true);
    assert!(e.scan().unwrap().is_empty());
    assert!(e.control("/f/b", Run { force: true }).is_err());
    e.halt(false);
    assert_eq!(e.scan().unwrap(), ["/f/a"]);
    assert!(
        e.control(
            "/f",
            Force {
                status: Status::Active,
                recursive: true
            }
        )
        .is_err()
    );
    assert_eq!(e.node("/f/a").unwrap().status(), Status::Submitted);
    e.control("/f/b", Free(Dependency::Trigger)).unwrap();
    assert_eq!(e.scan().unwrap(), ["/f/b"]);
    e.control("/f/b", Requeue).unwrap();
    assert!(e.scan().unwrap().is_empty());
    e.control("/f/a:ready", ForceEvent(true)).unwrap();
    assert_eq!(e.scan().unwrap(), ["/f/b"]);
    e.control(
        "/f",
        Force {
            status: Status::Queued,
            recursive: true,
        },
    )
    .unwrap();
    assert!(
        e.nodes()
            .all(|n| n.status() == Status::Queued && n.execution().attempt.is_none())
    );
    e.control("/f/b", Run { force: false }).unwrap();
    assert_eq!(e.node("/f/b").unwrap().execution().try_no, 2);
}

#[test]
fn minute_latch_and_leap_day_rollover() {
    use takler_core::{Control, Dependency, Value::Integer};
    let mut e = build(json!([{"type_id":"takler.flow","name":"f",
        "limits":[{"name":"slot","limit":1}],
        "repeat":{"type_id":"takler.repeat.date","name":"YMD","start_date":"20280228","end_date":"20280301"},
        "children":[{"name":"work","type_id":"takler.task","times":[{"time":"09:10"}],"in_limits":[{"limit_name":"slot"}]}]
    }]));
    let task = "/f/work";
    e.update_calendar("/f", 9, 10).unwrap();
    e.begin().unwrap();
    e.update_calendar("/f", 9, 11).unwrap();
    assert!(e.scan().unwrap().is_empty());
    e.control("/f", Control::Suspend).unwrap();
    e.update_calendar("/f", 9, 10).unwrap();
    e.update_calendar("/f", 9, 11).unwrap();
    e.control("/f", Control::Resume).unwrap();
    for (i, date) in [20280228, 20280229, 20280301].into_iter().enumerate() {
        assert_eq!(e.parameter(task, "YMD").unwrap(), Some(&Integer(date)));
        if i > 0 {
            assert!(e.scan().unwrap().is_empty());
            e.control(task, Control::Free(Dependency::Time)).unwrap();
        }
        assert_eq!(e.scan().unwrap(), [task]);
        assert_eq!(e.node(task).unwrap().execution().try_no, 1);
        e.report(task, i as u64 + 1, Report::Complete).unwrap();
        assert_eq!(e.usage("/f", "slot").unwrap().0, 0);
    }
    assert_eq!(e.node("/f").unwrap().status(), Status::Complete);
    e.requeue("/f").unwrap();
    assert_eq!(e.parameter(task, "YMD").unwrap(), Some(&Integer(20280228)));
}

#[test]
fn replacement_rebinds_external_references_atomically() {
    use takler_core::Control;
    let mut e = build(
        json!([{"type_id":"takler.flow","name":"a","children":[{"name":"first","type_id":"takler.task"}]}]),
    );
    e.begin().unwrap();
    let spec = |name: &str| {
        serde_json::from_value(json!({"type_id":"takler.flow","name":"a","children":[{"name":name,"type_id":"takler.task"}]})).unwrap()
    };
    e.load(serde_json::from_value(json!({"type_id":"takler.flow","name":"b","children":[{"name":"last","type_id":"takler.task","trigger":"/a/first == complete"}]})).unwrap()).unwrap();
    assert_eq!(e.scan().unwrap(), ["/a/first"]);
    assert!(e.replace("/a", spec("first")).is_err());
    e.report("/a/first", 1, Report::Complete).unwrap();
    assert!(e.scan().unwrap().is_empty());
    e.begin_flow("/b").unwrap();
    assert!(e.replace("/a", spec("missing")).is_err());
    assert_eq!(e.node("/a/first").unwrap().status(), Status::Complete);
    assert_eq!(e.scan().unwrap(), ["/b/last"]);
    e.control("/a", Control::Suspend).unwrap();
    e.replace("/a", spec("first")).unwrap();
    assert!(e.node("/a").unwrap().suspended());
    assert!(e.scan().unwrap().is_empty());
    assert_ne!(e.node("/a/first").unwrap().generation(), 1);
    assert!(e.report("/a/first", 1, Report::Complete).is_err());
    e.report("/b/last", 2, Report::Complete).unwrap();
    e.control("/a", Control::Resume).unwrap();
    assert_eq!(e.scan().unwrap(), ["/a/first"]);
    assert_eq!(e.node("/a/first").unwrap().execution().attempt, Some(3));
}

#[test]
fn commit_tracks_admission_independently_of_public_revisions() {
    use takler_core::{Update, Value as Scalar};
    let mut e = build(
        json!([{"name":"f","type_id":"takler.flow","limits":[{"name":"slots","limit":1}],
        "children":[{"type_id":"takler.task","name":"job","events":[{"name":"ok"}],"meters":[{"name":"step","min_value":0,"max_value":2}],
        "in_limits":[{"limit_name":"slots"}],"repeat":{"name":"DAY","type_id":"takler.repeat.date","start_date":"20261001","end_date":"20261002"}}]}]),
    );
    let now = "2026-10-01T09:00:00";
    e.begin_at(None, false, now, now).unwrap();
    assert!(e.commit().unwrap().scheduling.definition);
    e.tick("/f", "2026-10-01T09:00:20").unwrap();
    assert!(!e.commit().unwrap().scheduling.state);
    let key = e.key("/f/job").unwrap();
    e.set_local_field(key, "meter", 0, Scalar::Integer(0))
        .unwrap();
    assert!(!e.commit().unwrap().scheduling.state);
    assert_eq!(e.scan().unwrap(), ["/f/job"]);
    let batch = e.commit().unwrap();
    assert!(batch.scheduling.state && !batch.scheduling.limit_free);
    assert!(batch.changes.iter().any(|c| c.path == "/f"));
    for item in [Update::Event("ok", true), Update::Meter("step", 2)] {
        e.update("/f/job", 1, "/f/job", item).unwrap();
        assert!(e.commit().unwrap().scheduling.state);
    }
    e.update("/f/job", 1, "/f/job", Update::Event("ok", true))
        .unwrap();
    assert!(e.commit().is_none());
    e.report("/f/job", 1, Report::Complete).unwrap();
    let batch = e.commit().unwrap();
    assert!(batch.scheduling.limit_free && batch.scheduling.state);
    assert_eq!(e.node("/f/job").unwrap().status(), Status::Queued);
    e.halt(true);
    assert!(e.commit().unwrap().scheduling.service);
    e.halt(true);
    assert!(e.commit().is_none());
    e.load(serde_json::from_value(json!({"type_id":"takler.flow","name":"next"})).unwrap())
        .unwrap();
    assert!(e.commit().unwrap().scheduling.definition);
}

use serde_json::{Value, json};
use takler_core::{Engine, Report, Status};

fn build(flows: Value) -> Engine {
    let doc = json!({"kind":"takler.definition","schema_version":1,"root":{
        "name":"","type_id":"takler.bunch","flows":flows,"user_parameters":[{"name":"root","value":true}]
    }});
    Engine::new(serde_json::from_value(doc).unwrap()).unwrap()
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
    assert_eq!(e.scan(), ["/flow/start"]);
    e.report("/flow/start", 1, Report::Complete).unwrap();
    assert_eq!(e.scan(), [path]);
    e.report(path, 2, Report::Complete).unwrap();
    assert_eq!(e.node("/flow").unwrap().status(), Status::Complete);
    assert_eq!(e.scan(), ["/next/task"]);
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
        assert_eq!(e.scan(), ["/f/source"]);
        let update = |e: &mut Engine, v| e.update("/f/source", 1, "/f/source", v).unwrap();
        update(&mut e, Update::Meter("step", 49));
        if event_first {
            update(&mut e, Update::Event("ready", true));
        }
        assert!(e.scan().is_empty());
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
            assert!(e.scan().is_empty());
            update(&mut e, Update::Event("ready", true));
        }
        assert_eq!(e.scan(), ["/f/next"]);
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
    assert_eq!(e.scan(), ["/shared/local", "/use/group/one"]);
    assert_eq!(e.usage("/shared", "slots").unwrap().0, 2);
    e.requeue("/use/group").unwrap();
    e.requeue("/use/group").unwrap();
    assert_eq!(
        e.usage("/shared", "slots").unwrap(),
        (1, vec!["/shared/local"])
    );
    assert_eq!(e.scan(), ["/use/group/one"]);
    assert!(e.report("/use/group/one", 2, Report::Complete).is_err());
    e.report("/use/group/one", 3, Report::Complete).unwrap();
    assert!(e.scan().is_empty());
    e.report("/shared/local", 1, Report::Complete).unwrap();
    assert_eq!(e.scan(), ["/use/group/two"]);
    assert_eq!(
        e.usage("/shared", "slots").unwrap(),
        (2, vec!["/use/group/two"])
    );
}

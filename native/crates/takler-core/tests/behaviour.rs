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

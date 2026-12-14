use serde_json::{Value, json};
use takler_core::{Definition, Engine, Kind, Report, Status};

fn document(flows: Value) -> Definition {
    serde_json::from_value(json!({"kind":"takler.definition", "schema_version":1,
        "root":{"name":"demo","type_id":"takler.bunch","flows":flows}}))
    .unwrap()
}

#[test]
fn empty_bunch_and_ordered_forest() {
    let mut e = Engine::new(document(json!([]))).unwrap();
    assert_eq!(e.bunch().name, "demo");
    assert_eq!(e.bunch_status(), Status::Unknown);
    assert_eq!(e.flows().count(), 0);
    assert!(e.scan().unwrap().is_empty());
    for flow in document(json!([
        {"type_id":"takler.flow","name":"z","children":[
            {"name":"g","type_id":"takler.container","children":[
                {"name":"c","type_id":"takler.task"}]},
            {"name":"b","type_id":"takler.task"}]},
        {"type_id":"takler.flow","name":"a"}]))
    .root
    .flows
    {
        e.load(flow).unwrap();
    }
    assert_eq!(e.bunch().name, "demo");
    assert_eq!(e.nodes().count(), 5);
    assert_eq!(e.flows().map(|n| n.name()).collect::<Vec<_>>(), ["z", "a"]);
    assert_eq!(
        e.children("/z")
            .unwrap()
            .map(|n| n.name())
            .collect::<Vec<_>>(),
        ["g", "b"]
    );
    assert_eq!(e.parent("/z/g/c").unwrap().unwrap().path(), "/z/g");
    assert!(e.parent("/z").unwrap().is_none());
    assert_eq!(e.bunch_status(), Status::Unknown);
    e.begin_flow("/z").unwrap();
    assert_eq!(e.bunch_status(), Status::Queued);
    assert_eq!(e.scan().unwrap(), ["/z/g/c", "/z/b"]);
    assert_eq!(e.bunch_status(), Status::Submitted);
}

#[test]
fn shell_and_registered_leaf_keep_their_identity() {
    let mut def = document(json!([
        {"type_id":"takler.flow","type_data":{},"name":"f","children":[
            {"name":"s","type_id":"takler.shell","type_data":{},"script_path":"s.takler"},
            {"name":"x","type_id":"takler.task"}]}]));
    let child = &mut def.root.flows[0].children[1];
    assert!(child.register("takler.forged".into(), vec![]).is_err());
    child
        .register("example.marker".into(), b"checked".to_vec())
        .unwrap();
    let mut e = Engine::new(def).unwrap();
    let shell = e.node("/f/s").unwrap();
    assert_eq!(shell.kind(), Kind::Shell);
    assert_eq!(shell.attributes().script_path.as_deref(), Some("s.takler"));
    let ext = e
        .node("/f/x")
        .unwrap()
        .attributes()
        .extension
        .as_ref()
        .unwrap();
    assert_eq!(ext.type_id, "example.marker");
    assert_eq!(ext.data, b"checked");
    e.begin().unwrap();
    assert_eq!(e.scan().unwrap(), ["/f/s", "/f/x"]);
    e.report("/f/s", 1, Report::Complete).unwrap();
    e.report("/f/x", 2, Report::Complete).unwrap();
    assert_eq!(e.bunch_status(), Status::Complete);
}

#[test]
fn raw_definition_cannot_register_code_or_smuggle_payloads() {
    for bad in [
        json!({"name":"x","type_id":"example.marker"}),
        json!({"name":"x","type_id":"takler.task","type_data":{"tag":"x"}}),
        json!({"name":"x","type_id":"takler.task","extension":{"type_id":"example.marker"}}),
    ] {
        assert!(serde_json::from_value::<takler_core::Spec>(bad).is_err());
    }
    let mut doc = document(json!([]));
    doc.root.name = "/bad".into();
    assert!(Engine::new(doc).is_err());
    assert!(Engine::new(document(json!([{"name":"a","type_id":"takler.flow","children":[
      {"name":"b","type_id":"takler.shell","children":[{"name":"x","type_id":"takler.task"}]}
    ]}]))).is_err());
}

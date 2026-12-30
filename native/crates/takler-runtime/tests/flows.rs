//! Cross-flow commands are one mutation of the service owner.
use serde_json::{Value, json};
use takler_core::Error;
use takler_runtime::{Moment, Service};

fn command(service: &mut Service, request: Value) -> Result<Value, Error> {
    let request = serde_json::from_value(request).unwrap();
    service.command(request, false, Moment::default())
}

fn status(service: &mut Service) -> Value {
    command(service, json!({"op":"status"})).unwrap()
}

fn flow(name: &str) -> Value {
    json!({
        "flow":{"name":name, "type_id":"takler.flow",
                "children":[{"name":"task", "type_id":"takler.task"}]},
        "actions":[[format!("/{name}/task"), {"kind":"inline"}]]
    })
}

#[test]
fn load_many_publishes_one_unstarted_forest_in_argument_order() {
    let mut s = Service::new(0, 0).unwrap();
    let mut first = flow("z");
    let mut second = flow("a");
    first["flow"]["children"][0]["trigger"] = json!("/a/task == complete");
    first["flow"]["limits"] = json!([{"name":"slot","limit":1}]);
    second["flow"]["children"][0]["in_limits"] = json!([{"node_path":"/z","limit_name":"slot"}]);
    let before = status(&mut s);
    for doc in [&first, &second] {
        assert!(command(&mut s, json!({"op":"load","document":doc})).is_err());
    }
    let batch = json!({"op":"load_many","documents":[first,second]});
    let handles = command(&mut s, batch).unwrap();
    assert_eq!(handles[0]["path"], "/z");
    assert_eq!(handles[1]["path"], "/a");
    let after = status(&mut s);
    assert_eq!(after["revision"], before["revision"].as_u64().unwrap() + 1);
    assert_eq!(after["epoch"], before["epoch"].as_u64().unwrap() + 1);
    assert_eq!(after["flows"][0]["handle"], handles[1]);
    assert_eq!(after["flows"][1]["handle"], handles[0]);
    for run in after["flows"].as_array().unwrap() {
        assert_eq!(run["handle"]["run"], 0);
        assert_eq!(run["state"], "loaded");
    }
    assert!(!s.pending() && !s.busy());
}

#[test]
fn a_bad_last_document_leaves_no_prefix_or_generation_gap() {
    let mut s = Service::new(0, 0).unwrap();
    command(&mut s, json!({"op":"load","document":flow("old")})).unwrap();
    let before = status(&mut s);
    let mut bad_binding = flow("b");
    bad_binding["actions"][0][0] = json!("/b/other");
    let mut bad_trigger = flow("b");
    bad_trigger["flow"]["children"][0]["trigger"] = json!("/a/missing == complete");
    for bad in [bad_binding, bad_trigger, flow("a"), flow("old")] {
        let batch = json!({"op":"load_many","documents":[flow("a"),bad]});
        assert!(command(&mut s, batch).is_err());
        assert_eq!(status(&mut s), before);
    }
    let handle = command(&mut s, json!({"op":"load","document":flow("a")})).unwrap();
    assert!(handle["generation"].as_str().unwrap().ends_with("-2"));
}

#[test]
fn load_many_checks_bounds_and_allows_no_implicit_replacements() {
    let mut s = Service::new(0, 0).unwrap();
    let caps = command(&mut s, json!({"op":"capabilities","tasks":[]})).unwrap();
    let max = caps["limits"]["flows_per_batch"].as_u64().unwrap() as usize;
    let mut docs: Vec<_> = (0..=max).map(|i| flow(&format!("f{i}"))).collect();
    let load = |items: &[Value]| json!({"op":"load_many","documents":items});
    assert!(command(&mut s, load(&[])).is_err());
    assert!(command(&mut s, load(&docs)).is_err());
    assert!(status(&mut s)["flows"].as_array().unwrap().is_empty());
    docs.pop();
    let handles = command(&mut s, load(&docs)).unwrap();
    assert_eq!(handles.as_array().unwrap().len(), max);
    let mut request = load(&docs[..1]);
    request["replace"] = handles[0].clone();
    assert!(serde_json::from_value::<takler_runtime::Request>(request).is_err());
}

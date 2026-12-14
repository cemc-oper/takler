use serde_json::{Value, json};
use takler_core::{Engine, Spec, Status};

fn spec(value: Value) -> Spec {
    serde_json::from_value(value).unwrap()
}
fn base() -> Engine {
    Engine::new(serde_json::from_value(json!({
        "kind":"takler.definition","schema_version":1,"root":{"type_id":"takler.flow","name":"base",
        "limits":[{"name":"l","limit":1}],"children":[
          {"type_id":"takler.container","name":"g"},
          {"type_id":"takler.task","name":"run","in_limits":[{"limit_name":"l"}]}]}
    })).unwrap()).unwrap()
}

#[test]
fn failed_append_leaves_no_index_or_holder_changes() {
    let mut e = base();
    e.begin().unwrap();
    assert_eq!(e.scan().unwrap(), ["/base/run"]);
    let holder = e.key("/base/run").unwrap();
    let valid = spec(json!({"name":"ok","type_id":"takler.flow"}));
    for bad in [
        json!({"name":"base","type_id":"takler.flow"}),
        json!({"name":"f","type_id":"takler.flow","children":[{"name":"x","type_id":"takler.task","times":[{"time":"25:00"}]}]}),
        json!({"name":"f","type_id":"takler.flow","trigger":"/absent == complete"}),
        json!({"name":"f","type_id":"takler.flow","in_limits":[{"limit_name":"missing"}]}),
        json!({"name":"f","type_id":"takler.flow","children":[{"name":"a","type_id":"takler.task"},{"name":"a","type_id":"takler.task"}]}),
    ] {
        assert!(e.load_many(vec![valid.clone(), spec(bad)]).is_err());
        for missing in ["/ok", "/f", "/f/x", "/f/a"] {
            assert!(e.key(missing).is_err());
        }
        assert_eq!(e.nodes().count(), 3);
        assert_eq!(e.lookup(holder).unwrap().execution().attempt, Some(1));
        assert_eq!(e.usage("/base", "l").unwrap(), (1, vec!["/base/run"]));
    }
    assert!(e.delete_child(holder).is_err());
    assert!(e.delete_flow("/base").is_err());
    e.load(valid).unwrap();
    assert!(!e.begun("/ok").unwrap());
    assert_eq!(e.node("/ok").unwrap().generation(), 2);
}

#[test]
fn local_edits_and_export_have_the_same_shape_as_complete_definition() {
    let mut e = base();
    let parent = e.key("/base/g").unwrap();
    let sibling = e.key("/base/run").unwrap();
    let child = spec(json!({"name":"x","type_id":"takler.task"}));
    let old = e.append_child(parent, child.clone()).unwrap();
    assert!(e.append_child(parent, child.clone()).is_err());
    let key = e.replace_child(old, child.clone()).unwrap();
    assert_ne!(old, key);
    assert!(e.lookup(old).is_err());
    assert_eq!(
        e.lookup(key).unwrap().generation(),
        e.lookup(parent).unwrap().generation()
    );
    assert_eq!(e.lookup(key).unwrap().status(), Status::Unknown);
    let flow = e.definition("/base").unwrap();
    let mut other = base();
    other.delete_flow("/base").unwrap();
    other.load(flow).unwrap();
    assert!(
        e.nodes()
            .map(|n| n.path())
            .eq(other.nodes().map(|n| n.path()))
    );
    e.begin().unwrap();
    other.begin().unwrap();
    assert_eq!(e.scan().unwrap(), other.scan().unwrap());
    e.requeue("/base/g").unwrap();
    e.delete_child(key).unwrap();
    assert!(e.lookup(key).is_err());
    assert_eq!(e.lookup(sibling).unwrap().status(), Status::Submitted);
    assert_eq!(e.usage("/base", "l").unwrap(), (1, vec!["/base/run"]));
    assert_eq!(e.children("/base/g").unwrap().count(), 0);
}

#[test]
fn batch_can_reference_later_siblings_and_invalid_removal_is_atomic() {
    let mut e = base();
    let first = spec(json!({"name":"a","type_id":"takler.flow","trigger":"/b/t == complete"}));
    let last = spec(
        json!({"name":"b","type_id":"takler.flow","children":[{"name":"t","type_id":"takler.task"}]}),
    );
    assert!(e.load(first.clone()).is_err());
    e.load_many(vec![first, last]).unwrap();
    let k = e.key("/b/t").unwrap();
    assert!(e.delete_child(k).is_err());
    assert!(e.delete_flow("/b").is_err());
    assert_eq!(e.key("/b/t").unwrap(), k);
    e.delete_flow("/a").unwrap();
    e.delete_child(k).unwrap();
    assert_eq!(
        e.flows().map(|n| n.name()).collect::<Vec<_>>(),
        ["base", "b"]
    );
}

#[test]
fn generated_load_preserves_attempts_and_registers_one_suffix() {
    let mut e = base();
    e.begin().unwrap();
    assert_eq!(e.scan().unwrap(), ["/base/run"]);
    e.commit();
    let previous = e.pin_runtime().unwrap();
    let holder = e.key("/base/run").unwrap();
    let next = spec(json!({"type_id":"takler.flow","name":"next","children":[
        {"type_id":"takler.task","name":"t","trigger":"/base/run == complete",
         "in_limits":[{"limit_name":"l","node_path":"/base"}]}
    ]}));
    assert!(e.load_generated(next.clone(), "").is_err());
    assert!(e.commit().is_none());
    assert!(e.load_generated(next.clone(), "host-generation").unwrap());
    let batch = e.commit().unwrap();
    assert_eq!(batch.changes.len(), 1);
    assert_eq!(batch.changes[0].path, "/next");
    assert!(e.load_generated(next, "duplicate").is_err());
    assert!(e.commit().is_none());
    assert!(previous.node("/next").is_none());
    let current = e.pin_runtime().unwrap();
    let flow = &current.node("/next").unwrap().runtime;
    let task = &current.node("/next/t").unwrap().runtime;
    assert_eq!(task.task_generation.as_deref(), Some("host-generation"));
    assert_eq!(
        flow.flow_state.as_ref().unwrap().definition_generation,
        task.task_generation
    );
    assert_eq!(e.lookup(holder).unwrap().execution().attempt, Some(1));
    assert_eq!(e.usage("/base", "l").unwrap(), (1, vec!["/base/run"]));
}

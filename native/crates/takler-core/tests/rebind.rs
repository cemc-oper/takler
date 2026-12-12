use serde_json::json;
use takler_core::{Engine, Error, Source, Spec};

const PRODUCER: &str = "/p/source";
const CONSUMER: &str = "/q/next";

fn input() -> Engine {
    Engine::new(serde_json::from_value(json!({"kind":"takler.definition","schema_version":1,
        "root":{"name":"","type_id":"takler.bunch","flows":[
            {"name":"p","type_id":"takler.flow","children":[
                {"name":"source","type_id":"takler.task","events":[{"name":"ok","initial_value":true}]}]},
            {"name":"q","type_id":"takler.flow","children":[
                {"name":"next","type_id":"takler.task","trigger":"/p/source:ok == set",
                 "complete_trigger":"/p/source == complete"}]}
        ]}
    })).unwrap()).unwrap()
}
fn producer() -> Spec {
    serde_json::from_value(json!({"name":"p","type_id":"takler.flow","children":[
        {"name":"padding","type_id":"takler.task"},
        {"name":"source","type_id":"takler.task","meters":[
            {"name":"other","min_value":0,"max_value":1},{"name":"ok","min_value":0,"max_value":1}]}
    ]}))
    .unwrap()
}

#[test]
fn inbound_references_are_revalidated_atomically_and_resolve_the_new_attribute() {
    let mut e = input();
    let consumer = e.key(CONSUMER).unwrap();
    let old = e.key(PRODUCER).unwrap();
    let before = e.bindings(CONSUMER, false).unwrap();
    assert_eq!(before[0].target, old);
    assert_eq!(before[0].source, Source::Event(0));
    let mut bad = producer();
    bad.children[1].meters.pop();
    for invalid in [bad, {
        let mut candidate = producer();
        candidate.children.remove(1);
        candidate
    }] {
        assert!(
            matches!(e.replace("/p",invalid),Err(Error::Definition{path,..}) if path==CONSUMER)
        );
        assert!(e.delete_flow("/p").is_err());
        assert_eq!(before, e.bindings(CONSUMER, false).unwrap());
        assert!(e.evaluate_trigger(CONSUMER, false).unwrap());
        assert!(e.commit().is_none());
    }
    e.replace("/p", producer()).unwrap();
    let source = e.key(PRODUCER).unwrap();
    assert_ne!(source, old);
    assert!(e.lookup(old).is_err());
    assert_eq!(e.key(CONSUMER).unwrap(), consumer);
    for complete in [false, true] {
        let binding = e.bindings(CONSUMER, complete).unwrap()[0];
        assert_eq!(binding.target, source);
        assert_eq!(
            binding.source,
            if complete {
                Source::Status
            } else {
                Source::Meter(1)
            }
        );
    }
    assert!(!e.evaluate_trigger(CONSUMER, false).unwrap());
}

#[test]
fn lazy_local_expressions_remain_lazy_and_bound_ones_prevent_invalid_edits() {
    let mut e = input();
    let x = e.key(CONSUMER).unwrap();
    let text = "./future == complete";
    e.set_local_trigger(x, Some(text.into()), false, false)
        .unwrap();
    e.set_local_trigger(x, Some("bad".into()), true, false)
        .unwrap();
    e.replace("/p", producer()).unwrap();
    assert_eq!(
        e.definition(CONSUMER).unwrap().trigger.as_deref(),
        Some(text)
    );
    let task: Spec =
        serde_json::from_value(json!({"name":"future","type_id":"takler.task"})).unwrap();
    let first = e.append_child(e.key("/q").unwrap(), task.clone()).unwrap();
    assert_eq!(e.bindings(CONSUMER, false).unwrap()[0].target, first);
    assert!(matches!(
        e.evaluate_trigger(CONSUMER, true),
        Err(Error::Definition {
            reason: "expression_syntax",
            ..
        })
    ));
    assert!(e.delete_child(first).is_err());
    assert_eq!(e.bindings(CONSUMER, false).unwrap()[0].target, first);
    let fresh = e.replace_child(first, task).unwrap();
    assert!(e.lookup(first).is_err());
    assert_eq!(e.bindings(CONSUMER, false).unwrap()[0].target, fresh);
    e.set_local_trigger(x, Some("/p/source == complete".into()), false, false)
        .unwrap();
    e.delete_child(fresh).unwrap();
    // Structural changes must not silently widen local scope.
    assert!(e.bindings(CONSUMER, false).is_err());
}

#[test]
fn an_incoming_flow_cannot_resolve_a_missing_path_on_its_predecessor() {
    let mut e = input();
    e.delete_flow("/q").unwrap();
    let old = e.key(PRODUCER).unwrap();
    let mut p = producer();
    p.children.pop();
    p.children[0].trigger = Some("/p/source == complete".into());
    assert!(e.replace("/p", p).is_err());
    assert_eq!(e.key(PRODUCER).unwrap(), old);
    let original = e.definition("/p").unwrap();
    e.delete_flow("/p").unwrap();
    e.load(original).unwrap();
    assert!(e.lookup(old).is_err());
    assert_ne!(e.key(PRODUCER).unwrap(), old);
}

use serde_json::json;
use takler_core::{Control, Engine, Spec};
fn flow(name: &str, count: u32) -> Spec {
    serde_json::from_value(json!({"type_id":"takler.flow","name":name,"children":
        (0..count).map(|i|json!({"type_id":"takler.task","name":i.to_string()})).collect::<Vec<_>>()})).unwrap()
}
fn engine() -> Engine {
    Engine::new(
        serde_json::from_value(json!({"kind":"takler.definition","schema_version":1,
        "root":{"type_id":"takler.bunch","name":""}}))
        .unwrap(),
    )
    .unwrap()
}
fn audit(e: &Engine) {
    use std::collections::HashSet;
    let mut keys = HashSet::new();
    for n in e.nodes() {
        let key = e.key(n.path()).unwrap();
        assert!(keys.insert(key));
        assert!(std::ptr::eq(e.lookup(key).unwrap(), n));
        assert!(std::ptr::eq(e.node(n.path()).unwrap(), n));
    }
}

#[test]
fn handles_survive_reindexing_but_never_retarget() {
    let mut e = engine();
    e.load(flow("f", 1)).unwrap();
    e.load(flow("g", 2)).unwrap();
    let f = e.key("/f/0").unwrap();
    let g = e.key("/g/1").unwrap();
    e.replace("/f", flow("f", 11)).unwrap();
    audit(&e);
    assert!(e.control_key(f, Control::Suspend).is_err());
    assert!(!e.node("/f/0").unwrap().suspended());
    e.control_key(g, Control::Suspend).unwrap();
    assert!(e.node("/g/1").unwrap().suspended());
    e.delete_flow("/f").unwrap();
    assert!(e.node("/f").is_err());
    assert_eq!(g, e.key("/g/1").unwrap());
    let old_gen = e.lookup(g).unwrap().generation();
    e.delete_flow("/g").unwrap();
    assert!(e.lookup(g).is_err());
    e.load(flow("g", 2)).unwrap();
    assert!(e.control_key(g, Control::Resume).is_err());
    assert!(e.node("/g/1").unwrap().generation() > old_gen);
    audit(&e);
}

#[test]
fn same_layout_on_another_instance_and_failed_edit() {
    let mut a = engine();
    let mut b = engine();
    a.load(flow("same", 3)).unwrap();
    b.load(flow("same", 3)).unwrap();
    let handle = a.key("/same/1").unwrap();
    assert!(b.control_key(handle, Control::Suspend).is_err());
    let mut broken = flow("same", 3);
    broken.children[1].name = "0".into();
    assert!(a.replace("/same", broken).is_err());
    assert_eq!(a.key("/same/1").unwrap(), handle);
    a.control_key(handle, Control::Suspend).unwrap();
    assert!(a.lookup(handle).unwrap().suspended());
    assert!(!b.node("/same/1").unwrap().suspended());
    audit(&a);
    audit(&b);
}

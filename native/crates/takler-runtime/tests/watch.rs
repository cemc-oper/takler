//! A watch never lets an acknowledgement install an unseen later version.
use serde_json::{Value, json};
use takler_runtime::{Endpoint, Runtime};

fn cmd(c: &Endpoint, v: Value) -> Value {
    c.request(&serde_json::to_vec(&v).unwrap()).unwrap().value
}

fn watch(c: &Endpoint, scope: Value, limit: usize) -> Value {
    cmd(
        c,
        json!({"op":"open_watch","scope":scope,"ttl_ms":60000,"max_paths":limit}),
    )["token"]
        .clone()
}

fn read(c: &Endpoint, t: &Value, item: Value) -> Value {
    cmd(c, json!({"op":"watch","token":t,"read":item}))
}

fn poll(c: &Endpoint, t: &Value, after: &Value) -> Value {
    read(c, t, json!({"kind":"poll","after":after}))
}

fn ack(c: &Endpoint, t: &Value, batch: &Value) -> Value {
    read(c, t, json!({"kind":"ack","batch":batch}))["after"].clone()
}

fn first(c: &Endpoint, t: &Value, batch: &Value) -> Value {
    read(
        c,
        t,
        json!({"kind":"page","batch":batch,"start":0,"limit":1}),
    )
}

fn refused(c: &Endpoint, t: &Value, r: Value) {
    let v = json!({"op":"watch","token":t,"read":r});
    assert!(c.request(&serde_json::to_vec(&v).unwrap()).is_err());
}

fn flow(c: &Endpoint, name: &str) -> Value {
    cmd(
        c,
        json!({"op":"load","document":{
        "flow":{"type_id":"takler.flow","name":name,"children":[{"name":"t","type_id":"takler.task"}]},
        "actions":[[format!("/{name}/t"),{"kind":"inline"}]]}}),
    )
}

#[test]
fn initial_and_delta_pages_stay_immutable_until_an_exact_ack() {
    let owner = Runtime::start(0, 0).unwrap();
    let c = owner.endpoint();
    let a = flow(&c, "a");
    flow(&c, "ab");
    let reader = watch(&c, a.clone(), 2);
    let initial = poll(&c, &reader, &Value::Null);
    let original = first(&c, &reader, &initial["batch"]);
    assert_eq!(original["rows"][0]["path"], "/a");
    cmd(&c, json!({"op":"suspend","path":"/a/t"}));
    cmd(&c, json!({"op":"suspend","path":"/ab/t"}));
    assert_eq!(initial, poll(&c, &reader, &Value::Null));
    refused(&c, &reader, json!({"kind":"ack","batch":"future"}));
    let baseline = ack(&c, &reader, &initial["batch"]);
    assert_eq!(baseline, ack(&c, &reader, &baseline));
    refused(
        &c,
        &reader,
        json!({"kind":"page","batch":baseline,"start":0,"limit":1}),
    );
    refused(&c, &reader, json!({"kind":"poll"}));
    let batch = poll(&c, &reader, &baseline);
    assert_eq!(batch["initial"], false);
    assert_eq!(batch["changed"], 1);
    let page = first(&c, &reader, &batch["batch"]);
    assert_eq!(page["rows"][0]["path"], "/a/t");
    assert_eq!(page["rows"][0]["suspended"], true);
    assert!(page["hints"][0]["observation"].is_boolean());
    cmd(&c, json!({"op":"resume","path":"/a/t"}));
    assert_eq!(ack(&c, &reader, &baseline), baseline);
    assert_eq!(page, first(&c, &reader, &batch["batch"]));
    let after = ack(&c, &reader, &batch["batch"]);
    let next = poll(&c, &reader, &after);
    assert_eq!(
        first(&c, &reader, &next["batch"])["rows"][0]["suspended"],
        false
    );
    let cursor = ack(&c, &reader, &next["batch"]);
    cmd(&c, json!({"op":"resume","path":"/ab/t"}));
    assert_eq!(poll(&c, &reader, &cursor)["state"], "unchanged");
    cmd(&c, json!({"op":"halt"}));
    let stop = poll(&c, &reader, &cursor);
    assert_eq!(stop["service_changed"], true);
    assert_eq!(stop["service"]["running"], false);
    assert_eq!(stop["changed"], 0);
    assert_eq!(first(&c, &reader, &stop["batch"])["rows"], json!([]));
    cmd(&c, json!({"op":"begin","definition":a}));
    assert_eq!(
        first(&c, &reader, &stop["batch"])["reason"],
        "scope_changed"
    );
    assert_eq!(cmd(&c, json!({"op":"close_watch","token":reader})), true);
    assert!(cmd(&c, json!({"op":"status"}))["watches"]["history"].is_null());
    owner.close().unwrap();
}

#[test]
fn a_slow_reader_cannot_reset_another_or_silently_install_a_replacement() {
    let owner = Runtime::start(0, 0).unwrap();
    let c = owner.endpoint();
    let a = flow(&c, "a");
    let slow = watch(&c, Value::Null, 1);
    let fast = watch(&c, a, 2);
    let p = poll(&c, &slow, &Value::Null);
    let q = poll(&c, &fast, &Value::Null);
    refused(&c, &slow, json!({"kind":"ack","batch":q["batch"]}));
    let first = ack(&c, &fast, &q["batch"]);
    cmd(&c, json!({"op":"suspend","path":"/a"}));
    cmd(&c, json!({"op":"suspend","path":"/a/t"}));
    let last = ack(&c, &slow, &p["batch"]);
    assert_eq!(poll(&c, &slow, &last)["reason"], "too_many_paths");
    assert_eq!(poll(&c, &fast, &first)["changed"], 2);
    let all = watch(&c, Value::Null, 20);
    let baseline = ack(&c, &all, &poll(&c, &all, &Value::Null)["batch"]);
    flow(&c, "b");
    assert_eq!(poll(&c, &all, &baseline)["reason"], "structure");
    assert_eq!(poll(&c, &fast, &first)["changed"], 2);
    owner.close().unwrap();
}

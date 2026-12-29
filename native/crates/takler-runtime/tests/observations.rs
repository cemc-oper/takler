use serde_json::{Value, json};
use takler_runtime::{Moment, Service};

fn request(s: &mut Service, command: Value) -> Value {
    s.command(
        serde_json::from_value(command).unwrap(),
        true,
        Moment::default(),
    )
    .unwrap()
}

fn gated(n: usize) -> (Service, Value) {
    let mut service = Service::new(1, 0).unwrap();
    let mut children = vec![json!({
        "type_id":"takler.task","name":"gate","events":[{"name":"go"}],
        "trigger":"./gate:go == set"
    })];
    let mut actions = vec![json!(["/f/gate",{"kind":"inline"}])];
    for i in 0..n {
        children.push(
            json!({"type_id":"takler.task","name":format!("t{i}"),"trigger":"./gate == complete"}),
        );
        actions.push(json!([format!("/f/t{i}"),{"kind":"inline"}]));
    }
    let document =
        json!({"flow":{"name":"f","type_id":"takler.flow","children":children},"actions":actions});
    let h = request(&mut service, json!({"op":"load","document":document}));
    request(&mut service, json!({"op":"begin","definition":h}));
    (service, document)
}

fn inspect(s: &mut Service, path: &str) -> Value {
    request(s, json!({"op":"inspect","path":path}))
}

fn advance(s: &mut Service, elapsed_ms: u64) {
    assert!(
        s.advance(Moment {
            elapsed_ms,
            utc_seconds: 1
        })
        .unwrap()
        .is_empty()
    );
}

#[test]
fn a_fact_without_a_tree_change_wakes_readers_before_the_last_slice() {
    let (mut service, _) = gated(600);
    let before = service.epoch();
    let root = service.pin().unwrap();
    advance(&mut service, 7);
    assert!(service.pending());
    assert_eq!(service.pin().unwrap().revision, root.revision);
    assert!(service.epoch() > before);
    let first = inspect(&mut service, "/f/t0")["observation"].clone();
    assert_eq!(first["elapsed_ms"], 7);
    assert_eq!(first["reason"], "dependency");
    assert_eq!(first["sequence"], 1);
    assert!(inspect(&mut service, "/f/t300")["observation"].is_null());
    let partial = service.epoch();
    advance(&mut service, 9);
    assert!(service.epoch() > partial);
    assert_eq!(service.pin().unwrap().revision, root.revision);
    assert_eq!(inspect(&mut service, "/f/t0")["observation"], first);
    let second = inspect(&mut service, "/f/t300")["observation"].clone();
    assert_eq!(second["elapsed_ms"], 9);
    assert_eq!(second["sequence"], 2);
    assert!(inspect(&mut service, "/f/t599")["observation"].is_null());
}

#[test]
fn invalidation_cannot_masquerade_as_a_fresh_dependency_check() {
    let (mut service, doc) = gated(2);
    advance(&mut service, 1);
    let previous = inspect(&mut service, "/f/t1")["observation"].clone();
    assert_eq!(previous["reason"], "dependency");
    for op in ["suspend", "resume"] {
        request(&mut service, json!({"op":op,"path":"/f/t0"}));
        assert!(inspect(&mut service, "/f/t0")["observation"].is_null());
        assert_eq!(inspect(&mut service, "/f/t1")["observation"], previous);
    }
    advance(&mut service, 5);
    assert_eq!(
        inspect(&mut service, "/f/t0")["observation"]["elapsed_ms"],
        5
    );
    let h = request(&mut service, json!({"op":"status"}))["flows"][0]["handle"].clone();
    request(
        &mut service,
        json!({"op":"load","document":doc,"replace":h}),
    );
    assert!(inspect(&mut service, "/f/t0")["observation"].is_null());
    assert!(inspect(&mut service, "/f/t1")["observation"].is_null());
}

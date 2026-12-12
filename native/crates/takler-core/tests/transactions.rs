use serde_json::json;
use takler_core::{Control, Engine, Error, Outcome, Spec, Status};

fn producer() -> Spec {
    serde_json::from_value(
        json!({"name":"p","type_id":"takler.flow","events":[{"name":"ready"}],
        "limits":[{"name":"limit","limit":2}],"children":[{"name":"x","type_id":"takler.task"}]}),
    )
    .unwrap()
}
fn input() -> Engine {
    let mut e = Engine::new(
        serde_json::from_value(json!({"kind":"takler.definition","schema_version":1,
        "root":{"type_id":"takler.bunch","name":"","flows":[]}}))
        .unwrap(),
    )
    .unwrap();
    e.load(producer()).unwrap();
    e
}

#[test]
fn remote_and_local_entry_points_keep_their_own_start_and_idle_rules() {
    let mut e = input();
    let first = e.key("/p").unwrap();
    assert!(e.load(producer()).is_err());
    assert!(!e.begun("/p").unwrap());
    e.control("/p", Control::Suspend).unwrap();
    e.replace_checked(
        first,
        producer(),
        Some(("2026-01-01T00:00:00", "2026-01-01T00:00:00")),
    )
    .unwrap();
    assert!(e.node("/p").unwrap().suspended());
    assert!(e.begun("/p").unwrap());
    assert!(e.clock("/p").unwrap().initial_time.is_some());
    assert!(e.replace_checked(first, producer(), None).is_err());
    let current = e.attach(producer()).unwrap();
    assert!(!e.lookup(current).unwrap().suspended());
    assert!(!e.begun("/p").unwrap());
    e.begin().unwrap();
    let t = e.prepare_run(e.key("/p/x").unwrap(), false).unwrap();
    e.authorize(&t).unwrap();
    e.settle(&t, Outcome::Submitted).unwrap();
    assert!(e.can_start(&t));
    assert!(e.replace("/p", producer()).is_err());
    assert!(e.delete_flow("/p").is_err());
    e.detach(current).unwrap();
    let fresh = e.attach(producer()).unwrap();
    assert_ne!(fresh, current);
    assert!(!e.can_start(&t));
    assert!(!e.submission_failure(&t, false, "late".into()).unwrap());
    assert_eq!(e.node("/p/x").unwrap().status(), Status::Unknown);
    assert!(e.lookup(current).is_err());
}

#[test]
fn latent_inbound_references_and_external_occupancy_protect_replacement() {
    let mut e = input();
    e.load(serde_json::from_value(json!({"name":"q","type_id":"takler.flow","children":[
        {"name":"y","type_id":"takler.task","in_limits":[{"node_path":"/p","limit_name":"limit","tokens":2}]}
    ]})).unwrap()).unwrap();
    let y = e.key("/q/y").unwrap();
    let old = e.key("/p").unwrap();
    e.set_local_trigger(y, Some("/p:ready == set".into()), false, false)
        .unwrap();
    e.commit();
    let mut bad = producer();
    bad.events.clear();
    assert!(matches!(
        e.replace("/p", bad),
        Err(Error::Definition {
            reason: "unresolved_reference",
            ..
        })
    ));
    let mut small = producer();
    small.limits[0].limit = 1;
    assert!(e.replace("/p", small).is_err());
    assert!(
        e.replace_checked(old, producer(), Some(("bad", "also bad")))
            .is_err()
    );
    assert!(e.commit().is_none());
    assert!(!e.begun("/p").unwrap());
    let mut ok = producer();
    ok.events[0].initial_value = true;
    e.replace("/p", ok).unwrap();
    assert!(e.lookup(old).is_err());
    assert!(e.evaluate_trigger("/q/y", false).unwrap());
    assert_eq!(e.claims(y).unwrap()[0].owner, e.key("/p").unwrap());
    e.control("/p/x", Control::Suspend).unwrap();
    e.begin_flow("/q").unwrap();
    assert_eq!(e.scan().unwrap(), ["/q/y"]);
    e.commit();
    assert!(e.replace("/p", producer()).is_err());
    assert_eq!(e.usage("/p", "limit").unwrap(), (2, vec!["/q/y"]));
    assert!(e.commit().is_none());
    e.audit_resources().unwrap();
}

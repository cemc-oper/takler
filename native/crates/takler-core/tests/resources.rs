use serde_json::json;
use takler_core::{Control, Engine, Report, Status};

const A: &str = "/run/a";
const B: &str = "/run/b";
const C: &str = "/other/c";
fn input() -> Engine {
    let mut e=Engine::new(serde_json::from_value(json!({"kind":"takler.definition","schema_version":1,
        "root":{"name":"","type_id":"takler.bunch","flows":[
          {"name":"pool","type_id":"takler.flow","limits":[{"name":"slots","limit":3}]},
          {"name":"run","type_id":"takler.flow","limits":[{"name":"slots","limit":2}],
            "in_limits":[{"limit_name":"slots","tokens":2,"node_path":"/pool"},{"limit_name":"slots"}],
            "children":[
            {"name":"a","type_id":"takler.task","limits":[{"name":"slots","limit":2}],
             "in_limits":[{"limit_name":"slots","tokens":2},{"limit_name":"slots","node_path":"/pool"}]},
            {"name":"b","type_id":"takler.task"}]},
          {"name":"other","type_id":"takler.flow","children":[{"name":"c","type_id":"takler.task",
             "in_limits":[{"limit_name":"slots","node_path":"/pool"}]}]}
        ]}})).unwrap()).unwrap();
    e.begin().unwrap();
    e
}

#[test]
fn explicit_reconciliation_is_atomic_and_idempotent() {
    let mut e = input();
    let a = e.key(A).unwrap();
    e.set_capacity("/run", "slots", 0).unwrap();
    e.set_raw_status(a, Status::Submitted).unwrap();
    assert!(e.reconcile_limits(a).is_err());
    assert_eq!(e.usage(A, "slots").unwrap().0, 0);
    assert_eq!(e.usage("/pool", "slots").unwrap().0, 0);
    e.set_capacity("/run", "slots", 2).unwrap();
    e.finish_local_import();
    assert!(!e.can_reserve(a).unwrap());
    for _ in 0..2 {
        e.reconcile_limits(a).unwrap();
        assert!(e.can_reserve(a).unwrap());
        assert_eq!(e.usage(A, "slots").unwrap(), (2, vec![A]));
        assert_eq!(e.usage("/pool", "slots").unwrap(), (1, vec![A]));
    }
    e.set_raw_status(a, Status::Queued).unwrap();
    for _ in 0..2 {
        e.reconcile_limits(a).unwrap();
        assert_eq!(e.usage("/run", "slots").unwrap().0, 0);
        e.audit_resources().unwrap();
    }
    assert!(e.reconcile_limits(e.key("/run").unwrap()).is_err());
}

#[test]
fn nearest_claim_wins_but_equal_named_distinct_limits_all_count() {
    let mut e = input();
    assert_eq!(e.scan().unwrap(), [A, B]);
    for _ in 0..2 {
        e.report(
            A,
            1,
            Report::Init {
                task_id: "same".into(),
            },
        )
        .unwrap();
        e.audit_resources().unwrap();
    }
    assert_eq!(e.usage("/pool", "slots").unwrap(), (3, vec![A, B]));
    assert_eq!(e.usage("/run", "slots").unwrap(), (2, vec![A, B]));
    assert_eq!(e.usage(A, "slots").unwrap(), (2, vec![A]));
    let claims = e.claims(e.key(A).unwrap()).unwrap();
    let rows: Vec<_> = claims
        .iter()
        .map(|c| (e.lookup(c.owner).unwrap().path(), c.held, c.tokens))
        .collect();
    assert_eq!(rows, [(A, 2, 2), ("/pool", 1, 1), ("/run", 1, 1)]);
    assert!(e.can_reserve(e.key(A).unwrap()).unwrap());
    assert!(!e.can_reserve(e.key(C).unwrap()).unwrap());
    e.control(A, Control::Run { force: true }).unwrap();
    assert_eq!(e.usage("/pool", "slots").unwrap().0, 3);
    assert!(e.report(A, 1, Report::Complete).is_err());
    e.report(A, 3, Report::Complete).unwrap();
    assert!(e.report(A, 3, Report::Complete).is_err());
    assert_eq!(e.scan().unwrap(), [C]);
    assert_eq!(e.usage("/pool", "slots").unwrap(), (3, vec![C, B]));
    e.audit_resources().unwrap();
    for _ in 0..2 {
        e.requeue("/run").unwrap();
        e.audit_resources().unwrap();
    }
    assert_eq!(e.usage("/pool", "slots").unwrap(), (1, vec![C]));
}

#[test]
fn a_blocked_later_claim_does_not_consume_earlier_resources() {
    let mut e = input();
    e.set_capacity("/run", "slots", 0).unwrap();
    assert_eq!(e.scan().unwrap(), [C]);
    assert_eq!(e.usage(A, "slots").unwrap().0, 0);
    assert_eq!(e.usage("/pool", "slots").unwrap().0, 1);
    let key = e.key(B).unwrap();
    assert!(e.set_status(key, Status::Active, true).is_err());
    assert_eq!(e.lookup(key).unwrap().status(), Status::Queued);
    e.set_capacity("/run", "slots", 1).unwrap();
    assert_eq!(e.scan().unwrap(), [A]);
    assert!(e.set_capacity("/run", "slots", 0).is_err());
    assert_eq!(e.node("/run").unwrap().capacity("slots"), Some(1));
    e.set_capacity("/run", "slots", 2).unwrap();
    assert!(e.scan().unwrap().is_empty());
    e.set_capacity("/pool", "slots", 4).unwrap();
    assert_eq!(e.scan().unwrap(), [B]);
    assert!(e.delete_flow("/pool").is_err());
    e.audit_resources().unwrap();
}

#[test]
fn competition_saturates_without_overflow_at_the_counter_boundary() {
    let mut e=Engine::new(serde_json::from_value(json!({"kind":"takler.definition","schema_version":1,
      "root":{"type_id":"takler.flow","name":"f","limits":[{"name":"l","limit":u32::MAX}],
      "children":[{"name":"big","type_id":"takler.task","in_limits":[{"limit_name":"l","tokens":u32::MAX}]},
        {"name":"tail","type_id":"takler.task","in_limits":[{"limit_name":"l"}]}]}
    })).unwrap()).unwrap();
    e.begin().unwrap();
    assert_eq!(e.scan().unwrap(), ["/f/big"]);
    e.audit_resources().unwrap();
    e.report(
        "/f/big",
        1,
        Report::Abort {
            reason: "failed".into(),
        },
    )
    .unwrap();
    assert_eq!(e.scan().unwrap(), ["/f/tail"]);
    e.audit_resources().unwrap();
}

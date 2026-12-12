use serde_json::json;
use takler_core::{Control, Dependency, Engine, Error, Status};

const T: &str = "/f/t";
fn fresh() -> Engine {
    let mut e = Engine::new(
        serde_json::from_value(json!({
            "kind":"takler.definition","schema_version":1,
            "root":{"type_id":"takler.flow","name":"f",
            "events":[{"name":"finish"},{"name":"go"}],"limits":[{"name":"slots","limit":1}],
            "children":[{"name":"t","type_id":"takler.task","in_limits":[{"limit_name":"slots"}],
                "times":[{"time":"09:30"},{"time":"10:30"}],
                "complete_trigger":"/f:finish == set","trigger":"/f:go == set"}]}
        }))
        .unwrap(),
    )
    .unwrap();
    e.begin().unwrap();
    e
}

#[test]
fn combinations_respect_guard_order_and_never_reserve_on_early_completion() {
    for flags in 0..256_u16 {
        let bit = |n| flags & (1_u16 << n) != 0_u16;
        let (paused, observed, free_time, finish, free_finish, go, free_go, aborted) = (
            bit(0),
            bit(1),
            bit(2),
            bit(3),
            bit(4),
            bit(5),
            bit(6),
            bit(7),
        );
        let mut e = fresh();
        let key = e.key(T).unwrap();
        if paused {
            e.control(T, Control::Suspend).unwrap();
        }
        if observed {
            e.update_calendar("/f", 10, 30).unwrap();
        }
        if free_time {
            e.control(T, Control::Free(Dependency::Time)).unwrap();
        }
        if free_go {
            e.control(T, Control::Free(Dependency::Trigger)).unwrap();
        }
        if free_finish {
            e.set_trigger_free(key, true, true).unwrap();
        }
        if aborted {
            e.control(
                T,
                Control::Force {
                    status: Status::Aborted,
                    recursive: false,
                },
            )
            .unwrap();
        }
        e.control("/f:finish", Control::ForceEvent(finish)).unwrap();
        e.control("/f:go", Control::ForceEvent(go)).unwrap();

        let ready = !paused && (observed || free_time);
        let done = ready && (finish || free_finish);
        let submit = ready && !done && !aborted && (go || free_go);
        assert_eq!(
            e.scan().unwrap(),
            if submit { vec![T] } else { vec![] },
            "{flags}"
        );
        let node = e.lookup(key).unwrap();
        assert_eq!(node.runtime().complete_triggered, done, "{flags}");
        assert_eq!(node.execution().attempt.is_some(), submit);
        assert_eq!(e.usage("/f", "slots").unwrap().0, u32::from(submit));
        if done {
            assert_eq!(node.status(), Status::Complete);
        }
        assert!(e.scan().unwrap().is_empty());
    }
}

#[test]
fn suspended_parent_and_time_hide_invalid_expressions_until_reached() {
    let mut e = fresh();
    let key = e.key(T).unwrap();
    e.set_local_trigger(key, Some("bad".into()), true, false)
        .unwrap();
    e.set_local_trigger(key, Some("./missing == active".into()), false, false)
        .unwrap();
    e.control("/f", Control::Suspend).unwrap();
    assert!(e.scan().unwrap().is_empty());
    e.control("/f", Control::Resume).unwrap();
    assert!(e.scan().unwrap().is_empty());
    e.control(T, Control::Free(Dependency::All)).unwrap();
    assert!(matches!(
        e.scan(),
        Err(Error::Definition {
            reason: "expression_syntax",
            ..
        })
    ));
    e.set_local_trigger(key, Some("/f:finish == set".into()), true, true)
        .unwrap();
    // A free expression still has to parse. The completion guard can prevent
    // even that parse, whereas the ordinary free flag cannot.
    assert!(matches!(
        e.scan(),
        Err(Error::Definition {
            reason: "unresolved_reference",
            ..
        })
    ));
    e.control("/f:finish", Control::ForceEvent(true)).unwrap();
    assert!(e.scan().unwrap().is_empty());
    assert_eq!(e.lookup(key).unwrap().status(), Status::Complete);
    assert_eq!(e.usage("/f", "slots").unwrap().0, 0);
}

#[test]
fn time_is_satisfied_in_the_observed_minute_even_after_clearing_its_latch() {
    let mut e = fresh();
    let k = e.key(T).unwrap();
    e.control("/f:go", Control::ForceEvent(true)).unwrap();
    e.update_calendar("/f", 9, 30).unwrap();
    e.requeue(T).unwrap();
    assert_eq!(e.lookup(k).unwrap().runtime().time_free, [false, false]);
    assert!(e.check_dependencies(k).unwrap());
    assert!(e.lookup(k).unwrap().execution().attempt.is_none());
    e.update_calendar("/f", 9, 31).unwrap();
    assert!(!e.check_dependencies(k).unwrap());
}

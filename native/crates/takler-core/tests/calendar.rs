use serde_json::json;
use takler_core::{Control, Engine, Error, Report, Status, Value};

const T: &str = "/f/g/t";
const START: &str = "2028-02-28T23:59:30.123456";
const REAL: &str = "2026-12-12T13:00:00";

fn timed() -> Engine {
    let mut e=Engine::new(serde_json::from_value(json!({
        "kind":"takler.definition","schema_version":1,"root":{"type_id":"takler.flow","name":"f",
        "repeat":{"name":"R","type_id":"takler.repeat.date","start_date":"20280228","end_date":"20280301","step":2},
        "children":[{"name":"g","type_id":"takler.container",
        "repeat":{"name":"Q","type_id":"takler.repeat.date","start_date":"20280228","end_date":"20280229"},
        "children":[{"name":"t","type_id":"takler.task","times":[{"time":"00:00"},{"time":"09:14"}],
        "events":[{"name":"ok"}],"meters":[{"name":"m","min_value":2,"max_value":10}]}]}]}
    })).unwrap()).unwrap();
    e.tick("/f", REAL).unwrap();
    assert_eq!(e.clock("/f").unwrap().flow_time, None);
    e.begin_at(None, false, START, REAL).unwrap();
    e
}

#[test]
fn wall_clock_fields_match_python_across_midnight_and_rollback() {
    let mut e = timed();
    let k = e.key(T).unwrap();
    assert_eq!(e.next_time(k).unwrap().unwrap(), "2028-02-29T00:00:00");
    e.tick("/f", "2026-12-12T13:02:00").unwrap();
    // The midnight minute was never observed.
    assert_eq!(e.next_time(k).unwrap().unwrap(), "2028-02-29T09:14:00");
    assert_eq!(
        e.parameter(T, "DATE").unwrap(),
        Some(&Value::Text("2028-02-29".into()))
    );
    assert_eq!(
        e.parameter(T, "TIME").unwrap(),
        Some(&Value::Text("00:01".into()))
    );
    assert!(e.scan().unwrap().is_empty());
    e.control("/f", Control::Suspend).unwrap();
    e.tick("/f", "2026-12-12T13:00:30").unwrap();
    let c = e.clock("/f").unwrap();
    assert_eq!(c.initial_time.as_deref(), Some(START));
    assert_eq!(c.flow_time.as_deref(), Some("2028-02-29T00:00:00.123456"));
    assert_eq!(c.duration, Some(30.));
    assert_eq!(c.increment, Some(-90.));
    assert_eq!(e.lookup(k).unwrap().runtime().time_free, [true, false]);
    assert!(e.scan().unwrap().is_empty());
    e.tick("/f", "2026-12-12T13:02:00").unwrap();
    e.control("/f", Control::Resume).unwrap();
    assert_eq!(e.scan().unwrap(), [T]);
    e.requeue(T).unwrap();
    assert_eq!(e.next_time(k).unwrap().unwrap(), "2028-02-29T09:14:00");
}

#[test]
fn service_pause_and_bad_samples_never_manufacture_a_time_observation() {
    let mut e = timed();
    let before = e.clock("/f").unwrap().clone();
    e.halt(true);
    e.tick("/f", "2026-12-12T13:00:30").unwrap();
    e.halt(false);
    e.commit();
    assert!(e.tick("/f", "2026-13-12T13:01:00").is_err());
    assert!(e.begin_at(None, true, START, "").is_err());
    assert_eq!(&before, e.clock("/f").unwrap());
    assert!(e.commit().is_none());
    e.tick("/f", "2026-12-12T13:02:00").unwrap();
    assert!(e.scan().unwrap().is_empty());
}

#[test]
fn nested_repeat_preserves_inner_position_and_clears_each_attempt() {
    let mut e = timed();
    let flow = e.key("/f").unwrap();
    assert!(e.set_repeat(flow, 20280229).is_err());
    assert!(e.set_repeat(flow, 20280303).is_err());
    e.tick("/f", "2026-12-12T13:00:30").unwrap();
    for (i, (outer, inner)) in [
        (20280228, 20280228),
        (20280228, 20280229),
        (20280301, 20280229),
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(e.parameter(T, "R").unwrap(), Some(&Value::Integer(outer)));
        assert_eq!(e.parameter(T, "Q").unwrap(), Some(&Value::Integer(inner)));
        assert_eq!(e.node(T).unwrap().event("ok"), Some(false));
        assert_eq!(e.node(T).unwrap().meter("m"), Some(2));
        assert_eq!(e.scan().unwrap(), [T]);
        let attempt = i as u64 + 1;
        assert_eq!(
            e.report(T, attempt - 1, Report::Complete),
            Err(Error::AttemptMismatch)
        );
        assert_eq!(e.node(T).unwrap().execution().try_no, 1);
        e.update(T, attempt, T, takler_core::Update::Event("ok", true))
            .unwrap();
        e.update(T, attempt, T, takler_core::Update::Meter("m", 7))
            .unwrap();
        e.report(T, attempt, Report::Complete).unwrap();
    }
    assert_eq!(e.node("/f").unwrap().status(), Status::Complete);
    assert!(e.scan().unwrap().is_empty());
    e.requeue("/f").unwrap();
    assert_eq!(
        e.parameter(T, "R").unwrap(),
        Some(&Value::Integer(20280228))
    );
    assert_eq!(
        e.parameter(T, "Q").unwrap(),
        Some(&Value::Integer(20280228))
    );
}

#[test]
fn boundary_is_strictly_future_and_uses_the_flow_clock_offset() {
    let mut e = timed();
    let f = e.key("/f").unwrap();
    assert_eq!(
        e.next_boundary(f).unwrap().unwrap(),
        "2026-12-12T13:00:29.876544"
    );
    e.tick("/f", "2026-12-12T13:00:30").unwrap();
    assert_eq!(
        e.next_boundary(f).unwrap().unwrap(),
        "2026-12-12T22:14:29.876544"
    );
    e.tick("/f", "2026-12-12T22:14:29.876544").unwrap();
    assert_eq!(
        e.next_boundary(f).unwrap().unwrap(),
        "2026-12-13T13:00:29.876544"
    );
    e.requeue(T).unwrap();
    assert_eq!(
        e.next_boundary(f).unwrap().unwrap(),
        "2026-12-13T13:00:29.876544"
    );
    assert!(e.next_boundary(e.key(T).unwrap()).is_err());
}

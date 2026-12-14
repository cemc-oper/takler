mod common;
use serde_json::{Value, json};
use takler_core::{Command, Effect, Engine, Error, Reply, Slice};

fn apply(e: &mut Engine, value: Value, expected: Effect) -> Result<Reply, Error> {
    let revision = e.revision();
    let result = e.apply(serde_json::from_value(value).unwrap());
    assert_eq!(result.effect(), expected, "{result:?}");
    assert_eq!(
        result.revision,
        revision + u64::from(result.changes.is_some())
    );
    result.result
}

#[test]
fn ordered_results_separate_no_change_rejection_and_partial_success() {
    use Effect::*;
    let mut e = common::engine("serial");
    apply(&mut e, json!({"op":"begin"}), Changed).unwrap();
    apply(&mut e, json!({"op":"begin"}), Rejected).unwrap_err();
    let result = e.apply(
        serde_json::from_value(json!({"op":"batch","action":"suspend",
        "paths":["/chain/left","/absent","/chain/right","/chain/left"]}))
        .unwrap(),
    );
    assert_eq!(result.effect(), Partial);
    let Ok(Reply::Batch(items)) = result.result else {
        panic!()
    };
    assert_eq!(
        items
            .results
            .iter()
            .map(|item| item.flag == 0)
            .collect::<Vec<_>>(),
        [true, false, true, true]
    );
    assert_eq!(
        result
            .changes
            .unwrap()
            .changes
            .iter()
            .map(|c| c.path.as_str())
            .collect::<Vec<_>>(),
        ["/chain/left", "/chain/right"]
    );
    apply(
        &mut e,
        json!({"op":"suspend","path":"/chain/left"}),
        Unchanged,
    )
    .unwrap();
    assert!(serde_json::from_value::<Command>(json!({"op":"scan","unexpected":1})).is_err());
    assert!(serde_json::from_value::<Command>(json!({"op":"unregistered"})).is_err());
}

#[test]
fn inject_clock_ticket_and_outcome_without_host_io() {
    use Effect::*;
    let mut e = common::engine("serial");
    apply(&mut e, json!({"op":"begin","flow":"/chain"}), Changed).unwrap();
    apply(
        &mut e,
        json!({"op":"clock","path":"/chain","hour":12,"minute":34}),
        Changed,
    )
    .unwrap();
    apply(&mut e, json!({"op":"start"}), Unchanged).unwrap();
    let Reply::Step(Slice::Submit(ticket)) =
        apply(&mut e, json!({"op":"next","budget":2}), Unchanged).unwrap()
    else {
        panic!()
    };
    let mut stale = ticket.clone();
    stale.generation += 1;
    assert_eq!(
        apply(&mut e, json!({"op":"authorize","ticket":stale}), Rejected).unwrap_err(),
        Error::AttemptMismatch
    );
    apply(&mut e, json!({"op":"authorize","ticket":ticket}), Unchanged).unwrap();
    apply(
        &mut e,
        json!({"op":"settle","ticket":ticket,"outcome":"inline","detail":"worker"}),
        Changed,
    )
    .unwrap();
    assert_eq!(
        e.node("/chain/prepare")
            .unwrap()
            .execution()
            .task_id
            .as_deref(),
        Some("worker")
    );
    e.halt(true);
    let before = e.revision();
    let result = e.apply(Command::Scan {});
    assert_eq!(result.effect(), Rejected);
    assert_eq!(e.revision(), before);
    assert!(e.commit().is_some());
}

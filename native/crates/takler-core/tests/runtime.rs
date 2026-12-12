use serde_json::json;
use takler_core::{
    AttemptDetails, Control, Dependency, Engine, Execution, HaltCause, JobPassword, Status,
};

fn fresh() -> Engine {
    Engine::new(serde_json::from_value(json!({"kind":"takler.definition","schema_version":1,"root":{
        "type_id":"takler.flow","name":"f","limits":[{"name":"l","limit":1}],"children":[{
           "name":"t","type_id":"takler.task","events":[{"name":"on","initial_value":true}],
           "meters":[{"name":"progress","min_value":-1,"max_value":100}],"times":[{"time":"01:02"},{"time":"13:00"}],
           "in_limits":[{"limit_name":"l"}],"trigger":"/f/t:on == set"
        }]}
    })).unwrap()).unwrap()
}

#[test]
fn separate_runtime_reset_preserves_definitions_and_suspension() {
    let mut e = fresh();
    let path = "/f/t";
    let before = e.node(path).unwrap().runtime().clone();
    assert_eq!(before.status, Status::Unknown);
    assert_eq!(before.meters, [-1]);
    assert_eq!(before.events, [true]);
    assert!(!e.begun(path).unwrap());
    e.begin().unwrap();
    assert!(e.begun(path).unwrap());
    e.update_calendar("/f", 1, 2).unwrap();
    assert_eq!(e.node(path).unwrap().runtime().time_free, [true, false]);
    e.control(path, Control::Free(Dependency::All)).unwrap();
    assert_eq!(e.node(path).unwrap().runtime().time_free, [true, true]);
    assert_eq!(e.scan().unwrap(), [path]);
    assert_eq!(e.node("/f").unwrap().runtime().current_tokens("l"), Some(1));
    e.control(path, Control::Suspend).unwrap();
    e.requeue(path).unwrap();
    assert_eq!(e.node("/f").unwrap().runtime().current_tokens("l"), Some(0));
    let mut expected = before;
    expected.status = Status::Queued;
    expected.suspended = true;
    let task = e.node(path).unwrap();
    assert_eq!(task.runtime(), &expected);
    assert_eq!(task.attributes().times.len(), 2);
    assert_eq!(task.attributes().trigger.as_deref(), Some("/f/t:on == set"));
}

#[test]
fn halt_causes_are_independent_and_stopping_is_not_resumable() {
    use HaltCause::*;
    let mut e = fresh();
    e.begin().unwrap();
    e.update_calendar("/f", 1, 2).unwrap();
    for cause in [Manual, Recovery, CheckpointFailure, Manual] {
        e.set_halt(cause, true);
    }
    assert_eq!(e.service().causes(), [Manual, Recovery, CheckpointFailure]);
    assert_eq!(e.service().reason(), Some("checkpoint failure"));
    e.resume_service();
    assert_eq!(e.service().causes(), [CheckpointFailure]);
    assert!(e.scan().unwrap().is_empty());
    e.set_halt(CheckpointFailure, false);
    assert!(e.service().running());
    e.begin_shutdown();
    e.resume_service();
    assert!(e.service().stopping());
    assert!(e.service().reason().is_none());
    assert!(e.scan().unwrap().is_empty());
}

#[test]
fn credentials_are_never_in_public_traces_or_diagnostics() {
    let execution = Execution {
        details: Some(Box::new(AttemptDetails {
            password: Some(JobPassword::new("sentinel-private-value".into())),
            ..Default::default()
        })),
        ..Default::default()
    };
    assert!(!format!("{execution:?}").contains("sentinel-private-value"));
    assert_eq!(
        serde_json::to_value(execution).unwrap(),
        serde_json::to_value(Execution::default()).unwrap()
    );
}

use serde_json::json;
use takler_core::{
    AttemptDetails, ChildCredential, ChildIdentity, ChildMessage, Engine, Error, JobPassword,
    NodeKey, Outcome, Report, Status, Update,
};
const T: &str = "/f/t";
fn live() -> Engine {
    let mut e = Engine::new(
        serde_json::from_value(json!({"kind":"takler.definition","schema_version":1,
        "root":{"name":"","type_id":"takler.bunch","flows":[
          {"name":"f","type_id":"takler.flow","limits":[{"name":"l","limit":1}],
           "events":[{"name":"ready"}],"meters":[{"name":"m","min_value":0,"max_value":4}],
           "children":[{"name":"t","type_id":"takler.task","in_limits":[{"limit_name":"l"}]}]},
          {"name":"other","type_id":"takler.flow","events":[{"name":"ready"}]}
        ]}}))
        .unwrap(),
    )
    .unwrap();
    e.begin().unwrap();
    launch(&mut e, "attempt");
    e
}
fn launch(e: &mut Engine, id: &str) {
    let t = e.prepare_run(e.key(T).unwrap(), false).unwrap();
    e.prepare_identity(
        &t,
        "generation",
        AttemptDetails {
            attempt_id: Some(id.into()),
            password: Some(JobPassword::new("test-only".into())),
            ..Default::default()
        },
    )
    .unwrap();
    e.authorize(&t).unwrap();
    e.settle(&t, Outcome::Submitted).unwrap();
    e.commit();
}
fn send(
    e: &mut Engine,
    k: NodeKey,
    secret: &str,
    generation: &str,
    attempt: &str,
    message: ChildMessage,
) -> Result<(), Error> {
    let secret = JobPassword::new(secret.into());
    e.apply_child(
        ChildIdentity {
            task: k,
            generation,
            attempt_id: attempt,
            credential: ChildCredential::Password(&secret),
        },
        message,
    )
}
fn valid(e: &mut Engine, message: ChildMessage) -> Result<(), Error> {
    send(
        e,
        e.key(T).unwrap(),
        "test-only",
        "generation",
        "attempt",
        message,
    )
}
fn report(r: Report, when: &str) -> ChildMessage<'static> {
    ChildMessage::Report {
        report: r,
        when: Some(when.into()),
    }
}
#[test]
fn stale_wrong_and_foreign_reports_are_read_only() {
    let mut e = live();
    let k = e.key(T).unwrap();
    let before = e.lookup(k).unwrap().runtime().clone();
    for (source, password, generation, attempt) in [
        (k, "incorrect", "generation", "attempt"),
        (k, "test-only", "wrong", "attempt"),
        (k, "test-only", "generation", "old"),
        (live().key(T).unwrap(), "test-only", "generation", "attempt"),
    ] {
        assert_eq!(
            send(
                &mut e,
                source,
                password,
                generation,
                attempt,
                report(Report::Complete, "end")
            ),
            Err(Error::AttemptMismatch)
        );
        assert_eq!(&before, e.lookup(k).unwrap().runtime());
        assert!(e.commit().is_none());
    }
    let other = e.key("/other").unwrap();
    assert_eq!(
        valid(
            &mut e,
            ChildMessage::Attribute {
                target: other,
                value: Update::Event("ready", true)
            }
        ),
        Err(Error::AttemptMismatch)
    );
    assert_eq!(e.lookup(other).unwrap().event("ready"), Some(false));
    assert!(e.commit().is_none());
}
#[test]
fn reports_are_scoped_idempotent_and_timestamped() {
    let mut e = live();
    let f = e.key("/f").unwrap();
    for value in [Update::Event("ready", true), Update::Meter("m", 4)] {
        valid(&mut e, ChildMessage::Attribute { target: f, value }).unwrap();
    }
    assert_eq!(e.lookup(f).unwrap().event("ready"), Some(true));
    assert_eq!(e.lookup(f).unwrap().meter("m"), Some(4));
    let init = |task_id: &str| Report::Init {
        task_id: task_id.to_owned(),
    };
    valid(&mut e, report(init("job"), "first")).unwrap();
    e.commit();
    valid(&mut e, report(init("job"), "later")).unwrap();
    assert_eq!(
        valid(&mut e, report(init("conflict"), "later")),
        Err(Error::ConflictingTaskId)
    );
    assert!(
        valid(
            &mut e,
            ChildMessage::Attribute {
                target: f,
                value: Update::Meter("m", 5)
            }
        )
        .is_err()
    );
    assert!(e.commit().is_none());
    assert_eq!(e.usage("/f", "l").unwrap(), (1, vec![T]));
    valid(
        &mut e,
        report(
            Report::Abort {
                reason: "test".into(),
            },
            "last",
        ),
    )
    .unwrap();
    let d = e.node(T).unwrap().execution().details.as_ref().unwrap();
    assert_eq!(d.started_at.as_deref(), Some("first"));
    assert_eq!(d.ended_at.as_deref(), Some("last"));
    assert_eq!(
        valid(&mut e, report(Report::Complete, "late")),
        Err(Error::AttemptMismatch)
    );
    assert_eq!(e.node(T).unwrap().status(), Status::Aborted);
    assert_eq!(e.usage("/f", "l").unwrap().0, 0);
    e.requeue(T).unwrap();
    launch(&mut e, "new");
    assert_eq!(
        valid(&mut e, report(Report::Complete, "late")),
        Err(Error::AttemptMismatch)
    );
    assert!(e.commit().is_none());
    assert_eq!(e.usage("/f", "l").unwrap(), (1, vec![T]));
    e.audit_resources().unwrap();
}

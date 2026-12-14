mod common;
use takler_core::{
    AttemptDetails, Engine, Error, JobPassword, Outcome, Report, Status, Ticket, Update,
};

const X: &str = "/chain/left";
const Y: &str = "/chain/right";
fn ready() -> Engine {
    let mut e = common::engine("serial");
    e.begin().unwrap();
    e.scan().unwrap();
    e.report("/chain/prepare", 1, Report::Complete).unwrap();
    e.commit();
    e
}
fn prepare(e: &mut Engine, force: bool) -> Ticket {
    let t = e.prepare_run(e.key(X).unwrap(), force).unwrap();
    e.prepare_identity(
        &t,
        "g",
        AttemptDetails {
            attempt_id: Some(format!("fake-{}", t.attempt)),
            password: Some(JobPassword::new("private-test-value".into())),
            ..Default::default()
        },
    )
    .unwrap();
    t
}
#[test]
fn hooks_see_provisional_identity_but_readers_reports_and_other_instances_do_not() {
    let mut e = ready();
    let before = e.node(X).unwrap().runtime().clone();
    let t = prepare(&mut e, false);
    assert_eq!(e.node(X).unwrap().execution().attempt, Some(t.attempt));
    assert!(e.pin_runtime().is_err());
    assert!(!e.can_start(&t));
    assert!(!format!("{e:?}").contains("private-test-value"));
    let mut other = ready();
    let other_t = prepare(&mut other, false);
    assert_eq!(e.authorize(&other_t), Err(Error::AttemptMismatch));
    assert_eq!(other.authorize(&t), Err(Error::AttemptMismatch));
    e.cancel_preparation(&t).unwrap();
    assert_eq!(e.node(X).unwrap().runtime(), &before);
    assert!(e.commit().is_none());
    let ticket = prepare(&mut e, false);
    e.set_capacity("/chain", "work", 0).unwrap();
    assert!(e.authorize(&ticket).is_err());
    assert_eq!(e.node(X).unwrap().runtime(), &before);
    assert!(!e.preparing());
    assert_eq!(e.commit().unwrap().changes.len(), 1);
}
#[test]
fn failed_forced_retry_restores_the_prior_running_attempt() {
    let mut e = ready();
    let t = prepare(&mut e, false);
    e.authorize(&t).unwrap();
    e.settle(&t, Outcome::Submitted).unwrap();
    let prior = e.node(X).unwrap().runtime().clone();
    let retry = prepare(&mut e, true);
    assert!(!e.can_start(&retry));
    assert_eq!(
        e.report(X, retry.attempt, Report::Complete),
        Err(Error::AttemptMismatch)
    );
    assert_eq!(
        e.update(X, retry.attempt, Y, Update::Event("absent", true)),
        Err(Error::AttemptMismatch)
    );
    e.halt(true);
    assert!(e.authorize(&retry).is_err());
    assert_eq!(e.node(X).unwrap().runtime(), &prior);
    e.halt(false);
    assert!(e.can_start(&t));
    e.audit_resources().unwrap();
}
#[test]
fn authorized_token_cannot_be_taken_by_another_task_before_result() {
    for (outcome, status, held) in [
        (Outcome::Inline("inline".into()), Status::Complete, 0),
        (Outcome::Submitted, Status::Submitted, 1),
        (Outcome::NotStarted("definite".into()), Status::Aborted, 0),
        (Outcome::Unknown("uncertain".into()), Status::Submitted, 1),
    ] {
        let mut e = ready();
        let t = prepare(&mut e, false);
        e.authorize(&t).unwrap();
        assert!(e.set_capacity("/chain", "work", 0).is_err());
        assert!(
            e.set_status(e.key(Y).unwrap(), Status::Active, true)
                .is_err()
        );
        e.settle(&t, outcome).unwrap();
        assert_eq!(e.node(X).unwrap().status(), status);
        assert!(e.settle(&t, Outcome::Submitted).is_err());
        assert_eq!(e.usage("/chain", "work").unwrap().0, held);
        e.audit_resources().unwrap();
        if e.node(X).unwrap().execution().unknown.is_some() {
            assert!(!e.can_start(&t));
            assert!(e.scan().unwrap().is_empty());
            assert!(e.prepare_run(e.key(X).unwrap(), true).is_err());
            assert!(!e.submission_failure(&t, false, "late".into()).unwrap());
        }
    }
}

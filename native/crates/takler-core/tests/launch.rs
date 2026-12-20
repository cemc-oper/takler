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

#[test]
fn recovery_hold_survives_public_state_changes_and_revokes_an_unlaunched_action() {
    use takler_core::HaltCause::{CheckpointFailure, Manual, Recovery};
    let mut e = ready();
    assert!(e.protect_recovery(51).is_err());
    let before = e.node(X).unwrap().runtime().clone();
    let provisional = prepare(&mut e, false);
    e.set_halt(Recovery, true);
    e.protect_recovery(51).unwrap();
    assert!(e.protect_recovery(99).is_err());
    assert!(e.prepare_host_action(e.key(X).unwrap()).is_err());
    assert!(e.authorize(&provisional).is_err());
    assert_eq!(e.node(X).unwrap().runtime(), &before);
    e.set_halt(Manual, true);
    e.set_halt(CheckpointFailure, true);
    assert!(e.release_recovery(51).is_err());
    e.resume_service();
    e.set_halt(Recovery, false);
    e.set_halt(Manual, false);
    assert!(e.configure_service(vec![], false, false).is_err());
    assert_eq!(e.service().causes(), &[Recovery, Manual, CheckpointFailure]);
    e.set_halt(CheckpointFailure, false);
    assert!(e.release_recovery(50).is_err());
    for force in [true, false] {
        assert!(e.prepare_run(e.key(X).unwrap(), force).is_err());
    }
    assert!(e.scan().unwrap().is_empty());
    assert_eq!(e.node(X).unwrap().runtime(), &before);
    e.release_recovery(51).unwrap();
    assert!(e.release_recovery(51).is_err());
    let t = prepare(&mut e, false);
    e.authorize(&t).unwrap();
    e.settle(&t, Outcome::Submitted).unwrap();
    assert!(e.can_start(&t));
    e.set_halt(Recovery, true);
    e.protect_recovery(100).unwrap();
    assert!(!e.can_start(&t));
    e.begin_shutdown();
    assert!(e.release_recovery(100).is_err());
}

#[test]
fn recovery_rejects_each_control_and_local_edit_without_a_journal_entry() {
    use takler_core::{Control, Dependency, HaltCause, Value};
    let mut e = ready();
    let t = prepare(&mut e, false);
    e.authorize(&t).unwrap();
    e.settle(&t, Outcome::Submitted).unwrap();
    let key = e.key(X).unwrap();
    let prior = e.node(X).unwrap().runtime().clone();
    e.set_halt(HaltCause::Recovery, true);
    e.protect_recovery(100).unwrap();
    e.commit();
    for action in [
        Control::Begin { force: true },
        Control::Force {
            status: Status::Complete,
            recursive: true,
        },
        Control::Free(Dependency::All),
        Control::Requeue,
        Control::Resume,
        Control::Run { force: true },
        Control::ForceEvent(true),
    ] {
        let results = e.batch(&[X, "/chain", Y], action);
        assert_eq!(results.len(), 3);
        for result in results {
            assert_eq!(result, Err(Error::State("recovery pending")));
        }
    }
    assert!(e.begin().is_err());
    assert!(e.check_dependencies(key).is_ok_and(|ok| !ok));
    assert!(e.set_capacity("/chain", "work", 20).is_err());
    assert!(e.set_raw_status(key, Status::Queued).is_err());
    assert!(
        e.set_local_field(key, "attempt_id", 0, Value::Null)
            .is_err()
    );
    assert!(e.reset_node(key, true).is_err());
    assert!(e.delete_child(e.key(Y).unwrap()).is_err());
    assert!(e.load_many(vec![]).is_err());
    assert!(!e.submission_failure(&t, true, "late".into()).unwrap());
    assert_eq!(e.node(X).unwrap().runtime(), &prior);
    assert!(e.commit().is_none());
    assert_eq!(e.usage("/chain", "work").unwrap().0, 1);
    e.control("/chain", Control::Suspend).unwrap();
    assert!(e.node("/chain").unwrap().suspended());
    e.audit_resources().unwrap();
}

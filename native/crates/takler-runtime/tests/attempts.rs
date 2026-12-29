use serde_json::json;
use takler_core::{Definition, Engine, JobPassword, Report, Status, Update};
use takler_runtime::{Attempts, Channel, CommandExit, Notice, Rotation, Stage};

fn ready(shell: bool) -> (Engine, Attempts, Notice) {
    let mut doc: Definition = serde_json::from_value(json!({
        "kind":"takler.definition","schema_version":1,
        "root":{"type_id":"takler.bunch","name":"","flows":[
            {"type_id":"takler.flow","name":"f","limits":[{"name":"s","limit":1}],"children":[
                {"name":"job","type_id":if shell {"takler.shell"} else {"takler.task"},
                 "events":[{"name":"ready"}],"meters":[{"name":"step","min_value":0,"max_value":5}],
                 "in_limits":[{"limit_name":"s"}]},
                {"name":"next","type_id":"takler.task","in_limits":[{"limit_name":"s"}]},
                {"name":"free","type_id":"takler.task"}
            ]}
        ]}
    }))
    .unwrap();
    if !shell {
        doc.root.flows[0].children[0]
            .register("test.python".into(), vec![])
            .unwrap();
    }
    let mut e = Engine::new(doc).unwrap();
    e.begin().unwrap();
    let mut attempts = Attempts::new(1, 1).unwrap();
    let mut rotation = Rotation::default();
    rotation.request(&e).unwrap();
    let slice = rotation
        .advance(&mut e, 256, &mut attempts)
        .unwrap()
        .unwrap();
    assert_eq!(slice.staged, 2);
    assert!(!e.preparing());
    assert!(e.commit().is_some());
    let notices = attempts.take_staged();
    assert_eq!(notices.len(), 1);
    assert_eq!(attempts.free(notices[0].channel), 0);
    assert_eq!(e.usage("/f", "s").unwrap(), (1, vec!["/f/job"]));
    assert_eq!(e.node("/f/free").unwrap().status(), Status::Complete);
    (e, attempts, notices[0])
}

#[test]
fn a_grant_is_single_use_and_reports_are_scoped_to_the_attempt() {
    let (mut e, mut attempts, n) = ready(false);
    let k = n.attempt;
    let wrong = JobPassword::new("wrong".to_owned());
    assert!(
        attempts
            .report(&mut e, k, &wrong, Report::Complete)
            .is_err()
    );
    assert!(
        attempts
            .launch(
                &mut e,
                Notice {
                    channel: Channel::Shell,
                    ..n
                }
            )
            .is_err()
    );
    let grant = attempts.launch(&mut e, n).unwrap().unwrap();
    assert!(!format!("{grant:?}").contains(grant.password.expose()));
    assert!(attempts.launch(&mut e, n).is_err());
    assert_eq!(e.node("/f/job").unwrap().status(), Status::Active);
    assert!(
        attempts
            .update(&mut e, k, &wrong, Update::Event("ready", true))
            .is_err()
    );
    assert!(
        attempts
            .report(&mut e, k, &wrong, Report::Complete)
            .is_err()
    );
    attempts
        .update(&mut e, k, &grant.password, Update::Event("ready", true))
        .unwrap();
    attempts
        .update(&mut e, k, &grant.password, Update::Meter("step", 3))
        .unwrap();
    assert_eq!(e.node("/f/job").unwrap().meter("step"), Some(3));
    assert!(
        attempts
            .command_exit(&mut e, n, CommandExit::Success)
            .is_err()
    );
    attempts.request_cancel(k).unwrap();
    assert!(attempts.cancelled(k));
    assert_eq!(attempts.free(n.channel), 0);
    assert_eq!(e.usage("/f", "s").unwrap().0, 1);
    attempts
        .report(&mut e, k, &grant.password, Report::Complete)
        .unwrap();
    assert!(
        attempts
            .report(&mut e, k, &grant.password, Report::Complete)
            .is_err()
    );
    assert_eq!(attempts.free(n.channel), 1);
    assert_eq!(e.usage("/f", "s").unwrap().0, 0);
    assert!(attempts.active().next().is_none());
}

#[test]
fn suspension_and_cancellation_before_start_have_distinct_outcomes() {
    for cancelled in [true, false] {
        let (mut e, mut attempts, n) = ready(true);
        e.control("/f", takler_core::Control::Suspend).unwrap();
        if cancelled {
            attempts.request_cancel(n.attempt).unwrap();
        }
        assert!(attempts.launch(&mut e, n).unwrap().is_none());
        assert_eq!(attempts.free(n.channel), 1);
        assert!(attempts.launch(&mut e, n).is_err());
        assert_eq!(e.usage("/f", "s").unwrap().0, 0);
        assert_eq!(
            e.node("/f/job").unwrap().status(),
            if cancelled {
                Status::Aborted
            } else {
                Status::Queued
            }
        );
    }
}

#[test]
fn a_command_exit_does_not_complete_a_job() {
    for exit in [CommandExit::Success, CommandExit::Unknown] {
        let (mut e, mut attempts, n) = ready(true);
        let grant = attempts.launch(&mut e, n).unwrap().unwrap();
        attempts.command_exit(&mut e, n, exit).unwrap();
        assert!(attempts.command_exit(&mut e, n, exit).is_err());
        assert_eq!(attempts.free(n.channel), 1);
        assert_eq!(e.usage("/f", "s").unwrap().0, 1);
        assert_eq!(e.node("/f/job").unwrap().status(), Status::Submitted);
        assert!(e.scan().unwrap().is_empty());
        if matches!(exit, CommandExit::Unknown) {
            assert_eq!(attempts.active().next().unwrap().2, Stage::Uncertain);
            assert!(e.requeue("/f/job").is_err());
        }
        attempts
            .report(
                &mut e,
                n.attempt,
                &grant.password,
                Report::Init {
                    task_id: "job1".into(),
                },
            )
            .unwrap();
        assert_eq!(attempts.active().next().unwrap().2, Stage::Submitted);
        attempts
            .report(&mut e, n.attempt, &grant.password, Report::Complete)
            .unwrap();
        assert_eq!(e.scan().unwrap(), ["/f/next"]);
        assert_eq!(attempts.free(n.channel), 1);
    }
}

#[test]
fn child_progress_wins_over_a_late_command_error() {
    for early in [false, true] {
        let (mut e, mut attempts, n) = ready(true);
        let grant = attempts.launch(&mut e, n).unwrap().unwrap();
        attempts
            .report(
                &mut e,
                n.attempt,
                &grant.password,
                Report::Init {
                    task_id: "remote".into(),
                },
            )
            .unwrap();
        if early {
            attempts
                .report(&mut e, n.attempt, &grant.password, Report::Complete)
                .unwrap();
            assert_eq!(attempts.active().next().unwrap().2, Stage::ChildFinished);
            assert_eq!(e.usage("/f", "s").unwrap().0, 0);
        }
        assert_eq!(attempts.free(n.channel), 0);
        attempts
            .command_exit(&mut e, n, CommandExit::Unknown)
            .unwrap();
        if !early {
            assert_eq!(e.node("/f/job").unwrap().status(), Status::Active);
            assert!(e.node("/f/job").unwrap().execution().unknown.is_none());
            attempts
                .report(&mut e, n.attempt, &grant.password, Report::Complete)
                .unwrap();
        }
        assert_eq!(e.node("/f/job").unwrap().status(), Status::Complete);
        assert_eq!(attempts.free(n.channel), 1);
        assert!(attempts.active().next().is_none());
    }
}

#[test]
fn another_service_cannot_launch_or_settle_an_equal_attempt_number() {
    let (mut e, mut attempts, n) = ready(true);
    let (mut other, _, foreign) = ready(true);
    assert_eq!(foreign.attempt, n.attempt);
    assert!(attempts.launch(&mut e, foreign).is_err());
    assert!(attempts.launch(&mut other, foreign).is_err());
    assert_eq!(other.node("/f/job").unwrap().status(), Status::Submitted);
    attempts.launch(&mut e, n).unwrap().unwrap();
    assert!(
        attempts
            .command_exit(&mut e, foreign, CommandExit::Success)
            .is_err()
    );
    assert_eq!(attempts.free(Channel::Shell), 0);
}

#[test]
fn definite_pre_spawn_failure_is_terminal() {
    let (mut e, mut attempts, n) = ready(true);
    attempts.launch(&mut e, n).unwrap().unwrap();
    attempts
        .command_exit(&mut e, n, CommandExit::NotStarted)
        .unwrap();
    assert_eq!(e.node("/f/job").unwrap().status(), Status::Aborted);
    assert_eq!(e.usage("/f", "s").unwrap().0, 0);
    assert_eq!(attempts.free(n.channel), 1);
}

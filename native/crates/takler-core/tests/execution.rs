mod common;
use takler_core::{Report, Status};

#[test]
fn parallel_lifecycle() {
    let mut engine = common::engine("parallel");
    engine.begin().unwrap();
    engine.scan().unwrap();
    engine
        .report("/chain/prepare", 1, Report::Complete)
        .unwrap();
    assert_eq!(engine.scan().unwrap(), ["/chain/left", "/chain/right"]);
    for (i, path) in [(2, "/chain/left"), (3, "/chain/right")] {
        let exec = engine.node(path).unwrap().execution();
        assert_eq!((exec.attempt, exec.try_no), (Some(i), 1));
        engine
            .report(
                path,
                i,
                Report::Init {
                    task_id: i.to_string(),
                },
            )
            .unwrap();
    }
    engine.report("/chain/right", 3, Report::Complete).unwrap();
    assert!(engine.scan().unwrap().is_empty());
    assert_eq!(
        engine.usage("/chain", "work").unwrap(),
        (1, vec!["/chain/left"])
    );
    assert_eq!(engine.node("/chain").unwrap().status(), Status::Active);
    engine.report("/chain/left", 2, Report::Complete).unwrap();
    assert_eq!(engine.scan().unwrap(), ["/chain/join"]);
    engine.report("/chain/join", 4, Report::Complete).unwrap();
    assert_eq!(engine.node("/chain").unwrap().status(), Status::Complete);
    assert_eq!(engine.usage("/chain", "work").unwrap().0, 0);
}

#[test]
fn rejected_reports_are_side_effect_free() {
    use takler_core::Error;
    let mut engine = common::engine("serial");
    engine.begin().unwrap();
    engine.scan().unwrap();
    engine
        .report("/chain/prepare", 1, Report::Complete)
        .unwrap();
    assert_eq!(engine.scan().unwrap(), ["/chain/left"]);
    let init = |rid: &str| Report::Init {
        task_id: rid.into(),
    };
    let left = "/chain/left";
    engine.report(left, 2, init("same")).unwrap();
    let active = engine.node(left).unwrap().execution().clone();
    engine.report(left, 2, init("same")).unwrap();
    assert_eq!(
        engine.report(left, 2, init("other")),
        Err(Error::ConflictingTaskId)
    );
    assert_eq!(
        engine.report(left, 1, Report::Complete),
        Err(Error::AttemptMismatch)
    );
    assert_eq!(engine.node(left).unwrap().execution(), &active);
    assert_eq!(engine.usage("/chain", "work").unwrap(), (1, vec![left]));
    engine.report(left, 2, Report::Complete).unwrap();
    assert_eq!(engine.scan().unwrap(), ["/chain/right"]);
    for report in [
        Report::Complete,
        Report::Abort {
            reason: "late".into(),
        },
    ] {
        assert_eq!(engine.report(left, 2, report), Err(Error::AttemptMismatch));
        assert_eq!(
            engine.usage("/chain", "work").unwrap(),
            (1, vec!["/chain/right"])
        );
        assert_eq!(engine.node(left).unwrap().status(), Status::Complete);
    }
}

#[test]
fn abort_releases_resource_without_unblocking_join() {
    for (case, first, second) in [
        ("serial", "/chain/left", "/chain/right"),
        ("reverse", "/chain/right", "/chain/left"),
    ] {
        let mut engine = common::engine(case);
        engine.begin().unwrap();
        engine.scan().unwrap();
        engine
            .report("/chain/prepare", 1, Report::Complete)
            .unwrap();
        assert_eq!(engine.scan().unwrap(), [first]);
        engine
            .report(
                first,
                2,
                Report::Abort {
                    reason: "failed".into(),
                },
            )
            .unwrap();
        assert_eq!(
            engine.node(first).unwrap().execution().reason.as_deref(),
            Some("failed")
        );
        assert_eq!(engine.scan().unwrap(), [second]);
        engine.report(second, 3, Report::Complete).unwrap();
        assert!(engine.scan().unwrap().is_empty());
        assert_eq!(engine.node("/chain").unwrap().status(), Status::Aborted);
        assert_eq!(engine.node("/chain/join").unwrap().status(), Status::Queued);
        assert_eq!(engine.usage("/chain", "work").unwrap().0, 0);
    }
}

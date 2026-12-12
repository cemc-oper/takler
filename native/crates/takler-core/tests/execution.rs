mod common;
use takler_core::{Report, Status};

#[test]
fn parallel_lifecycle() {
    let mut engine = common::engine("parallel");
    engine.begin().unwrap();
    engine.scan();
    engine
        .report("/chain/prepare", 1, Report::Complete)
        .unwrap();
    assert_eq!(engine.scan(), ["/chain/left", "/chain/right"]);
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
    assert!(engine.scan().is_empty());
    assert_eq!(
        engine.usage("/chain", "work").unwrap(),
        (1, vec!["/chain/left"])
    );
    assert_eq!(engine.node("/chain").unwrap().status(), Status::Active);
    engine.report("/chain/left", 2, Report::Complete).unwrap();
    assert_eq!(engine.scan(), ["/chain/join"]);
    engine.report("/chain/join", 4, Report::Complete).unwrap();
    assert_eq!(engine.node("/chain").unwrap().status(), Status::Complete);
    assert_eq!(engine.usage("/chain", "work").unwrap().0, 0);
}

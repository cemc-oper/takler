use serde_json::json;
use takler_core::{Control, Dependency, Engine, HaltCause, Status};

fn input() -> Engine {
    Engine::new(serde_json::from_value(json!({"kind":"takler.definition","schema_version":1,
        "root":{"name":"","type_id":"takler.bunch","flows":[
            {"name":"a","type_id":"takler.flow","children":[
              {"name":"t","type_id":"takler.task","events":[{"name":"e"}],
                "meters":[{"name":"m","min_value":0,"max_value":3}]},
              {"name":"x","type_id":"takler.task","trigger":"./t == complete","times":[{"time":"03:21"}]}]},
            {"name":"b","type_id":"takler.flow"}
        ]}})).unwrap()).unwrap()
}

fn check(e: &mut Engine, action: Control, paths: &[&str], expected: &[(u8, &str)]) {
    let result = e.control_batch(paths.iter().map(|s| s.to_string()).collect(), action);
    assert_eq!(
        result.flag,
        if expected.iter().any(|(f, _)| *f != 0) {
            16
        } else {
            0
        }
    );
    assert_eq!(result.results.len(), expected.len());
    for (i, (item, &(flag, effect))) in result.results.iter().zip(expected).enumerate() {
        assert_eq!(item.index, i);
        assert_eq!(item.target, paths[i]);
        assert_eq!((item.flag, item.effect), (flag, effect), "{item:?}");
    }
}

#[test]
fn begin_expands_a_snapshot_and_controls_report_ordered_effects() {
    use Control::*;
    let mut e = input();
    assert_eq!(e.control_batch(vec![], Requeue).flag, 15);
    e.begin_flow("/a").unwrap();
    let result = e.control_batch(vec![], Begin { force: false });
    assert_eq!(
        result
            .results
            .iter()
            .map(|i| (i.target.as_str(), i.flag))
            .collect::<Vec<_>>(),
        [("/a", 14), ("/b", 0)]
    );
    assert!(e.begun("/b").unwrap());
    check(
        &mut e,
        Suspend,
        &["/a/t", "/missing", "bad", "/a/t", "/a/..", "/b", "/a/t:e"],
        &[
            (0, "applied"),
            (10, "none"),
            (11, "none"),
            (0, "none"),
            (11, "none"),
            (0, "applied"),
            (11, "none"),
        ],
    );
    check(
        &mut e,
        Run { force: false },
        &["/a", "/a/t", "/a/t"],
        &[(12, "none"), (0, "applied"), (14, "none")],
    );
    check(
        &mut e,
        Run { force: true },
        &["/a/t", "/a/t"],
        &[(0, "applied"), (0, "applied")],
    );
    assert_eq!(e.node("/a/t").unwrap().execution().try_no, 3);
    check(
        &mut e,
        Force {
            status: Status::Queued,
            recursive: false,
        },
        &["/a/t:m", "/a/t:e", "/a/t"],
        &[(12, "none"), (13, "none"), (0, "applied")],
    );
    assert_eq!(e.node("/a/t").unwrap().execution().try_no, 3);
    assert_eq!(e.node("/a/t").unwrap().execution().attempt, None);
    check(
        &mut e,
        ForceEvent(true),
        &["/a/t:e", "/a/t:e", "/a/t", "/a/t:m", "/a/t:e:x"],
        &[
            (0, "applied"),
            (0, "none"),
            (13, "none"),
            (12, "none"),
            (11, "none"),
        ],
    );
}

#[test]
fn independent_dependency_categories_and_halt_causes() {
    use Control::*;
    let mut e = input();
    check(&mut e, Free(Dependency::Time), &["/a/x"], &[(14, "none")]);
    e.begin().unwrap();
    check(
        &mut e,
        Free(Dependency::Time),
        &["/a/x", "/a/x"],
        &[(0, "applied"), (0, "none")],
    );
    assert!(!e.evaluate_trigger("/a/x", false).unwrap());
    check(
        &mut e,
        Free(Dependency::All),
        &["/a/t", "/a/x"],
        &[(0, "none"), (0, "applied")],
    );
    assert!(e.evaluate_trigger("/a/x", false).unwrap());
    e.set_halt(HaltCause::Recovery, true);
    e.set_halt(HaltCause::Manual, true);
    e.set_halt(HaltCause::CheckpointFailure, true);
    e.resume_service();
    assert_eq!(e.service().reason(), Some("checkpoint failure"));
    check(&mut e, Run { force: true }, &["/a/t"], &[(14, "none")]);
    e.set_halt(HaltCause::CheckpointFailure, false);
    assert_eq!(e.scan().unwrap(), ["/a/t", "/a/x"]);
    check(
        &mut e,
        Requeue,
        &["/a/t", "/a", "/a/t"],
        &[(0, "applied"), (0, "applied"), (0, "none")],
    );
}

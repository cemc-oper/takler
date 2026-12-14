//! Single-process, single-trial diagnostic. The host supplies the same definition to both runners.
use std::{env, fs, time::Instant};
use takler_core::{Engine, Report, Status, Update};

fn main() {
    let mut args = env::args().skip(1);
    let bytes = fs::read(args.next().expect("definition")).unwrap();
    let release: usize = args.next().expect("release count").parse().unwrap();
    assert!(release <= 1000);
    let now = Instant::now();
    let def = serde_json::from_slice(&bytes).unwrap();
    let parse = now.elapsed();
    let now = Instant::now();
    let mut engine = Engine::new(def).unwrap();
    let build = now.elapsed();
    let now = Instant::now();
    engine.begin().unwrap();
    let source = "/f/source";
    assert_eq!(engine.scan().unwrap(), [source]);
    engine
        .report(
            source,
            1,
            Report::Init {
                task_id: "producer".into(),
            },
        )
        .unwrap();
    let warm = now.elapsed();

    let now = Instant::now();
    if release > 0 {
        engine
            .update(source, 1, source, Update::Meter("step", release as i64))
            .unwrap();
    }
    let report = now.elapsed();
    let now = Instant::now();
    let mut launched = engine.scan().unwrap();
    let elapsed = now.elapsed();
    assert_eq!(launched.len(), release);
    for (i, path) in launched.iter().enumerate() {
        assert_eq!(path, &format!("/f/g{}/t{}", i / 1000, i + 1));
        let task = engine.node(path).unwrap();
        assert_eq!(task.status(), Status::Submitted);
        assert_eq!(task.execution().attempt, Some(i as u64 + 2));
        assert_eq!(task.execution().try_no, 1);
    }
    launched.sort_unstable();
    let (used, holders) = engine.usage("/f", "work").unwrap();
    assert_eq!(used as usize, release);
    assert_eq!(holders, launched);
    assert_eq!(engine.node(source).unwrap().status(), Status::Active);
    assert!(engine.scan().unwrap().is_empty());
    println!(
        "{}",
        serde_json::json!({
            "backend":"standalone", "released":release, "bytes":bytes.len(),
            "parse_ns":parse.as_nanos(), "tree_and_binding_ns":build.as_nanos(),
            "warm_ns":warm.as_nanos(), "report_ns":report.as_nanos(), "scan_ns":elapsed.as_nanos(),
        })
    );
}

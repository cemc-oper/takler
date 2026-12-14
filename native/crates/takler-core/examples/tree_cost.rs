//! Single cold load. The example, never the scheduling library, observes Linux RSS.
use serde_json::json;
use std::{env, fs, hint::black_box, time::Instant};
use takler_core::{BuildStep, Engine};

fn resident_kib() -> Option<u64> {
    fs::read_to_string("/proc/self/status")
        .ok()?
        .lines()
        .find(|line| line.starts_with("VmRSS:"))?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

fn main() {
    let data = fs::read(env::args().nth(1).expect("definition path")).unwrap();
    let baseline = resident_kib();
    let mut mark = Instant::now();
    let def = serde_json::from_slice(&data).unwrap();
    let decode = mark.elapsed();
    let decoded = resident_kib();
    let mut stages = vec![];
    mark = Instant::now();
    let mut engine = Engine::build_observed(def, |step| {
        let elapsed = mark.elapsed();
        stages.push((step, elapsed.as_micros(), resident_kib()));
        mark = Instant::now();
    })
    .unwrap();
    assert_eq!(
        stages.iter().map(|s| s.0).collect::<Vec<_>>(),
        [
            BuildStep::Layout,
            BuildStep::Index,
            BuildStep::Expressions,
            BuildStep::Resources
        ]
    );
    let loaded = resident_kib();
    let count = engine.nodes().count();
    for n in engine.nodes() {
        assert!(std::ptr::eq(
            n,
            engine.lookup(engine.key(n.path()).unwrap()).unwrap()
        ));
    }
    mark = Instant::now();
    let exported = engine
        .flows()
        .map(|n| engine.definition(n.path()).unwrap())
        .collect::<Vec<_>>();
    let export = mark.elapsed();
    assert_eq!(exported.len(), engine.flows().count());
    black_box(exported);
    mark = Instant::now();
    let pinned = engine.pin_runtime().unwrap();
    let freeze = mark.elapsed();
    assert_eq!(pinned.nodes().count(), count);
    println!(
        "{}",
        json!({
            "nodes":count,"input_bytes":data.len(),"decode_us":decode.as_micros(),
            "baseline_kib":baseline,"decoded_kib":decoded,"loaded_kib":loaded,
            "stages":stages.iter().map(|(step,us,rss)|json!([format!("{step:?}"),us,rss])).collect::<Vec<_>>(),
            "export_us":export.as_micros(),"pin_us":freeze.as_micros(),"final_kib":resident_kib()
        })
    );
}

//! Offline diagnostic. The core does no I/O and contains no wall-clock probes.
use serde_json::json;
use std::{env, fs, hint::black_box, time::Instant};
use takler_core::{Engine, syntax::parse_trigger};

fn kib(key: &str) -> u64 {
    fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find(|l| l.starts_with(key))
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap()
}

fn main() {
    let input = fs::read(env::args().nth(1).unwrap()).unwrap();
    let mut engine = Engine::new(serde_json::from_slice(&input).unwrap()).unwrap();
    let paths: Vec<_> = engine
        .nodes()
        .filter(|n| n.attributes().trigger.is_some())
        .map(|n| n.path().to_owned())
        .collect();
    let owners: Vec<_> = paths.iter().map(|s| engine.key(s).unwrap()).collect();
    let texts: Vec<_> = owners
        .iter()
        .map(|&k| {
            engine
                .lookup(k)
                .unwrap()
                .attributes()
                .trigger
                .as_deref()
                .unwrap()
        })
        .collect();
    let rss = kib("VmRSS:");
    let start = Instant::now();
    let trees: Vec<_> = texts.iter().map(|s| parse_trigger(s).unwrap()).collect();
    let parse = start.elapsed();
    let parsed_rss = kib("VmRSS:");
    let source = engine.key("/f/source").unwrap();
    let start = Instant::now();
    for (&key, syntax) in owners.iter().zip(trees) {
        let bindings = engine.validate_parsed(key, syntax, false).unwrap();
        assert_eq!(bindings.len(), 1);
        assert_eq!(bindings[0].target, source);
        black_box(bindings);
    }
    let bind = start.elapsed();
    let evaluate = |engine: &Engine| {
        let start = Instant::now();
        for path in &paths {
            assert!(!black_box(engine.evaluate_trigger(path, false).unwrap()));
        }
        start.elapsed().as_micros()
    };
    let first = evaluate(&engine);
    let repeated: Vec<_> = (0..9).map(|_| evaluate(&engine)).collect();
    let new = engine.definition("/f").unwrap();
    let start = Instant::now();
    engine.replace("/f", new).unwrap();
    let replace = start.elapsed();
    let new_source = engine.key("/f/source").unwrap();
    assert_ne!(new_source, source);
    let post = evaluate(&engine);
    for p in &paths {
        assert_eq!(engine.bindings(p, false).unwrap()[0].target, new_source);
    }
    println!(
        "{}",
        json!({"predicates":paths.len(),"nodes":engine.nodes().count(),
        "rss_kib":rss,"parsed_rss_kib":parsed_rss,"peak_kib":kib("VmHWM:"),
        "parse_us":parse.as_micros(),"bind_us":bind.as_micros(),"replace_us":replace.as_micros(),
        "first_us":first,"repeated_us":repeated,"after_replace_us":post})
    );
}

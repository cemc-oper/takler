//! Replay the explicit built-in outcomes of the interleaved command generator.
use serde::Deserialize;
use serde_json::json;
use takler_core::{Command, Definition, Engine, Reply};

#[derive(Deserialize)]
struct Case {
    definition: Definition,
    commands: Vec<Command>,
}

fn main() {
    let case: Case = serde_json::from_reader(std::io::stdin().lock()).unwrap();
    let mut e = Engine::new(case.definition).unwrap();
    for command in case.commands {
        let result = e.apply(command);
        let submitted = match result.result.unwrap() {
            Reply::Submitted(paths) => paths,
            Reply::Done => vec![],
            other => panic!("unexpected response {other:?}"),
        };
        e.audit_resources().unwrap();
        let rows: Vec<_> = e
            .nodes()
            .map(|n| {
                let r = n.runtime();
                json!([
                    n.path(),
                    n.status(),
                    r.suspended,
                    r.execution.try_no,
                    r.execution.attempt.is_some(),
                    r.execution.task_id,
                    r.events,
                    r.meters,
                    r.time_free,
                    r.free_trigger,
                    r.complete_triggered,
                    r.repeat_value()
                ])
            })
            .collect();
        let (used, holders) = e.usage("/f", "pool").unwrap();
        println!(
            "{}",
            json!([rows, used, holders, submitted, e.service().running()])
        );
    }
}

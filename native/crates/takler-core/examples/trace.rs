//! Differential-test driver for small built-in definitions, no external jobs.
use serde::Deserialize;
use serde_json::json;
use takler_core::{Control, Definition, Engine, Report, Status};

#[derive(Deserialize)]
struct Case {
    definition: Definition,
    commands: Vec<(String, String)>,
}

fn main() {
    let case: Case = serde_json::from_reader(std::io::stdin().lock()).unwrap();
    let mut engine = Engine::new(case.definition).unwrap();
    engine.begin().unwrap();
    for (op, path) in case.commands {
        let attempt = engine.node(&path).unwrap().execution().attempt.unwrap_or(0);
        match op.as_str() {
            "scan" => {
                engine.scan().unwrap();
            }
            "complete" | "abort" | "init" => {
                let report = match op.as_str() {
                    "init" => Report::Init {
                        task_id: "job".into(),
                    },
                    "complete" => Report::Complete,
                    _ => Report::Abort {
                        reason: "test".into(),
                    },
                };
                engine.report(&path, attempt, report).unwrap()
            }
            _ => {
                let control = match op.as_str() {
                    "requeue" => Control::Requeue,
                    "suspend" => Control::Suspend,
                    "resume" => Control::Resume,
                    "force" => Control::Force {
                        status: Status::Queued,
                        recursive: false,
                    },
                    _ => panic!("unknown test operation"),
                };
                engine.control(&path, control).unwrap();
            }
        }
        let (used, holders) = engine.usage("/f", "slots").unwrap();
        let rows: Vec<_> = engine
            .nodes()
            .map(|n| {
                json!([
                    n.path(),
                    n.status(),
                    n.suspended(),
                    n.execution().try_no,
                    n.execution().attempt.is_some()
                ])
            })
            .collect();
        println!("{}", json!([rows, used, holders]));
    }
}

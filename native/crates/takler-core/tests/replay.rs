mod common;
use serde_json::{Value, json};
use takler_core::{Command, Engine, Error, Kind, Reply, Report};

fn step(e: &mut Engine, command: &Value) -> Result<Vec<String>, Error> {
    let cmd = match command["op"].as_str().unwrap() {
        "begin" => Command::Begin {
            flow: None,
            force: false,
        },
        "scan" => Command::Scan {},
        op => {
            let path = command["path"].as_str().unwrap().to_owned();
            let attempt = command["attempt"].as_u64().unwrap();
            let report = match op {
                "init" => Report::Init {
                    task_id: command["task_id"].as_str().unwrap().into(),
                },
                "abort" => Report::Abort {
                    reason: command["reason"].as_str().unwrap().into(),
                },
                "complete" => Report::Complete,
                _ => panic!("bad fixture command: {op}"),
            };
            Command::Report {
                path,
                attempt,
                report,
            }
        }
    };
    let before = e.revision();
    let outcome = e.apply(cmd);
    assert_eq!(
        outcome.revision,
        before + u64::from(outcome.changes.is_some())
    );
    match outcome.result? {
        Reply::Submitted(paths) => Ok(paths),
        Reply::Done => Ok(vec![]),
        other => panic!("unexpected replay reply {other:?}"),
    }
}

fn snapshot(e: &Engine, result: Result<Vec<String>, Error>) -> Value {
    let mut nodes = json!({});
    for n in e.nodes().filter(|n| n.kind() == Kind::Task) {
        let t = n.execution();
        nodes[n.path()] = json!({"status":n.status(),"generation":n.generation(),"attempt":t.attempt,"try_no":t.try_no,"task_id":t.task_id,"reason":t.reason,"timestamps":[t.submitted,t.started,t.ended]});
    }
    let (used, holders) = e.usage("/chain", "work").unwrap();
    let error = match &result {
        Ok(_) => None,
        Err(Error::AttemptMismatch) => Some("AttemptMismatchError"),
        Err(Error::ConflictingTaskId) => Some("ZombieError"),
        Err(other) => panic!("unexpected error: {other}"),
    };
    json!({"error":error,"submitted":result.unwrap_or_default(),"nodes":nodes,"flow": e.node("/chain").unwrap().status(),"used":used,"holders":holders})
}

fn compare(expected: &Value, actual: &Value, location: &str) -> Result<(), String> {
    if expected == actual {
        return Ok(());
    }
    if let (Some(a), Some(b)) = (expected.as_object(), actual.as_object()) {
        for (k, value) in a {
            if let Some(got) = b.get(k) {
                compare(value, got, &format!("{location} {k}"))?;
            } else {
                return Err(format!("{location} missing {k}"));
            }
        }
    }
    Err(format!("{location}: expected {expected}, got {actual}"))
}

fn replay(case: &Value) -> Result<usize, String> {
    let mut e = Engine::new(serde_json::from_value(case["definition"].clone()).unwrap()).unwrap();
    let steps = case["steps"].as_array().unwrap();
    for (i, s) in steps.iter().enumerate() {
        let result = step(&mut e, &s["command"]);
        compare(
            &s["expect"],
            &snapshot(&e, result),
            &format!("{} step {}", case["name"].as_str().unwrap(), i + 1),
        )?;
    }
    Ok(steps.len())
}

#[test]
fn match_every_python_step() {
    let data = common::fixture();
    let mut count = 0;
    for case in data["cases"].as_array().unwrap() {
        count += replay(case).unwrap();
    }
    assert_eq!(count, 80);
    let rejected = &data["rejected"];
    let err =
        Engine::new(serde_json::from_value(rejected["definition"].clone()).unwrap()).unwrap_err();
    assert!(matches!(err, Error::Definition {reason,..} if reason==rejected["error"]));
    assert_eq!(common::engine("serial").nodes().count(), 5);
}

#[test]
fn explain_the_first_mismatch() {
    let mut case = common::fixture()["cases"][0].take();
    case["steps"][4]["expect"]["nodes"]["/chain/left"]["status"] = json!("queued");
    case["steps"][6]["expect"]["used"] = json!(0);
    assert_eq!(
        replay(&case).unwrap_err(),
        r#"serial step 5 nodes /chain/left status: expected "queued", got "submitted""#
    );
}

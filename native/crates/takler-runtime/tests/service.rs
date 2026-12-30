use serde_json::{Value, json};
use takler_core::{Error, JobPassword, Status};
use takler_runtime::{Channel, Implementation, Moment, Notice, Progress, Request, Service};

fn exec(s: &mut Service, request: Value) -> Result<Value, Error> {
    s.command(
        serde_json::from_value(request).unwrap(),
        true,
        Moment::default(),
    )
}

fn pending(s: &mut Service) -> Vec<Notice> {
    let mut work = vec![];
    for _ in 0..100 {
        if !s.pending() {
            return work;
        }
        work.extend(s.advance(Moment::default()).unwrap());
    }
    panic!("unbounded work without new input")
}

fn example() -> Value {
    json!({
        "flow":{"type_id":"takler.flow","name":"f","children":[
            {"name":"a","type_id":"takler.task","events":[{"name":"ready"}],"meters":[{"name":"step","min_value":0,"max_value":100}]},
            {"name":"b","type_id":"takler.task","trigger":"./a:ready == set and ./a:step >= 2"},
            {"name":"c","type_id":"takler.task","trigger":"./a == complete"}
        ]},
        "actions":[
            ["/f/a",{"kind":"python","implementation":{"type_id":"demo.check","version":1},"inputs":{"file":"sample"}}],
            ["/f/b",{"kind":"inline"}],["/f/c",{"kind":"inline"}]
        ]
    })
}
fn named(s: &mut Service) -> (Value, Value) {
    s.register(
        Implementation {
            type_id: "demo.check".into(),
            version: 1,
        },
        Channel::Python,
        false,
    )
    .unwrap();
    let definition = exec(s, json!({"op":"load","document":example()})).unwrap();
    let run = exec(s, json!({"op":"begin","definition":definition})).unwrap();
    (definition, run)
}

fn state(s: &mut Service, path: &str) -> Value {
    exec(s, json!({"op":"inspect","path":path})).unwrap()["state"].clone()
}

#[test]
fn capabilities_check_only_requested_stable_versions_without_a_commit() {
    let mut s = Service::new(1, 1).unwrap();
    for (name, temporary) in [("demo.one", false), ("demo.two", true)] {
        s.register(
            Implementation {
                type_id: name.into(),
                version: 2,
            },
            Channel::Python,
            temporary,
        )
        .unwrap();
    }
    let before = s.epoch();
    let one = json!({"type_id":"demo.one","version":2});
    let two = json!({"type_id":"demo.two","version":2});
    let request = |tasks: Vec<Value>| json!({"op":"capabilities","tasks":tasks});
    let response = exec(&mut s, request(vec![one.clone(), two])).unwrap();
    assert_eq!(
        response["tasks"],
        json!({"demo.one@2":"python","demo.two@2":null})
    );
    assert_eq!(response["embedded_api"], takler_runtime::EMBEDDED_API);
    assert_eq!(
        response["limits"]["task_bytes"],
        takler_runtime::MAX_PAYLOAD
    );
    assert!(exec(&mut s, request(vec![one.clone(); 256])).is_ok());
    assert!(exec(&mut s, request(vec![one; 257])).is_err());
    assert!(
        exec(
            &mut s,
            request(vec![json!({"type_id":"invalid","version":1})])
        )
        .is_err()
    );
    assert_eq!(before, s.epoch());
    assert!(!s.pending());
}

#[test]
fn event_and_meter_open_an_independent_branch_before_the_function_returns() {
    let mut s = Service::new(1, 0).unwrap();
    assert_eq!(
        exec(&mut s, json!({"op":"status"})).unwrap()["flows"],
        json!([])
    );
    assert!(exec(&mut s, json!({"op":"load","document":example()})).is_err());
    let (definition, run) = named(&mut s);
    let notices = pending(&mut s);
    assert_eq!(notices.len(), 1);
    let n = notices[0];
    let work = s.launch(n).unwrap().unwrap();
    assert_eq!(work.implementation, "demo.check@1");
    assert_eq!(
        serde_json::from_slice::<Value>(&work.inputs).unwrap(),
        json!({"file":"sample"})
    );
    let pw = work.grant.password;
    assert!(exec(&mut s, json!({"op":"begin","definition":definition})).is_err());
    let event = || Progress::Event {
        name: "ready".into(),
        value: true,
    };
    assert!(
        s.progress(n.attempt, &JobPassword::new("other".into()), event())
            .is_err()
    );
    s.progress(n.attempt, &pw, event()).unwrap();
    let first = s.epoch();
    s.progress(n.attempt, &pw, event()).unwrap();
    assert_eq!(s.epoch(), first);
    pending(&mut s);
    assert_eq!(state(&mut s, "/f/b"), "queued");
    let pinned = s.pin().unwrap();
    s.progress(
        n.attempt,
        &pw,
        Progress::Meter {
            name: "step".into(),
            value: 2,
        },
    )
    .unwrap();
    assert!(pending(&mut s).is_empty());
    assert_eq!(state(&mut s, "/f/b"), "complete");
    assert_eq!(state(&mut s, "/f/c"), "queued");
    assert_eq!(pinned.node("/f/b").unwrap().runtime.status, Status::Queued);
    let view = exec(&mut s, json!({"op":"inspect","path":"/f/a"})).unwrap();
    assert!(!view.to_string().contains(pw.expose()));
    assert_eq!(view["events"]["ready"], true);
    assert_eq!(view["meters"]["step"], 2);
    s.progress(
        n.attempt,
        &pw,
        Progress::Complete {
            result: json!({"ok":true}),
        },
    )
    .unwrap();
    pending(&mut s);
    let answer = exec(&mut s, json!({"op":"result","run":run})).unwrap();
    assert_eq!(answer["state"], "complete");
    assert_eq!(answer["outputs"]["/f/a"]["ok"], true);
    assert!(!s.busy());
    assert!(s.progress(n.attempt, &pw, event()).is_err());
}

#[test]
fn a_saturated_executor_cannot_stall_the_clock_or_another_flow() {
    let mut s = Service::new(1, 0).unwrap();
    named(&mut s);
    let notice = pending(&mut s)[0];
    s.launch(notice).unwrap().unwrap();
    let mut doc = example();
    doc["flow"]["name"] = json!("g");
    doc["flow"]["children"][1]["trigger"] = Value::Null;
    doc["flow"]["children"][1]["times"] = json!([{"time":"00:01"}]);
    for name in ["a", "b", "c"].iter().enumerate() {
        doc["actions"][name.0][0] = json!(format!("/g/{}", name.1));
    }
    let def = exec(&mut s, json!({"op":"load","document":doc})).unwrap();
    assert_eq!(pending(&mut s), []);
    assert_eq!(state(&mut s, "/g/b"), "unknown");
    exec(&mut s, json!({"op":"begin","definition":def,"delay_ms":80})).unwrap();
    assert_eq!(s.next_due(), Some(80));
    pending(&mut s);
    s.tick(Moment {
        elapsed_ms: 79,
        utc_seconds: 59,
    })
    .unwrap();
    pending(&mut s);
    assert_eq!(state(&mut s, "/g/b"), "queued");
    s.tick(Moment {
        elapsed_ms: 80,
        utc_seconds: 60,
    })
    .unwrap();
    assert_eq!(pending(&mut s), []);
    assert_eq!(state(&mut s, "/g/a"), "queued");
    assert_eq!(state(&mut s, "/g/b"), "complete");
    assert_eq!(state(&mut s, "/f/a"), "active");
    assert!(s.next_due().is_none());
    let view = exec(&mut s, json!({"op":"status"})).unwrap();
    assert!(view["metrics"]["deferred"].as_u64().unwrap() > 0);
    assert_eq!(view["python_free"], 0);
}

#[test]
fn cancellation_waits_for_a_real_exit_and_protects_replacement() {
    let mut s = Service::new(1, 0).unwrap();
    let (_, run) = named(&mut s);
    let n = pending(&mut s)[0];
    let grant = s.launch(n).unwrap().unwrap().grant;
    let replace = || json!({"op":"load","replace":run,"document":example()});
    let result = || json!({"op":"result","run":run});
    exec(&mut s, json!({"op":"cancel","run":run})).unwrap();
    assert!(s.cancellation_requested(n.attempt));
    assert_eq!(exec(&mut s, result()).unwrap()["state"], "cancelling");
    assert!(exec(&mut s, replace()).is_err());
    s.progress(
        n.attempt,
        &grant.password,
        Progress::Abort {
            reason: "cancelled".into(),
        },
    )
    .unwrap();
    assert_eq!(exec(&mut s, result()).unwrap()["state"], "cancelled");
    let second = exec(&mut s, replace()).unwrap();
    assert_ne!(run["generation"], second["generation"]);
    assert_eq!(exec(&mut s, result()).unwrap()["state"], "replaced");
    assert!(pending(&mut s).is_empty());
    assert!(exec(&mut s, json!({"op":"begin","definition":run,"force":true})).is_err());
    exec(&mut s, json!({"op":"begin","definition":second})).unwrap();
    let another = pending(&mut s);
    assert_eq!(another.len(), 1);
    assert_ne!(another[0].attempt, n.attempt);
    assert!(
        s.progress(
            n.attempt,
            &grant.password,
            Progress::Complete {
                result: Value::Null
            }
        )
        .is_err()
    );
}

#[test]
fn failure_reaches_a_terminal_result_despite_a_blocked_successor() {
    let mut s = Service::new(1, 0).unwrap();
    let (_, run) = named(&mut s);
    let n = pending(&mut s)[0];
    let grant = s.launch(n).unwrap().unwrap().grant;
    exec(&mut s, json!({"op":"halt"})).unwrap();
    s.progress(
        n.attempt,
        &grant.password,
        Progress::Abort {
            reason: "no input".into(),
        },
    )
    .unwrap();
    exec(&mut s, json!({"op":"restart"})).unwrap();
    pending(&mut s);
    let answer = exec(&mut s, json!({"op":"result","run":run})).unwrap();
    assert_eq!(answer["state"], "failed");
    assert_eq!(answer["failure"]["reason"], "no input");
    assert_eq!(state(&mut s, "/f/c"), "queued");
    let next = exec(&mut s, json!({"op":"begin","definition":run,"force":true})).unwrap();
    assert_eq!(next["run"], 2);
    assert_eq!(
        exec(&mut s, json!({"op":"result","run":run})).unwrap()["state"],
        "replaced"
    );
}

#[test]
fn a_late_error_is_inspectable_but_never_overwrites_a_child_result() {
    use takler_runtime::{CommandExit, CommandReceipt};
    let mut s = Service::new(0, 1).unwrap();
    s.register(
        Implementation {
            type_id: "site.submit".into(),
            version: 1,
        },
        Channel::Shell,
        false,
    )
    .unwrap();
    let doc = json!({
        "flow":{"type_id":"takler.flow","name":"f","children":[{"name":"job","type_id":"takler.shell"}]},
        "actions":[["/f/job",{"kind":"shell","implementation":{"type_id":"site.submit","version":1}}]]
    });
    let definition = exec(&mut s, json!({"op":"load","document":doc})).unwrap();
    let run = exec(&mut s, json!({"op":"begin","definition":definition})).unwrap();
    let n = pending(&mut s)[0];
    let work = s.launch(n).unwrap().unwrap();
    s.progress(
        n.attempt,
        &work.grant.password,
        Progress::Complete { result: json!(3) },
    )
    .unwrap();
    let receipt = CommandReceipt {
        outcome: CommandExit::Unknown,
        code: Some(42),
        failure: Some("exit".into()),
        prepare_us: 80,
        command_us: 1320,
    };
    s.command_receipt(n, receipt).unwrap();
    assert!(s.command_exit(n, CommandExit::Success).is_err());
    let command = json!({"op":"inspect","path":"/f/job"});
    let view = exec(&mut s, command.clone()).unwrap();
    assert_eq!(view["state"], "complete");
    assert_eq!(view["command"]["attempt"], n.attempt);
    assert_eq!(view["command"]["receipt"]["code"], 42);
    assert_eq!(view["command"]["receipt"]["command_us"], 1320);
    assert!(!view.to_string().contains(work.grant.password.expose()));
    exec(&mut s, json!({"op":"begin","definition":run,"force":true})).unwrap();
    assert_eq!(exec(&mut s, command).unwrap()["command"], Value::Null);
}

#[test]
fn status_groups_attempts_without_losing_uncertainty_or_mixing_flow_names() {
    use takler_runtime::CommandExit;

    let mut s = Service::new(0, 4).unwrap();
    s.register(
        Implementation {
            type_id: "site.submit".into(),
            version: 1,
        },
        Channel::Shell,
        false,
    )
    .unwrap();
    let mut handles = vec![];
    for name in ["f", "ff", "later", "loaded"] {
        let actions = ["a", "b"].map(|task| {
            json!([
                format!("/{name}/{task}"),
                {"kind":"shell","implementation":{"type_id":"site.submit","version":1}}
            ])
        });
        let load = json!({"op":"load","document":{
            "flow":{"type_id":"takler.flow","name":name,"children":[
                {"name":"a","type_id":"takler.shell"}, {"name":"b","type_id":"takler.shell"}
            ]}, "actions":actions
        }});
        let definition = exec(&mut s, load).unwrap();
        let handle = if name == "loaded" {
            definition
        } else {
            let delay = if name == "later" { 80 } else { 0 };
            exec(
                &mut s,
                json!({"op":"begin","definition":definition,"delay_ms":delay}),
            )
            .unwrap()
        };
        handles.push(handle);
    }
    let check = |s: &mut Service, inflight, first, second| {
        let epoch = s.epoch();
        let view = exec(s, json!({"op":"status"})).unwrap();
        assert_eq!(view["inflight"], inflight);
        assert_eq!(view["flows"].as_array().unwrap().len(), 4);
        for (i, expected) in [first, second, "scheduled", "loaded"].iter().enumerate() {
            let row = &view["flows"][i];
            assert_eq!(row["handle"], handles[i]);
            assert_eq!(row["state"], *expected);
            let one = exec(s, json!({"op":"result","run":handles[i]})).unwrap();
            assert_eq!(row["state"], one["state"]);
        }
        assert_eq!(s.epoch(), epoch);
    };
    let mut jobs = std::collections::BTreeMap::new();
    let notices = pending(&mut s);
    assert_eq!(notices.len(), 4);
    check(&mut s, 4, "running", "running");
    for notice in notices {
        let grant = s.launch(notice).unwrap().unwrap().grant;
        // The uncertain attempt comes first in one flow and last in the other.
        let exit = match grant.ticket.path.as_str() {
            "/f/a" | "/ff/b" => CommandExit::Unknown,
            _ => CommandExit::Success,
        };
        s.command_exit(notice, exit).unwrap();
        jobs.insert(grant.ticket.path, (notice.attempt, grant.password));
    }
    exec(&mut s, json!({"op":"cancel","run":handles[0]})).unwrap();
    check(&mut s, 4, "uncertain", "uncertain");
    for (path, left, first, second) in [
        ("/f/a", 3, "cancelling", "uncertain"),
        ("/ff/b", 2, "cancelling", "running"),
        ("/f/b", 1, "cancelled", "running"),
        ("/ff/a", 0, "cancelled", "complete"),
    ] {
        let (id, key) = jobs.remove(path).unwrap();
        s.progress(
            id,
            &key,
            Progress::Complete {
                result: Value::Null,
            },
        )
        .unwrap();
        check(&mut s, left, first, second);
    }
}

#[test]
fn management_cannot_install_code_grant_execution_or_forge_a_worker_exit() {
    for op in ["register", "install", "launch", "command_exit", "report"] {
        assert!(serde_json::from_value::<Request>(json!({"op":op})).is_err());
    }
}

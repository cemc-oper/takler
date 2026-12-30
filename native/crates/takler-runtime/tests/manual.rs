//! Manual actions must use the same owner and attempt fences as scheduling.
mod support;
use serde_json::{Value, json};
use support::*;
use takler_runtime::{Channel, CommandExit, Moment, Progress, Service};

const TASK: &str = "/f/g/job";

fn reject(s: &mut Service, input: Value, reason: &str) {
    let before = request(s, json!({"op":"status"}));
    let err = s
        .command(
            serde_json::from_value(input).unwrap(),
            false,
            Moment::default(),
        )
        .unwrap_err();
    assert!(err.to_string().contains(reason), "{err}");
    assert_eq!(request(s, json!({"op":"status"})), before);
}

fn blocked(s: &mut Service, run: &Value, reason: &str) {
    for path in TARGETS {
        for mut cmd in [
            json!({"op":"requeue"}),
            json!({"op":"force","state":"complete","recursive":true}),
            json!({"op":"free_dep","dependency":"all"}),
        ] {
            cmd["expected"] = run.clone();
            cmd["path"] = json!(path);
            reject(s, cmd, reason);
        }
    }
}

#[test]
fn manual_run_reserves_once_and_rechecks_suspension_at_launch() {
    for channel in [Channel::Python, Channel::Shell] {
        let (mut s, mut doc) = tree(channel);
        doc["flow"]["children"][0]["trigger"] = json!("/f/other == aborted");
        let run = start(&mut s, doc);
        let handle = serde_json::from_value(run.clone()).unwrap();
        assert!(schedule(&mut s).is_empty());
        for path in TARGETS {
            request(&mut s, json!({"op":"suspend","path":path}));
            assert!(s.run_task(TASK, &handle).is_err());
            request(&mut s, json!({"op":"resume","path":path}));
        }
        request(&mut s, json!({"op":"halt"}));
        assert!(s.run_task(TASK, &handle).is_err());
        request(&mut s, json!({"op":"restart"}));
        let (row, first) = s.run_task(TASK, &handle).unwrap();
        assert_eq!(first.len(), 1);
        assert_eq!(first[0].attempt, row["attempt"]);
        assert!(s.run_task(TASK, &handle).is_err());
        request(&mut s, json!({"op":"suspend","path":"/f/g"}));
        assert!(s.launch(first[0]).unwrap().is_none());
        occupancy(&mut s, 0);
        request(&mut s, json!({"op":"resume","path":"/f/g"}));
        assert!(schedule(&mut s).is_empty()); // no sticky FreeDep
        let (_, next) = s.run_task(TASK, &handle).unwrap();
        assert_ne!(first[0].attempt, next[0].attempt);
        let w = s.launch(next[0]).unwrap().unwrap();
        assert!(s.run_task(TASK, &handle).is_err());
        assert!(s.launch(next[0]).is_err());
        s.progress(
            next[0].attempt,
            &w.grant.password,
            Progress::Complete {
                result: Value::Null,
            },
        )
        .unwrap();
        if channel == Channel::Shell {
            s.command_exit(next[0], CommandExit::Success).unwrap();
        }
        assert!(s.run_task(TASK, &handle).is_err());
        occupancy(&mut s, 0);
    }
}

#[test]
fn manual_edits_cannot_retire_a_grant_or_change_its_resources() {
    for channel in [Channel::Python, Channel::Shell] {
        let (mut s, doc) = tree(channel);
        let run = start(&mut s, doc);
        let n = schedule(&mut s)[0];
        blocked(&mut s, &run, "outstanding");
        occupancy(&mut s, 1);
        let w = s.launch(n).unwrap().unwrap();
        blocked(&mut s, &run, "outstanding");
        // Other work in this same flow remains controllable.
        request(
            &mut s,
            json!({"op":"requeue","expected":run,"path":"/f/other"}),
        );
        occupancy(&mut s, 1);
        let complete = Progress::Complete {
            result: json!("answer"),
        };
        s.progress(n.attempt, &w.grant.password, complete).unwrap();
        if channel == Channel::Shell {
            blocked(&mut s, &run, "outstanding");
            s.command_exit(n, CommandExit::Success).unwrap();
            assert!(!inspect(&mut s, TASK)["command"].is_null());
        }
        occupancy(&mut s, 0);
        assert!(schedule(&mut s).is_empty()); // finish the requeued sibling
        let result = json!({"op":"result","run":run});
        assert_eq!(request(&mut s, result.clone())["outputs"][TASK], "answer");
        request(&mut s, json!({"op":"suspend","path":TASK}));
        let requeued = request(&mut s, json!({"op":"requeue","path":"/f/g","expected":run}));
        assert_eq!(requeued["state"], "queued");
        assert!(request(&mut s, result.clone())["outputs"].is_null());
        let row = inspect(&mut s, TASK);
        assert!(row["command"].is_null());
        assert_eq!(row["suspended"], true);
        assert_eq!(row["execution"]["try_no"], 0);
        assert!(
            s.progress(
                n.attempt,
                &w.grant.password,
                Progress::Abort {
                    reason: "late".into()
                }
            )
            .is_err()
        );
        assert!(schedule(&mut s).is_empty());
        assert_eq!(inspect(&mut s, "/f")["state"], "queued");
        request(
            &mut s,
            json!({"op":"force","path":TASK,"state":"complete","expected":run}),
        );
        assert_eq!(request(&mut s, result)["outputs"], json!({}));
    }
}

#[test]
fn a_coalesced_subtree_force_clears_old_checks_even_beyond_the_change_limit() {
    let (mut s, mut doc) = tree(Channel::Python);
    let group = &mut doc["flow"]["children"][0];
    group["children"] = json!((0..2050).map(|i|
        json!({"type_id":"takler.task","name":format!("x{i}"),"trigger":"/f/other == aborted"})
    ).collect::<Vec<_>>());
    doc["actions"] = json!(
        (0..2050)
            .map(|i| json!([format!("/f/g/x{i}"),{"kind":"inline"}]))
            .chain([json!(["/f/other",{"kind":"inline"}])])
            .collect::<Vec<_>>()
    );
    let run = start(&mut s, doc);
    while s.pending() {
        assert!(s.advance(Moment::default()).unwrap().is_empty());
    }
    let tail = "/f/g/x2049";
    assert_eq!(inspect(&mut s, tail)["observation"]["reason"], "dependency");
    request(
        &mut s,
        json!({"op":"force","path":"/f/g","state":"complete","recursive":true,"expected":run}),
    );
    let row = inspect(&mut s, tail);
    assert_eq!(row["state"], "complete");
    assert!(row["observation"].is_null());
}

#[test]
fn manual_edits_preserve_ambiguous_and_cancelling_work() {
    let (mut s, doc) = tree(Channel::Shell);
    let run = start(&mut s, doc);
    let n = schedule(&mut s)[0];
    let w = s.launch(n).unwrap().unwrap();
    s.command_exit(n, CommandExit::Unknown).unwrap();
    blocked(&mut s, &run, "outstanding");
    request(&mut s, json!({"op":"cancel","run":run}));
    blocked(&mut s, &run, "cancelled");
    assert_eq!(inspect(&mut s, "/f")["limits"]["slot"], 1);
    s.progress(
        n.attempt,
        &w.grant.password,
        Progress::Complete {
            result: Value::Null,
        },
    )
    .unwrap();
    occupancy(&mut s, 0);
    blocked(&mut s, &run, "cancelled");
}

#[test]
fn only_explicit_scoped_terminal_forces_and_dependency_releases_are_allowed() {
    let (mut s, mut doc) = tree(Channel::Python);
    doc["flow"]["children"][0]["trigger"] = json!("/f/other == aborted");
    doc["flow"]["children"][0]["children"][0]["times"] = json!([{"time":"20:00"}]);
    let definition = request(&mut s, json!({"op":"load","document":doc}));
    blocked(&mut s, &definition, "not begun");
    let run = request(&mut s, json!({"op":"begin","definition":definition}));
    blocked(&mut s, &definition, "stale");
    assert!(schedule(&mut s).is_empty());
    reject(
        &mut s,
        json!({"op":"force","state":"active","path":TASK,"expected":run}),
        "manufacture",
    );
    reject(
        &mut s,
        json!({"op":"force","state":"complete","path":"/f/g","expected":run}),
        "recursive",
    );
    reject(
        &mut s,
        json!({"op":"requeue","path":"/f2/x","expected":run}),
        "outside",
    );
    request(
        &mut s,
        json!({"op":"force","state":"complete","recursive":true,"path":"/f/g","expected":run}),
    );
    assert_eq!(inspect(&mut s, "/f")["state"], "complete");
    assert_eq!(inspect(&mut s, TASK)["execution"]["try_no"], 0);
    request(&mut s, json!({"op":"requeue","path":"/f/g","expected":run}));
    request(
        &mut s,
        json!({"op":"free_dep","dependency":"trigger","path":"/f/g","expected":run}),
    );
    assert!(schedule(&mut s).is_empty());
    request(
        &mut s,
        json!({"op":"free_dep","dependency":"time","path":TASK,"expected":run}),
    );
    assert_eq!(schedule(&mut s).len(), 1);
    occupancy(&mut s, 1);
}

//! Automatic subtree changes must not hide grants or previous-iteration outputs.
mod support;
use serde_json::{Value, json};
use support::*;
use takler_runtime::{Channel, CommandExit, Moment, Progress, Service};

const JOB: &str = "/f/g/job";

fn repeat() -> Value {
    json!({"type_id":"takler.repeat.date","name":"DAY","start_date":"20280228","end_date":"20280301"})
}

fn branch(channel: Channel) -> (Service, Value) {
    let (service, mut doc) = tree(channel);
    doc["flow"]["events"] = json!([{"name":"skip"}]);
    doc["flow"]["children"][0]["complete_trigger"] = json!("/f:skip == set");
    doc["flow"]["children"][0]["children"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"tail","type_id":"takler.task","trigger":"/f/g/job == complete"}));
    doc["actions"]
        .as_array_mut()
        .unwrap()
        .push(json!(["/f/g/tail",{"kind":"inline"}]));
    (service, doc)
}

#[test]
fn completion_rechecks_reservations_and_waits_for_a_real_execution() {
    for channel in [Channel::Python, Channel::Shell] {
        for claim in [false, true] {
            let (mut s, doc) = branch(channel);
            let handle = start(&mut s, doc);
            let notice = schedule(&mut s)[0];
            let w = claim.then(|| s.launch(notice).unwrap().unwrap());
            request(
                &mut s,
                json!({"op":"set_event","path":"/f","name":"skip","value":true,"expected":handle}),
            );
            assert!(schedule(&mut s).is_empty());
            occupancy(&mut s, 1);
            assert_eq!(
                inspect(&mut s, "/f/g")["observation"]["reason"],
                "completion_wait"
            );
            if let Some(w) = w {
                s.progress(
                    notice.attempt,
                    &w.grant.password,
                    Progress::Complete { result: json!(1) },
                )
                .unwrap();
                if channel == Channel::Shell {
                    occupancy(&mut s, 1);
                    assert!(
                        s.progress(
                            notice.attempt,
                            &w.grant.password,
                            Progress::Complete { result: json!(2) }
                        )
                        .is_err()
                    );
                    assert!(schedule(&mut s).is_empty());
                    s.command_exit(notice, CommandExit::Unknown).unwrap();
                }
            } else {
                assert!(s.launch(notice).unwrap().is_none());
            }
            assert!(schedule(&mut s).is_empty());
            occupancy(&mut s, 0);
            let skip = inspect(&mut s, "/f/g");
            assert_eq!(skip["state"], "complete");
            assert_eq!(skip["complete_triggered"], true);
            assert_eq!(
                inspect(&mut s, JOB)["execution"]["try_no"],
                u64::from(claim)
            );
            assert_eq!(inspect(&mut s, "/f/g/tail")["execution"]["try_no"], 0);
            let result = request(&mut s, json!({"op":"result","run":handle}));
            assert_eq!(result["state"], "complete");
            assert_eq!(
                result["outputs"][JOB],
                if claim { json!(1) } else { Value::Null }
            );
        }
    }
}

#[test]
fn repeated_grants_bind_the_date_and_wait_for_both_halves_of_shell_completion() {
    for channel in [Channel::Python, Channel::Shell] {
        for (depth, target) in TARGETS.into_iter().enumerate() {
            let (mut s, mut doc) = tree(channel);
            let mut root = &mut doc["flow"];
            for _ in 0..depth {
                root = &mut root["children"][0];
            }
            root["repeat"] = repeat();
            let run = start(&mut s, doc);
            let mut last = 0;
            for day in [20280228, 20280229, 20280301] {
                let notices = schedule(&mut s);
                assert_eq!(notices.len(), 1);
                let n = notices[0];
                assert!(n.attempt > last);
                last = n.attempt;
                let w = s.launch(n).unwrap().unwrap();
                assert_eq!(w.repeats["DAY"], day);
                assert_eq!(w.grant.ticket.try_no, 1);
                occupancy(&mut s, 1);
                let result = if day == 20280301 {
                    Value::Null
                } else {
                    json!(day)
                };
                if channel == Channel::Shell && day == 20280229 {
                    s.command_exit(n, CommandExit::Success).unwrap();
                }
                s.progress(n.attempt, &w.grant.password, Progress::Complete { result })
                    .unwrap();
                if channel == Channel::Shell && day != 20280229 {
                    assert_eq!(inspect(&mut s, target)["repeat"], day);
                    assert!(schedule(&mut s).is_empty());
                    occupancy(&mut s, 1);
                    s.command_exit(n, CommandExit::Success).unwrap();
                }
                occupancy(&mut s, 0);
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
                if day != 20280301 {
                    let state = inspect(&mut s, JOB);
                    assert_eq!(state["execution"]["try_no"], 0);
                    assert!(state["command"].is_null());
                }
            }
            assert!(schedule(&mut s).is_empty());
            let result = request(&mut s, json!({"op":"result","run":run}));
            assert_eq!(result["state"], "complete");
            assert_eq!(result["outputs"], json!({}));
        }
    }
}

#[test]
fn only_definitive_live_shell_failures_get_a_second_attempt() {
    for cause in [
        "not_started",
        "child_first",
        "command_first",
        "unknown",
        "cancel",
        "loss",
    ] {
        let (mut s, mut doc) = tree(Channel::Shell);
        doc["flow"]["children"][0]["children"][0]["max_tries"] = json!(2);
        let run = start(&mut s, doc);
        let n = schedule(&mut s)[0];
        let w = s.launch(n).unwrap().unwrap();
        let abort = || Progress::Abort {
            reason: "rejected".into(),
        };
        match cause {
            "not_started" => s.command_exit(n, CommandExit::NotStarted).unwrap(),
            "child_first" => {
                s.progress(n.attempt, &w.grant.password, abort()).unwrap();
                assert!(schedule(&mut s).is_empty());
                occupancy(&mut s, 1);
                s.command_exit(n, CommandExit::Success).unwrap();
            }
            "unknown" => {
                s.command_exit(n, CommandExit::Unknown).unwrap();
                assert!(schedule(&mut s).is_empty());
                assert_eq!(inspect(&mut s, "/f")["limits"]["slot"], 1);
                let input = json!({"op":"reconcile","run":run,"attempt":n.attempt,
                    "attempt_id":w.grant.attempt_id,"evidence":"receipt","outcome":{"kind":"abort","reason":"failed"}});
                s.command(
                    serde_json::from_value(input).unwrap(),
                    true,
                    Moment::default(),
                )
                .unwrap();
            }
            "loss" => {
                s.progress(n.attempt, &w.grant.password, abort()).unwrap();
                s.protect_recovery().unwrap();
            }
            _ => {
                s.command_exit(n, CommandExit::Success).unwrap();
                if cause == "cancel" {
                    request(&mut s, json!({"op":"cancel","run":run}));
                }
                s.progress(n.attempt, &w.grant.password, abort()).unwrap();
            }
        }
        occupancy(&mut s, 0);
        if matches!(cause, "unknown" | "cancel" | "loss") {
            assert!(schedule(&mut s).is_empty());
            assert_eq!(inspect(&mut s, JOB)["state"], "aborted");
            assert_eq!(
                request(&mut s, json!({"op":"status"}))["metrics"]["retries"],
                0
            );
            continue;
        }
        let next = schedule(&mut s)[0];
        assert_ne!(next.attempt, n.attempt);
        let newer = s.launch(next).unwrap().unwrap();
        assert_eq!(newer.grant.ticket.try_no, 2);
        assert!(s.progress(n.attempt, &w.grant.password, abort()).is_err());
        occupancy(&mut s, 1);
        s.command_exit(next, CommandExit::NotStarted).unwrap();
        assert!(schedule(&mut s).is_empty());
        occupancy(&mut s, 0);
        assert_eq!(
            request(&mut s, json!({"op":"result","run":run}))["state"],
            "failed"
        );
        assert_eq!(
            request(&mut s, json!({"op":"status"}))["metrics"]["retries"],
            1
        );
    }
}

#[test]
fn calendar_and_repeat_progress_are_separate_and_invalid_definitions_are_atomic() {
    let (mut s, mut doc) = tree(Channel::Python);
    let node = &mut doc["flow"]["children"][0];
    node["repeat"] = repeat();
    node["times"] = json!([{"time":"02:00"}]);
    let mut bad = doc.clone();
    bad["flow"]["children"][0]["repeat"]["step"] = json!(0);
    let input = json!({"op":"load","document":bad});
    assert!(
        s.command(
            serde_json::from_value(input).unwrap(),
            false,
            Moment::default()
        )
        .is_err()
    );
    assert_eq!(request(&mut s, json!({"op":"status"}))["flows"], json!([]));
    start(&mut s, doc);
    assert!(schedule(&mut s).is_empty());
    s.tick(Moment {
        elapsed_ms: 1,
        utc_seconds: 7200,
    })
    .unwrap();
    let notice = schedule(&mut s)[0];
    let w = s.launch(notice).unwrap().unwrap();
    s.tick(Moment {
        elapsed_ms: 2,
        utc_seconds: 7260,
    })
    .unwrap();
    s.progress(
        notice.attempt,
        &w.grant.password,
        Progress::Complete {
            result: Value::Null,
        },
    )
    .unwrap();
    assert!(schedule(&mut s).is_empty());
    assert_eq!(inspect(&mut s, "/f/g")["repeat"], 20280229);
    s.tick(Moment {
        elapsed_ms: 3,
        utc_seconds: 86400 + 7200,
    })
    .unwrap();
    assert_eq!(schedule(&mut s).len(), 1);
}

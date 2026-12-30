//! The same recovery barrier is used after one or several interruptions.
use serde_json::{Value, json};
use takler_core::Error;
use takler_runtime::{Channel, CommandExit, Implementation, Moment, Notice, Progress, Service};

fn request(s: &mut Service, msg: Value, local: bool) -> Result<Value, Error> {
    s.command(
        serde_json::from_value(msg).unwrap(),
        local,
        Moment::default(),
    )
}

fn register(s: &mut Service, channel: Channel, version: u32) -> Result<(), Error> {
    s.register(
        Implementation {
            type_id: "test.action".into(),
            version,
        },
        channel,
        false,
    )
}

fn ready(channel: Channel) -> (Service, Value, Notice) {
    let mut s = Service::new(1, 1).unwrap();
    register(&mut s, channel, 3).unwrap();
    let (kind, action) = match channel {
        Channel::Python => ("takler.task", json!({"kind":"python","inputs":{}})),
        Channel::Shell => ("takler.shell", json!({"kind":"shell"})),
    };
    let mut operation = action;
    operation["implementation"] = json!({"type_id":"test.action","version":3});
    let document = json!({
        "flow":{"name":"f","type_id":"takler.flow","children":[{"name":"a","type_id":kind}]},
        "actions":[["/f/a",operation]],
    });
    let def = request(&mut s, json!({"op":"load","document":document}), true).unwrap();
    let run = request(&mut s, json!({"op":"begin","definition":def}), true).unwrap();
    let n = s.advance(Moment::default()).unwrap()[0];
    (s, run, n)
}

#[test]
fn unclaimed_work_loses_its_old_permission_and_requires_real_registration() {
    let (mut s, run, n) = ready(Channel::Python);
    s.protect_recovery().unwrap();
    assert!(!s.busy());
    assert!(s.launch(n).is_err());
    let status = request(&mut s, json!({"op":"status"}), true).unwrap();
    assert_eq!(status["missing"], json!({"test.action@3":"python"}));
    assert_eq!(status["python_free"], 1);
    assert_eq!(status["running"], false);
    assert_eq!(status["recovering"], true);
    for action in [
        json!({"op":"restart"}),
        json!({"op":"cancel","run":run}),
        json!({"op":"resume","path":"/f"}),
    ] {
        assert!(request(&mut s, action, true).is_err());
    }
    let release = json!({"op":"finish_recovery"});
    register(&mut s, Channel::Python, 4).unwrap();
    assert!(register(&mut s, Channel::Shell, 3).is_err());
    assert!(request(&mut s, release.clone(), true).is_err());
    register(&mut s, Channel::Python, 3).unwrap();
    assert!(request(&mut s, release.clone(), false).is_err());
    request(&mut s, release, true).unwrap();
    assert!(!s.pending());
    request(&mut s, json!({"op":"restart"}), true).unwrap();
    let fresh = s.advance(Moment::default()).unwrap()[0];
    assert_ne!(n.attempt, fresh.attempt);
    assert!(s.launch(n).is_err());
    assert!(s.launch(fresh).unwrap().is_some());
}

#[test]
fn a_review_cannot_mix_attempts_versions_or_owners() {
    let (mut s, run, n) = ready(Channel::Shell);
    let grant = s.launch(n).unwrap().unwrap().grant;
    s.command_exit(n, CommandExit::Success).unwrap();
    s.protect_recovery().unwrap();
    let caps = json!({"op":"recovery_capabilities"});
    let page = json!({"op":"recovery_inspect","start":0,"limit":1});
    for action in [caps.clone(), page.clone()] {
        assert!(request(&mut s, action, false).is_err());
    }
    let info = request(&mut s, caps, true).unwrap();
    let items = request(&mut s, page.clone(), true).unwrap();
    assert_eq!(info["session"], items["session"]);
    assert_eq!(items["pending"], 1);
    assert_eq!(items["missing"], 1);
    assert_eq!(items["next"], 1);
    assert_eq!(items["items"][0]["target"]["run"], run);
    assert!(!items.to_string().contains(grant.password.expose()));
    let mut next = page.clone();
    next["start"] = items["next"].clone();
    assert!(request(&mut s, next.clone(), true).is_err());
    next["manifest"] = items["manifest"].clone();
    let last = request(&mut s, next.clone(), true).unwrap();
    assert_eq!(last["items"][0]["kind"], "missing");
    assert!(last["next"].is_null());
    register(&mut s, Channel::Shell, 3).unwrap();
    assert!(request(&mut s, next.clone(), true).is_err());
    let review = request(&mut s, page.clone(), true).unwrap();
    s.progress(
        n.attempt,
        &grant.password,
        Progress::Init {
            task_id: "site-job".into(),
        },
    )
    .unwrap();
    next["manifest"] = review["manifest"].clone();
    assert!(request(&mut s, next, true).is_err());
    let old = request(&mut s, page.clone(), true).unwrap();
    assert_eq!(old["items"][0]["target"]["task_id"], "site-job");
    s.protect_recovery().unwrap();
    let new = request(&mut s, page, true).unwrap();
    assert_ne!(old["session"], new["session"]);
    assert_ne!(old["manifest"], new["manifest"]);
}

#[test]
fn an_interrupted_callback_or_command_cannot_be_issued_again() {
    for (channel, receipt) in [
        (Channel::Python, None),
        (Channel::Shell, None),
        (Channel::Shell, Some(CommandExit::Unknown)),
        (Channel::Shell, Some(CommandExit::Success)),
    ] {
        let (mut s, run, n) = ready(channel);
        let grant = s.launch(n).unwrap().unwrap().grant;
        if let Some(exit) = receipt {
            s.command_exit(n, exit).unwrap();
        }
        for _ in 0..2 {
            s.protect_recovery().unwrap();
            register(&mut s, channel, 3).unwrap();
            let result = request(&mut s, json!({"op":"result","run":run}), true).unwrap();
            assert_eq!(result["state"], "uncertain");
            assert_eq!(result["pending"][0]["attempt_id"], grant.attempt_id);
            assert!(!result.to_string().contains(grant.password.expose()));
            let status = request(&mut s, json!({"op":"status"}), true).unwrap();
            assert_eq!(status["shell_free"], 1);
            assert_eq!(status["python_free"], 1);
            assert!(request(&mut s, json!({"op":"finish_recovery"}), true).is_err());
            assert!(s.launch(n).is_err());
            assert!(s.advance(Moment::default()).unwrap().is_empty());
        }
        if channel == Channel::Shell {
            s.progress(
                n.attempt,
                &grant.password,
                Progress::Init {
                    task_id: "arrived".into(),
                },
            )
            .unwrap();
        }
        s.progress(
            n.attempt,
            &grant.password,
            Progress::Complete { result: json!(42) },
        )
        .unwrap();
        request(&mut s, json!({"op":"finish_recovery"}), true).unwrap();
        let result = request(&mut s, json!({"op":"result","run":run}), true).unwrap();
        assert_eq!(result["outputs"]["/f/a"], 42);
        assert!(!s.busy());
    }
}

#[test]
fn a_reported_terminal_result_survives_the_loss_of_its_command() {
    let (mut s, run, n) = ready(Channel::Shell);
    let work = s.launch(n).unwrap().unwrap();
    s.progress(
        n.attempt,
        &work.grant.password,
        Progress::Complete {
            result: json!(true),
        },
    )
    .unwrap();
    assert!(s.busy());
    s.protect_recovery().unwrap();
    assert!(!s.busy());
    assert!(s.command_exit(n, CommandExit::Unknown).is_err());
    let result = request(&mut s, json!({"op":"result","run":run}), false).unwrap();
    assert_eq!(result["state"], "complete");
    assert_eq!(result["outputs"]["/f/a"], true);
}

fn inspect(s: &mut Service) -> Value {
    request(
        s,
        json!({"op":"recovery_inspect","start":0,"limit":64}),
        true,
    )
    .unwrap()
}

fn change(review: &Value, id: &str, decision: Value) -> Value {
    json!({"op":"recovery_apply","change":{"operation":id,"manifest":review["manifest"],"decision":decision}})
}

#[test]
fn loss_of_a_reply_or_owner_does_not_repeat_an_operator_decision() {
    let (mut s, run, n) = ready(Channel::Python);
    let work = s.launch(n).unwrap().unwrap();
    s.protect_recovery().unwrap();
    let old = inspect(&mut s);
    register(&mut s, Channel::Python, 3).unwrap();
    let review = inspect(&mut s);
    let decision = json!({"kind":"resolve","target":review["items"][0]["target"],
        "evidence":"private evidence","outcome":{"kind":"complete","result":17}});
    let resolve = change(&review, "investigate", decision.clone());
    let op = json!({"op":"recovery_operation","operation":"investigate"});
    assert!(request(&mut s, op.clone(), true).unwrap().is_null());
    for bad in ["path", "task_id", "attempt_id"] {
        let mut forged = resolve.clone();
        forged["change"]["decision"]["target"][bad] = json!("unrelated");
        assert!(request(&mut s, forged, true).is_err());
    }
    for id in ["", "~reserve", "/test"] {
        assert!(request(&mut s, change(&review, id, decision.clone()), true).is_err());
    }
    assert!(request(&mut s, change(&old, "investigate", decision.clone()), true).is_err());
    assert!(
        request(
            &mut s,
            change(&review, "ack", json!({"kind":"confirm"})),
            true
        )
        .is_err()
    );
    assert!(request(&mut s, resolve.clone(), false).is_err());
    assert_eq!(inspect(&mut s), review);
    let receipt = request(&mut s, resolve.clone(), true).unwrap();
    assert_eq!(receipt["fresh"], true);
    assert!(!receipt.to_string().contains("private evidence"));
    assert!(!receipt.to_string().contains(work.grant.password.expose()));
    assert!(request(&mut s, resolve.clone(), false).is_err());
    assert!(request(&mut s, op.clone(), false).is_err());
    let again = request(&mut s, resolve.clone(), true).unwrap();
    assert_eq!(again["fresh"], false);
    assert_eq!(again, request(&mut s, op.clone(), true).unwrap());
    let mut different = resolve.clone();
    different["change"]["decision"]["evidence"] = json!("changed");
    assert!(request(&mut s, different, true).is_err());
    assert!(
        s.progress(
            n.attempt,
            &work.grant.password,
            Progress::Abort {
                reason: "late".into()
            }
        )
        .is_err()
    );
    let actual = request(&mut s, json!({"op":"result","run":run}), true).unwrap();
    assert_eq!(actual["outputs"]["/f/a"], 17);
    let confirm = change(&inspect(&mut s), "ack", json!({"kind":"confirm"}));
    assert_eq!(
        request(&mut s, confirm.clone(), true).unwrap()["released"],
        false
    );
    assert!(request(&mut s, json!({"op":"finish_recovery"}), true).is_err());
    assert!(request(&mut s, json!({"op":"restart"}), true).is_err());
    s.protect_recovery().unwrap();
    register(&mut s, Channel::Python, 3).unwrap();
    assert_eq!(request(&mut s, resolve, true).unwrap(), again);
    assert_eq!(request(&mut s, confirm, true).unwrap()["fresh"], false);
    assert!(
        request(
            &mut s,
            json!({"op":"finish_recovery","confirmation":"ack"}),
            true
        )
        .is_err()
    );
    let fresh = change(&inspect(&mut s), "new", json!({"kind":"confirm"}));
    request(&mut s, fresh, true).unwrap();
    let finish = json!({"op":"finish_recovery","confirmation":"new"});
    assert_eq!(request(&mut s, finish, true).unwrap()["released"], true);
    let status = request(&mut s, json!({"op":"status"}), true).unwrap();
    assert_eq!(status["running"], false);
    assert_eq!(status["recovering"], false);
    assert_eq!(request(&mut s, op, true).unwrap(), again);
}

#[test]
fn cancellation_never_grants_a_retry_or_substitutes_for_the_original_result() {
    for dispatched in [false, true] {
        let (mut s, _, n) = ready(Channel::Shell);
        let grant = s.launch(n).unwrap().unwrap().grant;
        s.command_exit(n, CommandExit::Success).unwrap();
        s.protect_recovery().unwrap();
        register(&mut s, Channel::Shell, 3).unwrap();
        let review = inspect(&mut s);
        let decision = json!({"kind":"cancel","target":review["items"][0]["target"],
            "reason":"external cleanup","dispatch":dispatched});
        let cancel = change(&review, "request", decision.clone());
        let delivered = json!({"op":"recovery_delivered","operation":"request"});
        assert!(request(&mut s, cancel.clone(), false).is_err());
        assert!(request(&mut s, delivered.clone(), true).is_err());
        let c = request(&mut s, cancel.clone(), true).unwrap();
        assert_eq!(c["fresh"], true);
        assert_eq!(c["verified"], false);
        assert_eq!(
            c["delivery"],
            if dispatched { "unknown" } else { "recorded" }
        );
        assert!(s.busy());
        assert!(request(&mut s, delivered.clone(), false).is_err());
        assert_eq!(request(&mut s, delivered.clone(), true).is_ok(), dispatched);
        let outstanding = inspect(&mut s);
        assert_ne!(review["manifest"], outstanding["manifest"]);
        assert_eq!(outstanding["items"][0]["cancel_operation"], "request");
        let other = change(&outstanding, "retry", decision);
        assert!(request(&mut s, other, true).is_err());
        assert!(request(&mut s, json!({"op":"finish_recovery"}), true).is_err());
        s.progress(
            n.attempt,
            &grant.password,
            Progress::Init {
                task_id: "delayed".into(),
            },
        )
        .unwrap();
        s.protect_recovery().unwrap();
        assert!(request(&mut s, delivered, true).is_err());
        let repeated = request(&mut s, cancel.clone(), true).unwrap();
        assert_eq!(repeated["fresh"], false);
        assert_eq!(repeated["verified"], false);
        assert_eq!(
            repeated["delivery"],
            if dispatched { "returned" } else { "recorded" }
        );
        s.progress(
            n.attempt,
            &grant.password,
            Progress::Complete { result: json!(19) },
        )
        .unwrap();
        let settled = request(&mut s, cancel, true).unwrap();
        assert_eq!(settled["verified"], true);
        assert_eq!(settled["completed"], true);
        assert!(!s.busy());
    }
}

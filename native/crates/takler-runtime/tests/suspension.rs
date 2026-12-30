//! Step the owner and worker separately so each suspension boundary is deterministic.
use serde_json::{Value, json};
use takler_runtime::{Channel, CommandExit, Implementation, Moment, Notice, Progress, Service};

fn request(s: &mut Service, input: Value) -> Value {
    s.command(
        serde_json::from_value(input).unwrap(),
        false,
        Moment::default(),
    )
    .unwrap()
}

fn inspect(s: &mut Service, path: &str) -> Value {
    request(s, json!({"op":"inspect","path":path}))
}

fn tree(channel: Channel) -> (Service, Value) {
    let mut s = Service::new(1, 1).unwrap();
    let key = json!({"type_id":"test.action","version":1});
    let implementation: Implementation = serde_json::from_value(key.clone()).unwrap();
    s.register(implementation, channel, false).unwrap();
    let (kind, action) = match channel {
        Channel::Python => (
            "takler.task",
            json!({"kind":"python","implementation":key,"inputs":{}}),
        ),
        Channel::Shell => ("takler.shell", json!({"kind":"shell","implementation":key})),
    };
    let doc = json!({
        "flow":{"name":"f","type_id":"takler.flow","limits":[{"name":"slot","limit":1}],
            "children":[{"name":"g","type_id":"takler.container","children":[
                {"name":"job","type_id":kind,"in_limits":[{"node_path":"/f","limit_name":"slot"}]}
            ]},{"name":"other","type_id":"takler.task"}]},
        "actions":[["/f/g/job",action],["/f/other",{"kind":"inline"}]]
    });
    (s, doc)
}

fn start(s: &mut Service, doc: Value) -> Value {
    let defs = request(s, json!({"op":"load_many","documents":[doc]}));
    request(s, json!({"op":"begin_many","definitions":defs}))[0].clone()
}

fn schedule(s: &mut Service) -> Vec<Notice> {
    let mut out = Vec::new();
    for _ in 0..10 {
        if !s.pending() {
            return out;
        }
        out.extend(s.advance(Moment::default()).unwrap());
    }
    panic!("small tree did not settle")
}

fn occupancy(s: &mut Service, count: u64) {
    assert_eq!(inspect(s, "/f")["limits"]["slot"], count);
    let status = request(s, json!({"op":"status"}));
    assert_eq!(status["inflight"], count);
    assert_eq!(
        status["python_free"].as_u64().unwrap() + status["shell_free"].as_u64().unwrap(),
        2 - count
    );
}

const TARGETS: [&str; 3] = ["/f", "/f/g", "/f/g/job"];

#[test]
fn initial_suspension_is_visible_before_begin_and_prevents_the_first_reservation() {
    for channel in [Channel::Python, Channel::Shell] {
        for (depth, path) in TARGETS.into_iter().enumerate() {
            let (mut s, mut doc) = tree(channel);
            let mut target = &mut doc["flow"];
            for _ in 0..depth {
                target = &mut target["children"][0];
            }
            target["initially_suspended"] = json!(true);
            let defs = request(&mut s, json!({"op":"load_many","documents":[doc]}));
            let before = request(&mut s, json!({"op":"status"}));
            assert_eq!(before["flows"][0]["state"], "loaded");
            assert_eq!(inspect(&mut s, path)["suspended"], true);
            request(&mut s, json!({"op":"begin_many","definitions":defs}));
            assert!(schedule(&mut s).is_empty());
            occupancy(&mut s, 0);
            assert_eq!(inspect(&mut s, "/f/g/job")["execution"]["try_no"], 0);
            let expected = if depth == 0 { "paused" } else { "running" };
            assert_eq!(
                request(&mut s, json!({"op":"status"}))["flows"][0]["state"],
                expected
            );
            request(&mut s, json!({"op":"resume","path":path}));
            let notices = schedule(&mut s);
            assert_eq!(notices.len(), 1);
            assert_eq!(notices[0].channel, channel);
            occupancy(&mut s, 1);
            assert!(s.launch(notices[0]).unwrap().is_some());
        }
    }
}

#[test]
fn a_delay_neither_erases_nor_shortens_a_manual_hold() {
    for resume_early in [false, true] {
        let (mut s, mut doc) = tree(Channel::Python);
        doc["flow"]["initially_suspended"] = json!(true);
        let def = request(&mut s, json!({"op":"load","document":doc}));
        request(&mut s, json!({"op":"begin","definition":def,"delay_ms":5}));
        if resume_early {
            request(&mut s, json!({"op":"resume","path":"/f"}));
        }
        request(&mut s, json!({"op":"halt"}));
        request(&mut s, json!({"op":"restart"}));
        assert_eq!(s.next_due(), Some(5));
        assert!(schedule(&mut s).is_empty());
        assert_eq!(inspect(&mut s, "/f")["suspended"], true);
        s.tick(Moment {
            elapsed_ms: 5,
            utc_seconds: 0,
        })
        .unwrap();
        assert_eq!(inspect(&mut s, "/f")["suspended"], !resume_early);
        if !resume_early {
            assert!(schedule(&mut s).is_empty());
            occupancy(&mut s, 0);
            request(&mut s, json!({"op":"resume","path":"/f"}));
        }
        assert_eq!(schedule(&mut s).len(), 1);
    }
}

#[test]
fn halted_setup_prevents_even_the_first_reservation() {
    for channel in [Channel::Python, Channel::Shell] {
        for path in TARGETS {
            let (mut s, doc) = tree(channel);
            request(&mut s, json!({"op":"halt"}));
            start(&mut s, doc);
            request(&mut s, json!({"op":"suspend","path":path}));
            request(&mut s, json!({"op":"restart"}));
            assert!(schedule(&mut s).is_empty());
            occupancy(&mut s, 0);
            assert_eq!(inspect(&mut s, "/f/g/job")["execution"]["try_no"], 0);
            assert_eq!(
                inspect(&mut s, "/f/other")["state"],
                if path == "/f" { "queued" } else { "complete" }
            );
            request(&mut s, json!({"op":"resume","path":path}));
            assert_eq!(schedule(&mut s).len(), 1);
            occupancy(&mut s, 1);
        }
    }
}

#[test]
fn pause_before_claim_revokes_the_reservation_and_releases_both_slots() {
    for channel in [Channel::Python, Channel::Shell] {
        for path in TARGETS {
            let (mut s, doc) = tree(channel);
            start(&mut s, doc);
            let notice = schedule(&mut s)[0];
            occupancy(&mut s, 1);
            assert_eq!(inspect(&mut s, "/f/g/job")["execution"]["try_no"], 1);
            request(&mut s, json!({"op":"suspend","path":path}));
            assert!(s.launch(notice).unwrap().is_none());
            assert!(schedule(&mut s).is_empty());
            occupancy(&mut s, 0);
            assert_eq!(inspect(&mut s, "/f/g/job")["state"], "queued");
            request(&mut s, json!({"op":"resume","path":path}));
            let next = schedule(&mut s)[0];
            assert_ne!(next.attempt, notice.attempt);
            assert!(s.launch(notice).is_err());
            assert!(s.launch(next).unwrap().is_some());
        }
    }
}

#[test]
fn pause_after_claim_cannot_retract_a_grant_or_an_inline_completion() {
    for channel in [Channel::Python, Channel::Shell] {
        let (mut s, doc) = tree(channel);
        start(&mut s, doc);
        let notice = schedule(&mut s)[0];
        let work = s.launch(notice).unwrap().unwrap();
        request(&mut s, json!({"op":"suspend","path":"/f"}));
        assert_eq!(inspect(&mut s, "/f/other")["state"], "complete");
        occupancy(&mut s, 1);
        assert!(!s.cancellation_requested(notice.attempt));
        assert!(s.launch(notice).is_err());
        s.progress(
            notice.attempt,
            &work.grant.password,
            Progress::Complete {
                result: Value::Null,
            },
        )
        .unwrap();
        if channel == Channel::Shell {
            s.command_exit(notice, CommandExit::Success).unwrap();
        }
        assert_eq!(inspect(&mut s, "/f/g/job")["state"], "complete");
        occupancy(&mut s, 0);
    }
}

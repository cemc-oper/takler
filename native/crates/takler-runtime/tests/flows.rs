//! Cross-flow commands are one mutation of the service owner.
use serde_json::{Value, json};
use takler_core::Error;
use takler_runtime::{Moment, Service};

fn command(service: &mut Service, request: Value) -> Result<Value, Error> {
    let request = serde_json::from_value(request).unwrap();
    service.command(request, false, Moment::default())
}

fn status(service: &mut Service) -> Value {
    command(service, json!({"op":"status"})).unwrap()
}

fn flow(name: &str) -> Value {
    json!({
        "flow":{"name":name, "type_id":"takler.flow",
                "children":[{"name":"task", "type_id":"takler.task"}]},
        "actions":[[format!("/{name}/task"), {"kind":"inline"}]]
    })
}

#[test]
fn load_many_publishes_one_unstarted_forest_in_argument_order() {
    let mut s = Service::new(0, 0).unwrap();
    let mut first = flow("z");
    let mut second = flow("a");
    first["flow"]["children"][0]["trigger"] = json!("/a/task == complete");
    first["flow"]["limits"] = json!([{"name":"slot","limit":1}]);
    second["flow"]["children"][0]["in_limits"] = json!([{"node_path":"/z","limit_name":"slot"}]);
    let before = status(&mut s);
    for doc in [&first, &second] {
        assert!(command(&mut s, json!({"op":"load","document":doc})).is_err());
    }
    let batch = json!({"op":"load_many","documents":[first,second]});
    let handles = command(&mut s, batch).unwrap();
    assert_eq!(handles[0]["path"], "/z");
    assert_eq!(handles[1]["path"], "/a");
    let after = status(&mut s);
    assert_eq!(after["revision"], before["revision"].as_u64().unwrap() + 1);
    assert_eq!(after["epoch"], before["epoch"].as_u64().unwrap() + 1);
    assert_eq!(after["flows"][0]["handle"], handles[1]);
    assert_eq!(after["flows"][1]["handle"], handles[0]);
    for run in after["flows"].as_array().unwrap() {
        assert_eq!(run["handle"]["run"], 0);
        assert_eq!(run["state"], "loaded");
    }
    assert!(!s.pending() && !s.busy());
}

#[test]
fn a_bad_last_document_leaves_no_prefix_or_generation_gap() {
    let mut s = Service::new(0, 0).unwrap();
    command(&mut s, json!({"op":"load","document":flow("old")})).unwrap();
    let before = status(&mut s);
    let mut bad_binding = flow("b");
    bad_binding["actions"][0][0] = json!("/b/other");
    let mut bad_trigger = flow("b");
    bad_trigger["flow"]["children"][0]["trigger"] = json!("/a/missing == complete");
    for bad in [bad_binding, bad_trigger, flow("a"), flow("old")] {
        let batch = json!({"op":"load_many","documents":[flow("a"),bad]});
        assert!(command(&mut s, batch).is_err());
        assert_eq!(status(&mut s), before);
    }
    let handle = command(&mut s, json!({"op":"load","document":flow("a")})).unwrap();
    assert!(handle["generation"].as_str().unwrap().ends_with("-2"));
}

#[test]
fn both_commands_check_batch_bounds_and_load_many_never_replaces() {
    let mut s = Service::new(0, 0).unwrap();
    let caps = command(&mut s, json!({"op":"capabilities","tasks":[]})).unwrap();
    let max = caps["limits"]["flows_per_batch"].as_u64().unwrap() as usize;
    let mut docs: Vec<_> = (0..=max).map(|i| flow(&format!("f{i}"))).collect();
    let load = |items: &[Value]| json!({"op":"load_many","documents":items});
    assert!(command(&mut s, load(&[])).is_err());
    assert!(command(&mut s, load(&docs)).is_err());
    assert!(status(&mut s)["flows"].as_array().unwrap().is_empty());
    docs.pop();
    let handles = command(&mut s, load(&docs)).unwrap();
    assert_eq!(handles.as_array().unwrap().len(), max);
    let mut request = load(&docs[..1]);
    request["replace"] = handles[0].clone();
    assert!(serde_json::from_value::<takler_runtime::Request>(request).is_err());
    let mut oversized = handles.clone();
    oversized.as_array_mut().unwrap().push(handles[0].clone());
    let start = |items: &Value| json!({"op":"begin_many","definitions":items});
    assert_eq!(
        command(&mut s, start(&oversized)),
        Err(Error::State("invalid flow batch size"))
    );
    let runs = command(&mut s, start(&handles)).unwrap();
    assert_eq!(runs.as_array().unwrap().len(), max);
    assert_eq!(status(&mut s)["pending_flows"], max);
}

fn drain(s: &mut Service, now: Moment) {
    for _ in 0..100 {
        if !s.pending() {
            return;
        }
        assert!(s.advance(now).unwrap().is_empty());
    }
    panic!("inline flows never settled")
}

#[test]
fn begin_many_uses_one_moment_and_respects_manual_suspension_and_unselected_flows() {
    let mut s = Service::new(0, 0).unwrap();
    let timed = |name| {
        let mut doc = flow(name);
        doc["flow"]["children"][0]["times"] = json!([{"time":"00:01"}]);
        doc
    };
    let docs = [timed("a"), flow("other"), timed("b")];
    let defs = command(&mut s, json!({"op":"load_many","documents":docs})).unwrap();
    command(&mut s, json!({"op":"suspend","path":"/a"})).unwrap();
    let before = status(&mut s);
    let start = json!({"op":"begin_many","definitions":[defs[2],defs[0]],"delay_ms":1000});
    let now = Moment {
        elapsed_ms: 100,
        utc_seconds: 119,
    };
    let runs = s
        .command(serde_json::from_value(start).unwrap(), false, now)
        .unwrap();
    assert_eq!(runs[0]["path"], "/b");
    assert_eq!(runs[1]["path"], "/a");
    let after = status(&mut s);
    assert_eq!(after["revision"], before["revision"].as_u64().unwrap() + 1);
    assert_eq!(after["epoch"], before["epoch"].as_u64().unwrap() + 1);
    assert_eq!(s.next_due(), Some(1100));
    let early = Moment {
        elapsed_ms: 1099,
        utc_seconds: 120,
    };
    s.tick(early).unwrap();
    drain(&mut s, early);
    for run in &status(&mut s)["flows"].as_array().unwrap()[..2] {
        assert_eq!(run["state"], "scheduled");
    }
    let due = Moment {
        elapsed_ms: 1100,
        ..early
    };
    s.tick(due).unwrap();
    drain(&mut s, due);
    let after = status(&mut s);
    assert_eq!(after["flows"][0]["state"], "paused");
    assert_eq!(after["flows"][1]["state"], "complete");
    assert_eq!(after["flows"][2]["state"], "loaded");
    assert_eq!(after["flows"][2]["handle"], defs[1]);
    assert_eq!(s.next_due(), None);
    command(&mut s, json!({"op":"resume","path":"/a"})).unwrap();
    drain(&mut s, due);
    assert_eq!(status(&mut s)["flows"][0]["state"], "complete");
}

#[test]
fn invalid_selection_or_delay_does_not_start_the_first_flow() {
    let mut s = Service::new(0, 0).unwrap();
    let docs = [flow("a"), flow("b")];
    let defs = command(&mut s, json!({"op":"load_many","documents":docs})).unwrap();
    let run = command(&mut s, json!({"op":"begin","definition":defs[1]})).unwrap();
    drain(&mut s, Moment::default());
    let before = status(&mut s);
    for selection in [
        json!([]),
        json!([defs[0], defs[0]]),
        json!([defs[0], defs[1]]),
        json!([defs[0], run]),
    ] {
        let start = json!({"op":"begin_many","definitions":selection});
        assert!(command(&mut s, start).is_err());
        assert_eq!(status(&mut s), before);
    }
    let too_late = json!({"op":"begin_many","definitions":[defs[0],run],"force":true,"delay_ms":1});
    let now = Moment {
        elapsed_ms: u64::MAX,
        utc_seconds: 0,
    };
    assert!(
        s.command(serde_json::from_value(too_late).unwrap(), false, now)
            .is_err()
    );
    assert_eq!(status(&mut s), before);
    assert!(!s.pending());
    let start = json!({"op":"begin_many","definitions":[defs[0],run],"force":true});
    let runs = command(&mut s, start).unwrap();
    assert_eq!(runs[0]["run"], 1);
    assert_eq!(runs[1]["run"], 2);
}

#[test]
fn a_forced_restart_discards_only_the_selected_observations() {
    let mut s = Service::new(0, 0).unwrap();
    let docs = ["a", "ab", "b"].map(|name| {
        let mut doc = flow(name);
        doc["flow"]["children"][0]["trigger"] = json!("./task == complete");
        doc
    });
    let defs = command(&mut s, json!({"op":"load_many","documents":docs})).unwrap();
    let runs = command(&mut s, json!({"op":"begin_many","definitions":defs})).unwrap();
    drain(&mut s, Moment::default());
    let observation = |s: &mut Service, name| {
        let path = format!("/{name}/task");
        command(s, json!({"op":"inspect","path":path})).unwrap()["observation"].clone()
    };
    let previous = observation(&mut s, "ab");
    for name in ["a", "ab", "b"] {
        assert!(observation(&mut s, name).is_object());
    }
    let start = json!({"op":"begin_many","definitions":[runs[0],runs[2]],"force":true});
    command(&mut s, start).unwrap();
    assert!(observation(&mut s, "a").is_null());
    assert!(observation(&mut s, "b").is_null());
    assert_eq!(observation(&mut s, "ab"), previous);
}

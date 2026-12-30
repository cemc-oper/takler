use serde_json::{Value, json};
use takler_runtime::{Moment, Service};

fn request(s: &mut Service, command: Value) -> Value {
    s.command(
        serde_json::from_value(command).unwrap(),
        true,
        Moment::default(),
    )
    .unwrap()
}

fn gated(n: usize) -> (Service, Value) {
    let mut service = Service::new(1, 0).unwrap();
    let mut children = vec![json!({
        "type_id":"takler.task","name":"gate","events":[{"name":"go"}],
        "trigger":"./gate:go == set"
    })];
    let mut actions = vec![json!(["/f/gate",{"kind":"inline"}])];
    for i in 0..n {
        children.push(
            json!({"type_id":"takler.task","name":format!("t{i}"),"trigger":"./gate == complete"}),
        );
        actions.push(json!([format!("/f/t{i}"),{"kind":"inline"}]));
    }
    let document =
        json!({"flow":{"name":"f","type_id":"takler.flow","children":children},"actions":actions});
    let h = request(&mut service, json!({"op":"load","document":document}));
    request(&mut service, json!({"op":"begin","definition":h}));
    (service, document)
}

fn inspect(s: &mut Service, path: &str) -> Value {
    request(s, json!({"op":"inspect","path":path}))
}

fn advance(s: &mut Service, elapsed_ms: u64) {
    assert!(
        s.advance(Moment {
            elapsed_ms,
            utc_seconds: 1
        })
        .unwrap()
        .is_empty()
    );
}

#[test]
fn a_fact_without_a_tree_change_wakes_readers_before_the_last_slice() {
    let (mut service, _) = gated(600);
    let before = service.epoch();
    let root = service.pin().unwrap();
    advance(&mut service, 7);
    assert!(service.pending());
    assert_eq!(service.pin().unwrap().revision, root.revision);
    assert!(service.epoch() > before);
    let first = inspect(&mut service, "/f/t0")["observation"].clone();
    assert_eq!(first["elapsed_ms"], 7);
    assert_eq!(first["reason"], "dependency");
    assert_eq!(first["sequence"], 1);
    assert!(inspect(&mut service, "/f/t300")["observation"].is_null());
    let partial = service.epoch();
    advance(&mut service, 9);
    assert!(service.epoch() > partial);
    assert_eq!(service.pin().unwrap().revision, root.revision);
    assert_eq!(inspect(&mut service, "/f/t0")["observation"], first);
    let second = inspect(&mut service, "/f/t300")["observation"].clone();
    assert_eq!(second["elapsed_ms"], 9);
    assert_eq!(second["sequence"], 2);
    assert!(inspect(&mut service, "/f/t599")["observation"].is_null());
}

#[test]
fn invalidation_cannot_masquerade_as_a_fresh_dependency_check() {
    let (mut service, doc) = gated(2);
    advance(&mut service, 1);
    let previous = inspect(&mut service, "/f/t1")["observation"].clone();
    assert_eq!(previous["reason"], "dependency");
    for op in ["suspend", "resume"] {
        request(&mut service, json!({"op":op,"path":"/f/t0"}));
        assert!(inspect(&mut service, "/f/t0")["observation"].is_null());
        assert_eq!(inspect(&mut service, "/f/t1")["observation"], previous);
    }
    advance(&mut service, 5);
    assert_eq!(
        inspect(&mut service, "/f/t0")["observation"]["elapsed_ms"],
        5
    );
    let h = request(&mut service, json!({"op":"status"}))["flows"][0]["handle"].clone();
    request(
        &mut service,
        json!({"op":"load","document":doc,"replace":h}),
    );
    assert!(inspect(&mut service, "/f/t0")["observation"].is_null());
    assert!(inspect(&mut service, "/f/t1")["observation"].is_null());
}

#[test]
fn pages_pin_check_sequences_even_when_the_tree_is_unchanged() {
    let (mut service, _) = gated(600);
    advance(&mut service, 1);
    let old = service.snapshot(None).unwrap();
    let page = old.page(0, 256).unwrap();
    assert_eq!(page["next"], 256);
    assert_eq!(page["rows"][0]["path"], "/f");
    assert_eq!(page["rows"][2]["observation"]["sequence"], 1);
    assert!(old.page(302, 1).unwrap()["rows"][0]["observation"].is_null());
    advance(&mut service, 10);
    let current = service.snapshot(None).unwrap();
    assert_eq!(old.stamp()["revision"], current.stamp()["revision"]);
    assert_ne!(old.stamp()["observation"], current.stamp()["observation"]);
    assert!(old.epoch() < current.epoch());
    assert_eq!(page, old.page(0, 256).unwrap());
    assert!(old.page(302, 1).unwrap()["rows"][0]["observation"].is_null());
    assert_eq!(
        current.page(302, 1).unwrap()["rows"][0]["observation"]["sequence"],
        2
    );
    assert!(current.page(600, 100).unwrap()["next"].is_null());
    for (start, n) in [(0, 0), (0, 257), (602, 1), (usize::MAX, 2)] {
        assert!(current.page(start, n).is_err());
    }
}

#[test]
fn scheduling_counts_follow_the_flow_run_not_the_observer() {
    let (mut service, _) = gated(600);
    let start = inspect(&mut service, "/f");
    assert_eq!(start["scheduling"]["slices"], 0);
    assert!(inspect(&mut service, "/f/t0").get("scheduling").is_none());
    advance(&mut service, 5);
    let partial = inspect(&mut service, "/f");
    assert_eq!(partial["scheduling"]["visits"], 256);
    assert_eq!(partial["scheduling"]["passes"], 1);
    assert_eq!(partial["scheduling"]["finished"], 0);
    assert_eq!(partial["scheduling"]["observations"], 256);
    request(
        &mut service,
        json!({"op":"set_event","path":"/f/gate","name":"go","value":true}),
    );
    while service.pending() {
        advance(&mut service, 6);
    }
    let end = inspect(&mut service, "/f");
    let totals = request(&mut service, json!({"op":"status"}));
    let counts = &end["scheduling"];
    for key in ["slices", "visits", "passes", "deferred", "staged"] {
        assert_eq!(counts[key], totals["metrics"][key]);
    }
    assert_eq!(counts["passes"], counts["finished"]);
    assert_eq!(counts["inline"], 601);
    assert_eq!(counts["claimed"], 0);
    assert_eq!(counts["limit_waits"], 0);
    assert_eq!(inspect(&mut service, "/f"), end);
    request(
        &mut service,
        json!({"op":"begin","definition":end["handle"],"force":true}),
    );
    let again = inspect(&mut service, "/f");
    assert_ne!(again["handle"], start["handle"]);
    assert_eq!(again["scheduling"], start["scheduling"]);
}

#[test]
fn export_retries_only_the_current_chunk_and_matches_the_same_pinned_details() {
    use sha2::{Digest, Sha256};
    use std::sync::Arc;
    let (mut service, _) = gated(301);
    advance(&mut service, 3);
    let view = Arc::new(service.snapshot(None).unwrap());
    let stream = takler_runtime::Export::new(view.clone());
    let mut data = Vec::new();
    let mut blocks = 0;
    loop {
        let pos = data.len();
        let next = stream.chunk(pos).unwrap();
        assert_eq!(next, stream.chunk(pos).unwrap());
        assert_eq!(next["stamp"], view.stamp());
        assert_eq!(next["start"], pos);
        let bytes = next["data"].as_str().unwrap().as_bytes();
        assert!(!bytes.is_empty() && bytes.len() <= 65536);
        data.extend_from_slice(bytes);
        blocks += 1;
        if pos != 0 {
            assert!(stream.chunk(0).is_err())
        }
        if next["next"].is_null() {
            assert_eq!(next["total_bytes"], data.len());
            assert_eq!(next["rows"], 303);
            assert_eq!(next["sha256"], format!("{:x}", Sha256::digest(&data)));
            break;
        }
        assert_eq!(next["next"], data.len());
        assert!(stream.chunk(data.len() + 1).is_err());
        if blocks == 1 {
            request(&mut service, json!({"op":"halt"}));
        }
    }
    assert!(blocks > 2);
    let rows: Vec<Value> = String::from_utf8(data)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(rows.len(), 304);
    assert_eq!(rows[0]["stamp"], view.stamp());
    for row in &rows[1..] {
        assert_eq!(
            *row,
            read_detail(&view, row["path"].as_str().unwrap(), 65536)
        );
        assert_eq!(row["service"]["running"], true)
    }
}

#[test]
fn flow_scopes_survive_replacement_without_leaking_privileged_data_or_siblings() {
    let mut service = Service::new(1, 0).unwrap();
    assert_eq!(
        service.snapshot(None).unwrap().page(0, 4).unwrap()["rows"],
        json!([])
    );
    let doc = |name: &str, leaf: &str| {
        json!({
            "flow":{"type_id":"takler.flow","name":name,"children":[
                {"type_id":"takler.task","name":leaf,"user_parameters":[{"name":"secret","value":"hidden"}]}
            ]},
            "actions":[[format!("/{name}/{leaf}"),{"kind":"inline"}]]
        })
    };
    let handle = request(&mut service, json!({"op":"load","document":doc("a","t")}));
    request(
        &mut service,
        json!({"op":"load","document":doc("ab","secret_sibling")}),
    );
    let scope = serde_json::from_value(handle.clone()).unwrap();
    let old = service.snapshot(Some(scope)).unwrap();
    let original = old.page(0, 10).unwrap();
    assert!(original["next"].is_null());
    assert_eq!(original["rows"].as_array().unwrap().len(), 2);
    assert!(old.page(2, 2).is_err());
    assert!(!original.to_string().contains("hidden"));
    assert!(!original.to_string().contains("secret"));
    let fresh = request(
        &mut service,
        json!({"op":"load","document":doc("a","b"),"replace":handle}),
    );
    assert!(
        service
            .snapshot(Some(serde_json::from_value(handle).unwrap()))
            .is_err()
    );
    let now = service
        .snapshot(Some(serde_json::from_value(fresh).unwrap()))
        .unwrap();
    assert_eq!(old.page(0, 10).unwrap(), original);
    assert_eq!(old.page(1, 2).unwrap()["rows"][0]["path"], "/a/t");
    assert_eq!(now.page(1, 2).unwrap()["rows"][0]["path"], "/a/b");
}

fn read_detail(s: &takler_runtime::Snapshot, path: &str, limit: usize) -> Value {
    let mut text = String::new();
    let mut hash = None;
    loop {
        let piece = s.detail_chunk(path, text.len(), limit).unwrap();
        assert_eq!(piece["path"], path);
        assert_eq!(piece["stamp"], s.stamp());
        assert_eq!(piece["start"], text.len());
        assert_eq!(
            *hash.get_or_insert_with(|| piece["sha256"].clone()),
            piece["sha256"]
        );
        let content = piece["data"].as_str().unwrap();
        assert!(!content.is_empty() && content.len() <= limit);
        text.push_str(content);
        if piece["next"].is_null() {
            assert_eq!(piece["total_bytes"], text.len());
            break;
        }
        assert_eq!(piece["next"], text.len());
    }
    serde_json::from_str(&text).unwrap()
}

#[test]
fn detail_waits_and_expressions_are_bound_to_the_pinned_scope() {
    let (mut service, _) = gated(10);
    advance(&mut service, 4);
    let status = request(&mut service, json!({"op":"status"}));
    let handle = serde_json::from_value(status["flows"][0]["handle"].clone()).unwrap();
    let restricted = service.snapshot(Some(handle)).unwrap();
    let full = service.snapshot(None).unwrap();
    let gate = read_detail(&restricted, "/f/t0", 256);
    assert_eq!(gate["runtime"]["waiting_for"], "dependency");
    assert_eq!(gate["runtime"]["observation"]["elapsed_ms"], 4);
    assert!(gate["definition"]["trigger"].is_null());
    let other = read_detail(&full, "/f/t0", 256);
    assert_eq!(other["definition"]["trigger"], "./gate == complete");
    for path in ["/f/../f/t0", "/foo", "f/t0", "/f/t0/", "/"] {
        assert!(restricted.detail_chunk(path, 0, 32).is_err())
    }
    request(&mut service, json!({"op":"halt"}));
    let after = service.snapshot(None).unwrap();
    assert_eq!(
        read_detail(&after, "/f/t0", 64)["runtime"]["waiting_for"],
        "halted"
    );
    assert_eq!(read_detail(&restricted, "/f/t0", 23), gate);
}

#[test]
fn only_explicit_parameters_are_exposed_and_unicode_boundaries_survive_chunks() {
    let mut service = Service::new(0, 0).unwrap();
    let value = "气象🛰".repeat(5000);
    let doc = json!({"flow":{"name":"q","type_id":"takler.flow","user_parameters":[
        {"name":"OPEN","value":value},{"name":"PRIVATE","value":"not for the reader"}],
        "children":[{"name":"t","type_id":"takler.task"}]},
        "actions":[["/q/t",{"kind":"inline"}]]});
    request(&mut service, json!({"op":"load","document":doc}));
    let safe = service.snapshot(None).unwrap();
    let visible = service
        .selected_snapshot(None, vec!["OPEN".to_string()])
        .unwrap();
    assert!(
        service
            .selected_snapshot(None, vec!["TAKLER_TOKEN".into()])
            .is_err()
    );
    let default = read_detail(&safe, "/q/t", 256);
    assert!(default["parameters"][1]["user"][0].get("value").is_none());
    let detail = read_detail(&visible, "/q/t", 101);
    assert_eq!(detail["parameters"][1]["user"][0]["value"], value);
    assert!(!detail.to_string().contains("not for the reader"));
    let part = visible.detail_chunk("/q/t", 0, 65536).unwrap();
    let split = part["data"].as_str().unwrap().find("气").unwrap() + 1;
    for (start, limit) in [(0, 3), (0, 65537), (split, 9), (usize::MAX, 4)] {
        assert!(visible.detail_chunk("/q/t", start, limit).is_err());
    }
}

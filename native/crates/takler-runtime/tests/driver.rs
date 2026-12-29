use serde_json::{Value, json};
use std::time::{Duration, Instant};
use takler_runtime::{Channel, Endpoint, Implementation, Progress, Response, Runtime};

const TIMEOUT: Duration = Duration::from_secs(3);

fn call(client: &Endpoint, data: Value) -> Response {
    client.request(&serde_json::to_vec(&data).unwrap()).unwrap()
}

fn begin(client: &Endpoint, path: &str, size: usize, python: bool, delay_ms: u64) -> Value {
    let mut leaves = vec![];
    let mut bindings = vec![];
    for i in 0..size {
        leaves.push(json!({"name":format!("t{i}"),"type_id":"takler.task"}));
        let action = if python {
            json!({"kind":"python","implementation":{"type_id":"example.work","version":2},"inputs":{"n":i}})
        } else {
            json!({"kind":"inline"})
        };
        bindings.push(json!([format!("/{path}/t{i}"), action]));
    }
    let definition = call(
        client,
        json!({"op":"load","document":{
            "flow":{"name":path,"type_id":"takler.flow","children":leaves},
            "actions":bindings
        }}),
    )
    .value;
    call(
        client,
        json!({"op":"begin","definition":definition,"delay_ms":delay_ms}),
    )
    .value
}

fn wait(client: &Endpoint, run: &Value, outcome: &str) -> Value {
    let stop = Instant::now() + TIMEOUT;
    loop {
        let response = call(client, json!({"op":"result","run":run}));
        if response.value["state"] == outcome {
            return response.value;
        }
        let remaining = stop.saturating_duration_since(Instant::now());
        assert!(!remaining.is_zero(), "last result {:?}", response.value);
        client.wait(response.epoch, remaining).unwrap();
    }
}

fn with_workers(n: usize) -> (Runtime, Endpoint) {
    let host = Runtime::start(n, 0).unwrap();
    let c = host.endpoint();
    c.register(
        Implementation {
            type_id: "example.work".into(),
            version: 2,
        },
        Channel::Python,
        false,
    )
    .unwrap();
    (host, c)
}

#[test]
fn pruning_only_retires_unreferenced_temporary_implementations() {
    let (host, client) = with_workers(1);
    let local = Implementation {
        type_id: "session.local".into(),
        version: 1,
    };
    client
        .register(local.clone(), Channel::Python, true)
        .unwrap();
    assert!(client.prune_tasks(vec![local.clone()]).unwrap().is_empty());
    let doc = json!({"op":"load","document":{
        "flow":{"name":"daily","type_id":"takler.flow","children":[{"name":"calc","type_id":"takler.task"}]},
        "actions":[["/daily/calc",{"kind":"python","implementation":local,"inputs":{}}]]
    }});
    let handle = call(&client, doc.clone()).value;
    assert!(client.prune_tasks(vec![]).unwrap().is_empty());
    call(
        &client,
        json!({"op":"load","replace":handle,"document":{
            "flow":{"name":"daily","type_id":"takler.flow","children":[{"name":"done","type_id":"takler.task"}]},
            "actions":[["/daily/done",{"kind":"inline"}]]
        }}),
    );
    assert_eq!(client.prune_tasks(vec![]).unwrap(), [local.key()]);
    assert!(client.prune_tasks(vec![]).unwrap().is_empty());
    let mut again = doc;
    again["document"]["flow"]["name"] = json!("again");
    again["document"]["actions"][0][0] = json!("/again/calc");
    assert!(
        client
            .request(&serde_json::to_vec(&again).unwrap())
            .is_err()
    );
    let run = begin(&client, "stable", 1, true, 0);
    let job = client.take(Channel::Python, TIMEOUT).unwrap().unwrap();
    client
        .progress(
            job.notice.attempt,
            job.grant.password,
            Progress::Complete {
                result: Value::Null,
            },
        )
        .unwrap();
    wait(&client, &run, "complete");
    host.close().unwrap();
}

#[test]
fn writer_timing_does_not_turn_reads_into_mutations() {
    let host = Runtime::start(0, 0).unwrap();
    let client = host.endpoint();
    let read = || call(&client, json!({"op":"status"}));
    let start = read();
    call(&client, json!({"op":"open_snapshot","ttl_ms":5000}));
    let after = read();
    assert_eq!(start.epoch, after.epoch);
    let span = &after.value["writer"];
    assert_eq!(span["queued"]["count"], 3);
    assert_eq!(span["reads"]["count"], 1);
    assert_eq!(span["captures"]["count"], 1);
    assert_eq!(span["commands"]["count"], 0);
    let run = begin(&client, "first", 512, false, 0);
    wait(&client, &run, "complete");
    let end = read();
    let timing = &end.value["writer"];
    assert_eq!(timing["commands"]["count"], 2);
    assert_eq!(timing["journal"]["count"], 0);
    assert!(timing["slices"]["count"].as_u64().unwrap() >= 2);
    for key in ["queued", "reads", "commands", "captures", "slices"] {
        assert!(
            timing[key]["total_ns"].as_u64().unwrap() >= timing[key]["max_ns"].as_u64().unwrap()
        );
    }
    host.close().unwrap();
}

#[test]
fn full_reader_capacity_allows_writes_and_readers_can_restart_after_release() {
    let host = Runtime::start(0, 0).unwrap();
    let c = host.endpoint();
    let open = json!({"op":"open_snapshot","scope":null,"ttl_ms":60000});
    let mut leases = vec![];
    for _ in 0..4 {
        leases.push(call(&c, open.clone()).value);
    }
    assert!(c.request(&serde_json::to_vec(&open).unwrap()).is_err());
    let run = begin(&c, "burst", 520, false, 0);
    wait(&c, &run, "complete");
    for item in leases {
        let page = call(
            &c,
            json!({"op":"snapshot_page","token":item["token"],"start":0,"limit":1}),
        );
        assert_eq!(page.value["rows"], json!([]));
        assert_eq!(page.value["stamp"], item["stamp"]);
        assert_eq!(
            call(&c, json!({"op":"close_snapshot","token":item["token"]})).value,
            true
        );
    }
    let lease = call(&c, open).value;
    let mut count = 0;
    loop {
        let response = call(
            &c,
            json!({"op":"snapshot_page","token":lease["token"],"start":count,"limit":256}),
        );
        assert_eq!(response.value["stamp"], lease["stamp"]);
        let rows = response.value["rows"].as_array().unwrap();
        assert!(rows.iter().all(|r| r["state"] == "complete"));
        count += rows.len();
        if response.value["next"].is_null() {
            break;
        }
        assert_eq!(response.value["next"], count);
    }
    assert_eq!(count, 521);
    host.close().unwrap();
}

#[test]
fn an_occupied_worker_does_not_stop_the_clock_commands_or_another_flow() {
    let (host, c) = with_workers(1);
    let slow = begin(&c, "slow", 2, true, 0);
    let first = c.take(Channel::Python, TIMEOUT).unwrap().unwrap();
    assert!(c.take(Channel::Python, Duration::ZERO).unwrap().is_none());
    let start = Instant::now();
    let fast = begin(&c, "fast", 3, false, 30);
    wait(&c, &fast, "complete");
    assert!(start.elapsed() >= Duration::from_millis(30));
    assert!(!c.cancelled(first.notice.attempt).unwrap());
    assert!(host.close().is_err());
    call(&c, json!({"op":"suspend","path":"/slow"}));
    c.progress(
        first.notice.attempt,
        first.grant.password,
        Progress::Complete {
            result: json!("first"),
        },
    )
    .unwrap();
    assert!(
        c.take(Channel::Python, Duration::from_millis(15))
            .unwrap()
            .is_none()
    );
    call(&c, json!({"op":"resume","path":"/slow"}));
    let second = c.take(Channel::Python, TIMEOUT).unwrap().unwrap();
    assert_ne!(first.notice, second.notice);
    c.progress(
        second.notice.attempt,
        second.grant.password,
        Progress::Complete {
            result: json!("second"),
        },
    )
    .unwrap();
    assert_eq!(
        wait(&c, &slow, "complete")["outputs"],
        json!({"/slow/t0":"first","/slow/t1":"second"})
    );
    host.close().unwrap();
}

#[test]
fn workers_and_waiters_wake_on_close_and_a_missed_notification_is_safe() {
    let host = Runtime::start(1, 1).unwrap();
    let client = host.endpoint();
    let epoch = call(&client, json!({"op":"status"})).epoch;
    call(&client, json!({"op":"halt"}));
    let halted = client.wait(epoch, Duration::ZERO).unwrap();
    assert!(halted > epoch);
    assert_eq!(
        client.wait(halted, Duration::from_millis(2)).unwrap(),
        halted
    );
    std::thread::scope(|scope| {
        let waiter = scope.spawn(|| client.wait(halted, TIMEOUT));
        let worker = scope.spawn(|| client.take(Channel::Python, TIMEOUT));
        host.close().unwrap();
        assert!(waiter.join().unwrap().is_err());
        assert!(worker.join().unwrap().is_err());
    });
    host.close().unwrap();
    assert!(client.request(br#"{"op":"status"}"#).is_err());
}

#[test]
fn releasing_either_slot_immediately_rechecks_remaining_work() {
    let (host, c) = with_workers(2);
    let run = begin(&c, "batch", 8, true, 0);
    let first = c.take(Channel::Python, TIMEOUT).unwrap().unwrap();
    for i in 1..8 {
        let item = c.take(Channel::Python, TIMEOUT).unwrap().unwrap();
        assert_eq!(item.grant.ticket.path, format!("/batch/t{i}"));
        c.progress(
            item.notice.attempt,
            item.grant.password,
            Progress::Complete {
                result: Value::Null,
            },
        )
        .unwrap();
    }
    call(&c, json!({"op":"cancel","run":run}));
    assert!(c.cancelled(first.notice.attempt).unwrap());
    c.progress(
        first.notice.attempt,
        first.grant.password,
        Progress::Abort {
            reason: "cancelled".into(),
        },
    )
    .unwrap();
    wait(&c, &run, "cancelled");
    let status = call(&c, json!({"op":"status"}));
    assert_eq!(status.value["python_free"], 2);
    assert_eq!(status.value["inflight"], 0);
    host.close().unwrap();
}

#[test]
fn a_delayed_begin_survives_a_halt_and_does_not_override_manual_suspension() {
    let host = Runtime::start(0, 0).unwrap();
    let c = host.endpoint();
    call(&c, json!({"op":"halt"}));
    let run = begin(&c, "delayed", 1, false, 10);
    call(&c, json!({"op":"suspend","path":"/delayed"}));
    std::thread::sleep(Duration::from_millis(30));
    call(&c, json!({"op":"restart"}));
    wait(&c, &run, "paused");
    call(&c, json!({"op":"resume","path":"/delayed"}));
    wait(&c, &run, "complete");
    host.close().unwrap();
}

#[test]
fn an_empty_executor_and_an_invalid_frame_cannot_create_unrunnable_work() {
    let host = Runtime::start(0, 0).unwrap();
    let c = host.endpoint();
    assert!(
        c.register(
            Implementation {
                type_id: "example.work".into(),
                version: 2
            },
            Channel::Python,
            false
        )
        .is_err()
    );
    assert!(c.request(b"{").is_err());
    assert_eq!(call(&c, json!({"op":"status"})).value["flows"], json!([]));
    host.close().unwrap();
}

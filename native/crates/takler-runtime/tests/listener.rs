use serde_json::{Value, json};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::{Duration, Instant};
use takler_core::JobPassword;
use takler_runtime::{Channel, Implementation, Listener, Runtime};

fn connect(address: SocketAddr, role: u8, secret: &str, message: Value) -> Value {
    read(send(address, role, secret, message))
}

fn send(address: SocketAddr, role: u8, secret: &str, message: Value) -> TcpStream {
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_secs(1)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(4)))
        .unwrap();
    let data = serde_json::to_vec(&message).unwrap();
    let mut bytes = b"TK01".to_vec();
    bytes.push(role);
    bytes.extend(secret.as_bytes());
    bytes.extend((data.len() as u32).to_be_bytes());
    bytes.extend(data);
    stream.write_all(&bytes).unwrap();
    stream
}

fn read(mut stream: TcpStream) -> Value {
    let mut prefix = [0; 4];
    stream.read_exact(&mut prefix).unwrap();
    let mut reply = vec![0; u32::from_be_bytes(prefix) as usize];
    stream.read_exact(&mut reply).unwrap();
    serde_json::from_slice(&reply).unwrap()
}

fn doc() -> Value {
    json!({"op":"load","document":{
        "flow":{"name":"post","type_id":"takler.flow","children":[{"name":"a","type_id":"takler.task"}]},
        "actions":[["/post/a",{"kind":"python","implementation":{"type_id":"tasks.worker","version":1},"inputs":{"cycle":"00"}}]]
    }})
}

#[test]
fn view_keys_cannot_act_as_managers_or_change_their_flow_scope() {
    let runtime = Runtime::start(1, 0).unwrap();
    let endpoint = runtime.endpoint();
    let manager = "d".repeat(64);
    let listener = Listener::bind(
        endpoint.clone(),
        "127.0.0.1:0".parse().unwrap(),
        JobPassword::new(manager.clone()),
    )
    .unwrap();
    let address = listener.address();
    let control = |q| connect(address, b'M', &manager, q);
    endpoint
        .register(
            Implementation {
                type_id: "tasks.worker".into(),
                version: 1,
            },
            Channel::Python,
            false,
        )
        .unwrap();
    let flow = control(doc())["value"].clone();
    assert_eq!(flow["path"], "/post");
    let sibling = control(
        json!({"op":"load","document":{"flow":{"name":"post2","type_id":"takler.flow",
            "children":[{"name":"b","type_id":"takler.task"}]},"actions":[["/post2/b",{"kind":"inline"}]]}}),
    );
    assert_eq!(sibling["value"]["path"], "/post2");
    let view = control(json!({"op":"open_snapshot","scope":flow,"ttl_ms":30000}))["value"].clone();
    let token = view["token"].as_str().unwrap();
    let page = |offset| connect(address, b'V', token, json!({"start":offset,"limit":16}));
    let data = page(0);
    assert_eq!(data["value"]["stamp"], view["stamp"]);
    assert_eq!(data["value"]["rows"][1]["kind"], "python");
    assert_eq!(data["value"]["rows"].as_array().unwrap().len(), 2);
    assert!(data["value"]["next"].is_null());
    for hidden in ["post2", "cycle", "tasks.worker", token, &manager] {
        assert!(!data.to_string().contains(hidden));
    }
    assert!(page(2)["error"].is_string());
    let detail = |path: &str| {
        connect(
            address,
            b'D',
            token,
            json!({"path":path,"start":0,"limit":65536}),
        )
    };
    let first = detail("/post/a");
    assert_eq!(first["value"]["stamp"], view["stamp"]);
    for hidden in ["post2", "cycle", token, &manager] {
        assert!(!first.to_string().contains(hidden));
    }
    assert_eq!(detail("/post2/b"), detail("/post/missing"));
    assert!(detail("/post/../post2/b")["error"].is_string());
    assert!(
        connect(
            address,
            b'D',
            token,
            json!({"path":"/post/a","start":0,"limit":64,"parameters":["private"]})
        )["error"]
            .is_string()
    );
    assert!(connect(address, b'M', token, json!({"op":"halt"}))["error"].is_string());
    assert!(connect(address, b'W', token, json!({"epoch":0,"timeout_ms":1}))["error"].is_string());
    assert!(
        connect(
            address,
            b'V',
            token,
            json!({"start":0,"limit":1,"scope":null})
        )["error"]
            .is_string()
    );
    assert!(connect(address, b'V', &manager, json!({"start":0,"limit":1}))["error"].is_string());
    assert_eq!(control(json!({"op":"status"}))["value"]["running"], true);
    let export = control(json!({"op":"open_export","scope":flow,"ttl_ms":30000}))["value"].clone();
    let export_key = export["token"].as_str().unwrap();
    let part = |key: &str| connect(address, b'E', key, json!({"start":0}));
    for key in [token, &manager] {
        assert!(part(key)["error"].is_string());
    }
    for (role, body) in [
        (b'M', json!({"op":"halt"})),
        (b'V', json!({"start":0,"limit":1})),
        (b'D', json!({"path":"/post/a","start":0,"limit":8})),
        (b'R', json!({"op":"poll"})),
        (b'E', json!({"start":0,"scope":null})),
    ] {
        assert!(connect(address, role, export_key, body)["error"].is_string());
    }
    assert_eq!(
        control(json!({"op":"cancel_export","token":token}))["value"],
        false
    );
    assert_eq!(
        control(json!({"op":"close_snapshot","token":export_key}))["value"],
        false
    );
    assert_eq!(
        connect(address, b'E', export_key, json!({}))["value"]["stamp"],
        view["stamp"]
    );
    let run = control(json!({"op":"begin","definition":flow}));
    let result = part(export_key);
    assert_eq!(result["value"]["stamp"], view["stamp"]);
    assert_eq!(result["value"]["rows"], 2);
    for hidden in ["post2", "cycle", token, &manager, export_key] {
        assert!(!result.to_string().contains(hidden));
    }
    assert_eq!(
        control(json!({"op":"cancel_export","token":export_key}))["value"],
        true
    );
    assert!(part(export_key)["error"].is_string());
    let work = endpoint
        .take(Channel::Python, Duration::from_secs(2))
        .unwrap()
        .unwrap();
    assert_eq!(page(0), data);
    assert_eq!(detail("/post/a"), first);
    let report =
        json!({"attempt":work.notice.attempt,"progress":{"kind":"complete","result":true}});
    assert!(connect(address, b'C', token, report.clone())["error"].is_string());
    assert!(
        connect(
            address,
            b'V',
            work.grant.password.expose(),
            json!({"start":0,"limit":1})
        )["error"]
            .is_string()
    );
    assert!(connect(address, b'C', work.grant.password.expose(), report)["error"].is_null());
    assert_eq!(
        control(json!({"op":"result","run":run["value"]}))["value"]["state"],
        "complete"
    );
    assert_eq!(
        control(json!({"op":"close_snapshot","token":token}))["value"],
        true
    );
    assert!(detail("/post/a")["error"].is_string());
    assert!(page(0)["error"].is_string());
    assert_eq!(
        control(json!({"op":"status"}))["value"]["snapshots"]["active"],
        0
    );
    runtime.close().unwrap();
}

#[test]
fn parked_waits_leave_room_for_an_earlier_deadline_reports_control_and_revocation() {
    let runtime = Runtime::start(1, 0).unwrap();
    let client = runtime.endpoint();
    client
        .register(
            Implementation {
                type_id: "tasks.worker".into(),
                version: 1,
            },
            Channel::Python,
            false,
        )
        .unwrap();
    let key = "1".repeat(64);
    let listener = Listener::bind(
        client.clone(),
        "127.0.0.1:0".parse().unwrap(),
        JobPassword::new(key.clone()),
    )
    .unwrap();
    let address = listener.address();
    let control = |data| connect(address, b'M', &key, data);
    let flow = control(doc());
    control(json!({"op":"begin","definition":flow["value"]}));
    let job = client
        .take(Channel::Python, Duration::from_secs(2))
        .unwrap()
        .unwrap();
    // Keep UTC ticks out of the exact waiter count. Reports still apply.
    let epoch = control(json!({"op":"halt"}))["epoch"].as_u64().unwrap();
    let park = |epoch: u64, count: u64| {
        let streams: Vec<_> = (0..count)
            .map(|_| send(address, b'W', &key, json!({"epoch":epoch,"timeout_ms":250})))
            .collect();
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let status = control(json!({"op":"status"}));
            assert_eq!(status["epoch"], epoch);
            if status["value"]["queue"]["waiters"] == count {
                break;
            }
            assert!(Instant::now() < deadline, "waits must coexist with status");
            std::thread::yield_now();
        }
        streams
    };
    let waiting = park(epoch, 16);
    assert_eq!(control(json!({"op":"ping"}))["epoch"], epoch);
    let immediate = connect(address, b'W', &key, json!({"epoch":epoch,"timeout_ms":1}));
    assert_eq!(immediate["epoch"], epoch);
    let response = connect(
        address,
        b'C',
        job.grant.password.expose(),
        json!({
            "attempt":job.notice.attempt,"progress":{"kind":"complete","result":true}
        }),
    );
    let after = response["epoch"].as_u64().unwrap();
    assert!(after > epoch);
    for socket in waiting {
        assert_eq!(read(socket)["epoch"], after);
    }
    let before_rotation = park(after, 8);
    listener
        .rotate_token(JobPassword::new("2".repeat(64)))
        .unwrap();
    for socket in before_rotation {
        assert_eq!(read(socket)["error"], "access denied");
    }
    drop(listener);
    runtime.close().unwrap();
}

#[test]
fn rotation_revokes_old_readers_and_incomplete_manager_frames() {
    let runtime = Runtime::start(0, 0).unwrap();
    let old = "a".repeat(64);
    let new = "b".repeat(64);
    let listener = Listener::bind(
        runtime.endpoint(),
        "127.0.0.1:0".parse().unwrap(),
        JobPassword::new(old.clone()),
    )
    .unwrap();
    let addr = listener.address();
    let page = connect(
        addr,
        b'M',
        &old,
        json!({"op":"open_snapshot","ttl_ms":30000}),
    );
    let key = page["value"]["token"].as_str().unwrap();
    assert!(
        listener
            .rotate_token(JobPassword::new(old.clone()))
            .is_err()
    );
    assert!(
        listener
            .rotate_token(JobPassword::new("wrong".into()))
            .is_err()
    );
    let read = json!({"start":0,"limit":1});
    assert!(connect(addr, b'V', key, read.clone())["value"]["rows"].is_array());
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(1)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(4)))
        .unwrap();
    let data = br#"{"op":"halt"}"#;
    stream.write_all(format!("TK01M{old}").as_bytes()).unwrap();
    stream
        .write_all(&(data.len() as u32).to_be_bytes())
        .unwrap();
    stream.write_all(&data[..1]).unwrap();
    listener
        .rotate_token(JobPassword::new(new.clone()))
        .unwrap();
    stream.write_all(&data[1..]).unwrap();
    let mut reply = Vec::new();
    stream.read_to_end(&mut reply).unwrap();
    let answer: Value = serde_json::from_slice(&reply[4..]).unwrap();
    assert_eq!(answer["error"], "access denied");
    assert!(connect(addr, b'V', key, read)["error"].is_string());
    assert!(connect(addr, b'W', &old, json!({"epoch":0,"timeout_ms":1}))["error"].is_string());
    assert!(connect(addr, b'M', &old, json!({"op":"status"}))["error"].is_string());
    let status = connect(addr, b'M', &new, json!({"op":"status"}));
    assert_eq!(status["value"]["running"], true);
    assert_eq!(status["value"]["snapshots"]["active"], 0);
    runtime.close().unwrap();
}

#[test]
fn empty_service_uses_the_same_owner_for_local_control_remote_load_and_job_reports() {
    let runtime = Runtime::start(1, 0).unwrap();
    let endpoint = runtime.endpoint();
    let manager = "a".repeat(64);
    let listener = Listener::bind(
        endpoint.clone(),
        "127.0.0.1:0".parse().unwrap(),
        JobPassword::new(manager.clone()),
    )
    .unwrap();
    let addr = listener.address();
    let control = |data| connect(addr, b'M', &manager, data);
    let empty = control(json!({"op":"status"}));
    assert_eq!(empty["value"]["flows"], json!([]));
    assert!(!empty.to_string().contains(&manager));
    assert!(control(doc())["error"].is_string());
    assert!(control(json!({"op":"register"}))["error"].is_string());
    endpoint
        .register(
            Implementation {
                type_id: "tasks.worker".into(),
                version: 1,
            },
            Channel::Python,
            false,
        )
        .unwrap();
    let loaded = control(doc());
    let definition = &loaded["value"];
    assert_eq!(definition["path"], "/post");
    assert!(
        endpoint
            .take(Channel::Python, Duration::ZERO)
            .unwrap()
            .is_none()
    );
    let run = endpoint
        .request(&serde_json::to_vec(&json!({"op":"begin","definition":definition})).unwrap())
        .unwrap();
    let job = endpoint
        .take(Channel::Python, Duration::from_secs(2))
        .unwrap()
        .unwrap();
    let child = job.grant.password.expose();
    let finish =
        json!({"attempt":job.notice.attempt,"progress":{"kind":"complete","result":"done"}});
    assert_eq!(
        connect(addr, b'C', &manager, finish.clone())["error"],
        "access denied"
    );
    assert_eq!(
        connect(addr, b'M', child, json!({"op":"halt"}))["error"],
        "access denied"
    );
    assert_eq!(
        control(json!({"op":"inspect","path":"/post/a"}))["value"]["state"],
        "active"
    );
    assert!(connect(addr, b'C', child, finish.clone())["epoch"].is_number());
    let before = control(json!({"op":"status"}))["value"].clone();
    assert_eq!(
        connect(addr, b'C', child, finish.clone())["error"],
        "access denied"
    );
    let changed =
        json!({"attempt":job.notice.attempt,"progress":{"kind":"abort","reason":"conflict"}});
    assert_eq!(
        connect(addr, b'C', child, changed)["error"],
        "access denied"
    );
    assert_eq!(
        connect(addr, b'C', &manager, finish)["error"],
        "access denied"
    );
    let after = control(json!({"op":"status"}))["value"].clone();
    assert_eq!(after["terminal_reports"]["duplicates"], 1);
    assert_eq!(after["terminal_reports"]["conflicts"], 1);
    for field in ["revision", "epoch", "inflight", "python_free", "shell_free"] {
        assert_eq!(before[field], after[field]);
    }
    let answer = control(json!({"op":"result","run":run.value}));
    assert_eq!(answer["value"]["state"], "complete");
    assert_eq!(answer["value"]["outputs"]["/post/a"], "done");
    let wake = connect(
        addr,
        b'W',
        &manager,
        json!({"epoch":run.epoch,"timeout_ms":100}),
    );
    assert!(wake["epoch"].as_u64().unwrap() > run.epoch);
    drop(listener);
    assert!(TcpStream::connect(addr).is_err());
    runtime.close().unwrap();
}

#[test]
fn loopback_only_and_missing_or_ephemeral_types_fail_before_execution() {
    let runtime = Runtime::start(1, 0).unwrap();
    let e = runtime.endpoint();
    let token = JobPassword::new("9".repeat(64));
    for (ip, key) in [
        ("0.0.0.0:0", token.clone()),
        ("127.0.0.1:0", JobPassword::new("".into())),
    ] {
        assert!(Listener::bind(e.clone(), ip.parse().unwrap(), key).is_err());
    }
    let listener =
        Listener::bind(e.clone(), "127.0.0.1:0".parse().unwrap(), token.clone()).unwrap();
    e.register(
        Implementation {
            type_id: "tasks.worker".into(),
            version: 1,
        },
        Channel::Python,
        true,
    )
    .unwrap();
    let attempt = connect(listener.address(), b'M', token.expose(), doc());
    assert!(attempt["error"].is_string());
    assert_eq!(
        e.request(br#"{"op":"status"}"#).unwrap().value["flows"],
        json!([])
    );
    assert!(e.request(&serde_json::to_vec(&doc()).unwrap()).is_ok());
    runtime.close().unwrap();
}

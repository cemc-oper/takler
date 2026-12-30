use serde_json::{Value, json};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::time::Duration;
use takler_core::JobPassword;
use takler_runtime::{Channel, Implementation, Listener, Runtime};

fn connect(address: SocketAddr, role: u8, secret: &str, message: Value) -> Value {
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
    let run = control(json!({"op":"begin","definition":flow}));
    let work = endpoint
        .take(Channel::Python, Duration::from_secs(2))
        .unwrap()
        .unwrap();
    assert_eq!(page(0), data);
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
    assert!(page(0)["error"].is_string());
    assert_eq!(
        control(json!({"op":"status"}))["value"]["snapshots"]["active"],
        0
    );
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

use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
    time::{Duration, Instant},
};
use takler_core::{Error, JobPassword};
use takler_runtime::{Channel, CommandExit, Endpoint, Implementation, Progress, Runtime};

const TIMEOUT: Duration = Duration::from_secs(4);

struct Area(PathBuf);
impl Area {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "takler-replay-{}-{}",
            std::process::id(),
            std::thread::current().name().unwrap()
        ));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }

    fn recover(&self) -> Runtime {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            match Runtime::durable(1, 1, &self.0, true) {
                Ok(service) => return service,
                Err(Error::State("recovery directory is in use")) if Instant::now() < deadline => {
                    std::thread::yield_now()
                }
                Err(e) => panic!("recovery failed: {e}"),
            }
        }
    }
}
impl Drop for Area {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn op(c: &Endpoint, data: Value) -> Value {
    c.request(&serde_json::to_vec(&data).unwrap())
        .unwrap()
        .value
}

fn key() -> Implementation {
    Implementation {
        type_id: "site.op".into(),
        version: 2,
    }
}

fn start(c: &Endpoint, channel: Channel) -> Value {
    start_flow(c, channel, false)
}

fn start_flow(c: &Endpoint, channel: Channel, gated: bool) -> Value {
    c.register(key(), channel, false).unwrap();
    let (kind, action) = if channel == Channel::Shell {
        (
            "takler.shell",
            json!({"kind":"shell","implementation":key()}),
        )
    } else {
        (
            "takler.task",
            json!({"kind":"python","implementation":key(),"inputs":{"v":"input"}}),
        )
    };
    let mut document = json!({
        "flow":{"type_id":"takler.flow","name":"demo","children":[
            {"name":"a","type_id":kind,"events":[{"name":"ok"}]}]},
        "actions":[["/demo/a",action]]
    });
    if gated {
        document["flow"]["events"] = json!([{"name":"open"}]);
        document["flow"]["children"][0]["trigger"] = json!("/demo:open == set");
    }
    let def = op(c, json!({"op":"load","document":document}));
    op(c, json!({"op":"begin","definition":def}))
}

#[test]
fn manual_reservations_are_saved_before_claim_and_never_redelivered_on_replay() {
    for channel in [Channel::Python, Channel::Shell] {
        for claimed in [false, true] {
            let dir = Area::new();
            let first = Runtime::durable(1, 1, &dir.0, false).unwrap();
            let c = first.endpoint();
            let run = start_flow(&c, channel, true);
            let cmd = json!({"op":"run_task","path":"/demo/a","expected":run});
            let receipt = op(&c, cmd.clone());
            assert_eq!(receipt["state"], "submitted");
            let saved = claimed.then(|| c.take(channel, TIMEOUT).unwrap().unwrap());
            let duplicate = || serde_json::to_vec(&cmd).unwrap();
            assert!(c.request(&duplicate()).is_err());
            drop(c);
            drop(first);

            let recovered = dir.recover();
            let c = recovered.endpoint();
            assert!(c.take(channel, Duration::ZERO).unwrap().is_none());
            assert!(c.request(&duplicate()).is_err());
            c.register(key(), channel, false).unwrap();
            let result = json!({"op":"result","run":run});
            let before = op(&c, result.clone());
            if let Some(w) = saved {
                assert_eq!(before["state"], "uncertain");
                assert_eq!(before["pending"][0]["attempt"], receipt["attempt"]);
                assert_eq!(before["pending"][0]["attempt_id"], w.grant.attempt_id);
                c.progress(
                    w.notice.attempt,
                    w.grant.password,
                    Progress::Complete { result: json!(42) },
                )
                .unwrap();
                assert_eq!(op(&c, result)["outputs"]["/demo/a"], 42);
            } else {
                assert_eq!(before["state"], "paused");
                assert_eq!(op(&c, json!({"op":"status"}))["inflight"], 0);
            }
            op(&c, json!({"op":"finish_recovery"}));
            op(&c, json!({"op":"restart"}));
            assert!(c.take(channel, Duration::from_millis(5)).unwrap().is_none());
            recovered.close().unwrap();
        }
    }
}

#[test]
fn snapshot_tokens_are_never_journaled_or_reissued_on_recovery() {
    let area = Area::new();
    let service = Runtime::durable(1, 1, &area.0, false).unwrap();
    let c = service.endpoint();
    let capture = || {
        op(
            &c,
            json!({"op":"open_snapshot","scope":null,"ttl_ms":60000}),
        )
    };
    let key = capture()["token"].as_str().unwrap().to_owned();
    let second = capture()["token"].as_str().unwrap().to_owned();
    let page = json!({"op":"snapshot_page","token":key,"start":0,"limit":1});
    assert_eq!(op(&c, page.clone())["rows"], json!([]));
    assert_eq!(op(&c, json!({"op":"close_snapshot","token":second})), true);
    service.close().unwrap();
    for file in ["primary", "backup"] {
        let contents = fs::read(area.0.join(file)).unwrap();
        let text = String::from_utf8_lossy(&contents);
        for item in [
            &key[..],
            &second[..],
            "open_snapshot",
            "snapshot_page",
            "close_snapshot",
        ] {
            assert!(!text.contains(item));
        }
    }
    let next = area.recover();
    let client = next.endpoint();
    assert!(client.request(&serde_json::to_vec(&page).unwrap()).is_err());
    assert_eq!(
        op(&client, json!({"op":"status"}))["snapshots"]["active"],
        0
    );
    next.close().unwrap();
}

#[test]
fn replay_only_reconstructs_the_original_permission_and_rejects_duplicate_starts() {
    let dir = Area::new();
    let first = Runtime::durable(1, 1, &dir.0, false).unwrap();
    let c = first.endpoint();
    assert!(c.register(key(), Channel::Python, true).is_err());
    let run = start(&c, Channel::Shell);
    let grant = c.take(Channel::Shell, TIMEOUT).unwrap().unwrap();
    let id = grant.notice.attempt;
    c.command_exit(grant.notice, CommandExit::Unknown).unwrap();
    assert!(first.close().is_err());
    drop(c);
    drop(first);

    let recovered = dir.recover();
    let c = recovered.endpoint();
    let status = op(&c, json!({"op":"status"}));
    assert_eq!(status["missing"]["site.op@2"], "shell");
    assert_eq!(status["inflight"], 1);
    assert_eq!(status["recovering"], true);
    assert!(c.take(Channel::Shell, Duration::ZERO).unwrap().is_none());
    let data = op(&c, json!({"op":"result","run":run}));
    assert_eq!(data["pending"][0]["attempt_id"], grant.grant.attempt_id);
    assert!(!data.to_string().contains(grant.grant.password.expose()));
    assert!(c.command_exit(grant.notice, CommandExit::Success).is_err());
    assert!(
        c.progress(
            id,
            JobPassword::new("0".repeat(64)),
            Progress::Complete {
                result: Value::Null
            }
        )
        .is_err()
    );
    c.register(key(), Channel::Shell, false).unwrap();
    c.progress(
        id,
        grant.grant.password.clone(),
        Progress::Init {
            task_id: "remote".into(),
        },
    )
    .unwrap();
    c.progress(
        id,
        grant.grant.password.clone(),
        Progress::Event {
            name: "ok".into(),
            value: true,
        },
    )
    .unwrap();
    c.progress(
        id,
        grant.grant.password.clone(),
        Progress::Complete {
            result: json!({"ok":true}),
        },
    )
    .unwrap();
    op(&c, json!({"op":"finish_recovery"}));
    assert_eq!(op(&c, json!({"op":"status"}))["running"], false);
    op(&c, json!({"op":"restart"}));
    recovered.close().unwrap();

    let again = dir.recover();
    let c = again.endpoint();
    let result = op(&c, json!({"op":"result","run":run}));
    assert_eq!(result["state"], "complete");
    assert_eq!(result["outputs"]["/demo/a"]["ok"], true);
    assert_eq!(
        op(&c, json!({"op":"inspect","path":"/demo/a"}))["events"]["ok"],
        true
    );
    assert!(
        c.progress(
            id,
            grant.grant.password.clone(),
            Progress::Complete {
                result: Value::Null
            }
        )
        .is_err()
    );
    again.close().unwrap();
}

#[test]
fn no_positive_grant_reply_if_the_durable_launch_fails() {
    let dir = Area::new();
    let owner = Runtime::durable(1, 1, &dir.0, false).unwrap();
    let c = owner.endpoint();
    start(&c, Channel::Python);
    let deadline = Instant::now() + TIMEOUT;
    loop {
        let status = op(&c, json!({"op":"status"}));
        if status["inflight"] == 1 && status["pending_flows"] == 0 {
            break;
        }
        assert!(Instant::now() < deadline);
    }
    fs::create_dir(dir.0.join("next")).unwrap();
    assert!(c.take(Channel::Python, TIMEOUT).is_err());
    assert!(c.request(br#"{"op":"status"}"#).is_err());
    drop(c);
    drop(owner);
    assert!(Runtime::durable(1, 1, &dir.0, true).is_err());
}

#[test]
fn an_active_checkpoint_and_its_suffix_restore_the_same_shell_attempt() {
    let dir = Area::new();
    let first = Runtime::durable(1, 1, &dir.0, false).unwrap();
    let api = first.endpoint();
    let run = start(&api, Channel::Shell);
    let work = api.take(Channel::Shell, TIMEOUT).unwrap().unwrap();
    let n = work.notice.attempt;
    let password = &work.grant.password;
    let receipt = op(&api, json!({"op":"checkpoint"}));
    assert_eq!(receipt["generation"], 1);
    api.command_exit(work.notice, CommandExit::Success).unwrap();
    api.progress(
        n,
        password.clone(),
        Progress::Init {
            task_id: "elsewhere".into(),
        },
    )
    .unwrap();
    op(&api, json!({"op":"halt"}));
    first.park().unwrap();
    assert!(!dir.0.join("primary").exists());
    let first_copy = fs::read(dir.0.join("primary.1")).unwrap();
    assert_eq!(first_copy, fs::read(dir.0.join("backup.1")).unwrap());
    fs::write(dir.0.join("primary.1"), b"damaged").unwrap();
    let second = dir.recover();
    let api = second.endpoint();
    let status = op(&api, json!({"op":"status"}));
    assert_eq!(status["journal"]["generation"], 1);
    assert_eq!(status["journal"]["through"], receipt["through"]);
    assert_eq!(status["journal"]["repaired"], "primary");
    assert_eq!(status["inflight"], 1);
    assert_eq!(status["shell_free"], 1);
    let node = op(&api, json!({"op":"inspect","path":"/demo/a"}));
    assert_eq!(node["execution"]["task_id"], "elsewhere");
    assert_eq!(node["execution"]["attempt"], n);
    assert!(api.take(Channel::Shell, Duration::ZERO).unwrap().is_none());
    api.register(key(), Channel::Shell, false).unwrap();
    api.progress(
        n,
        password.clone(),
        Progress::Complete { result: json!(91) },
    )
    .unwrap();
    op(&api, json!({"op":"finish_recovery"}));
    assert_eq!(op(&api, json!({"op":"checkpoint"}))["generation"], 2);
    second.close().unwrap();
    let third = dir.recover();
    let api = third.endpoint();
    let result = op(&api, json!({"op":"result","run":run}));
    assert_eq!(result["outputs"]["/demo/a"], 91);
    assert!(
        api.progress(
            n,
            password.clone(),
            Progress::Complete { result: json!(91) }
        )
        .is_err()
    );
    let status = op(&api, json!({"op":"status"}));
    assert_eq!(status["terminal_reports"]["duplicates"], 1);
    assert_eq!(status["journal"]["generation"], 2);
    assert_eq!(status["inflight"], 0);
    third.close().unwrap();
}

#[test]
fn a_small_replay_budget_rotates_without_reissuing_a_task() {
    let dir = Area::new();
    for value in [0, 4095, 268435457] {
        assert!(Runtime::durable_with_options(1, 1, &dir.0, false, Some(value), None).is_err());
        assert_eq!(dir.0.read_dir().unwrap().count(), 0);
    }
    let first = Runtime::durable_with_options(1, 1, &dir.0, false, Some(4096), None).unwrap();
    let c = first.endpoint();
    let def = op(
        &c,
        json!({"op":"load","document":{
        "flow":{"type_id":"takler.flow","name":"f",
            "user_parameters":[{"name":"value","value":"start"}],
            "children":[{"name":"one","type_id":"takler.task"}]},
        "actions":[["/f/one",{"kind":"inline"}]]}}),
    );
    for i in 0..6 {
        op(
            &c,
            json!({"op":"set_parameter","path":"/f","expected":def,"name":"value","value":format!("{i}{}","x".repeat(4096))}),
        );
        let deadline = Instant::now() + TIMEOUT;
        loop {
            let state = op(&c, json!({"op":"status"}));
            assert_eq!(state["journal"]["checkpoint_bytes"], 4096);
            if state["journal"]["generation"] == i + 1 {
                assert_eq!(state["journal"]["pending"], Value::Null);
                assert!(state["journal"]["tail_bytes"].as_u64().unwrap() < 4096);
                break;
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    first.close().unwrap();
    assert_eq!(dir.0.read_dir().unwrap().count(), 3);
    let second = dir.recover();
    let c = second.endpoint();
    assert_eq!(
        op(
            &c,
            json!({"op":"get_parameter","path":"/f","expected":def,"inherit":false,"name":"value"})
        ),
        format!("5{}", "x".repeat(4096))
    );
    let state = op(&c, json!({"op":"status"}));
    assert_eq!(state["journal"]["generation"], 6);
    assert_eq!(state["metrics"]["staged"], 0);
    second.close().unwrap();
}

#[test]
fn recovery_rechecks_sizes_and_never_treats_an_existing_store_as_empty() {
    let dir = Area::new();
    let first = Runtime::durable(1, 1, &dir.0, false).unwrap();
    assert!(Runtime::durable(1, 1, &dir.0, true).is_err());
    first.close().unwrap();
    assert!(Runtime::durable(1, 1, &dir.0, false).is_err());
    assert!(Runtime::durable(2, 1, &dir.0, true).is_err());
    let owner = dir.recover();
    assert!(owner.endpoint().request(br#"{"op":"restart"}"#).is_err());
    owner.close().unwrap();
}

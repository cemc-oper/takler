//! All commands operate in a fresh private directory. No scheduler is contacted.
use serde_json::{Value, json};
use std::fs;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::path::PathBuf;
use std::time::{Duration, Instant};
use takler_core::JobPassword;
use takler_runtime::{Endpoint, Implementation, Progress, Runtime, ShellPool, ShellTemplate};

struct Area(PathBuf);

impl Area {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "takler-shell-{}-{}",
            std::process::id(),
            std::thread::current().name().unwrap()
        ));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
}

impl Drop for Area {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn command(c: &Endpoint, message: Value) -> Value {
    c.request(&serde_json::to_vec(&message).unwrap())
        .unwrap()
        .value
}

fn template(cmd: &str) -> ShellTemplate {
    ShellTemplate {
        script: "printf '%s' \"$TAKLER_PATH\" >> receipt\n".to_string(),
        job_cmd: cmd.into(),
        environment: Default::default(),
        timeout: Duration::from_millis(500),
    }
}

fn implementation() -> Implementation {
    Implementation {
        type_id: "example.submit".into(),
        version: 7,
    }
}

fn start(host: &Runtime, area: &Area, cmd: &str) -> ShellPool {
    let pool = ShellPool::start(
        host.endpoint(),
        "127.0.0.1:1".parse().unwrap(),
        &area.0,
        "/usr/bin/python3".into(),
        1,
    )
    .unwrap();
    pool.register(implementation(), false, template(cmd))
        .unwrap();
    pool
}

fn begin(c: &Endpoint) -> Value {
    let def = command(
        c,
        json!({"op":"load","document":{
            "flow":{"type_id":"takler.flow","name":"f","limits":[{"name":"s","limit":1}],
                "children":[{"name":"job","type_id":"takler.shell","in_limits":[{"limit_name":"s"}]}]},
            "actions":[["/f/job",{"kind":"shell","implementation":implementation()}]]
        }}),
    );
    command(c, json!({"op":"begin","definition":def}))
}

fn receipt(c: &Endpoint) -> Value {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let reply = c.request(br#"{"op":"inspect","path":"/f/job"}"#).unwrap();
        if reply.value["command"].is_object() {
            return reply.value["command"].clone();
        }
        let time = deadline.saturating_duration_since(Instant::now());
        assert!(!time.is_zero());
        c.wait(reply.epoch, time).unwrap();
    }
}

#[test]
fn success_still_needs_an_independent_child_report() {
    let root = Area::new();
    let host = Runtime::start(0, 1).unwrap();
    let _pool = start(
        &host,
        &root,
        r#"printf '%s' "$TAKLER_JOB_PASSWORD" > response && exec "$TAKLER_JOB""#,
    );
    let c = host.endpoint();
    let run = begin(&c);
    let result = receipt(&c);
    assert_eq!(result["receipt"]["outcome"], "success");
    assert_eq!(command(&c, json!({"op":"status"}))["shell_free"], 1);
    assert_eq!(
        command(&c, json!({"op":"inspect","path":"/f"}))["limits"]["s"],
        1
    );
    assert!(host.close().is_err());
    let dir = fs::read_dir(&root.0)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let credential = JobPassword::new(fs::read_to_string(dir.join("response")).unwrap());
    assert_eq!(fs::read_to_string(dir.join("receipt")).unwrap(), "/f/job");
    assert_eq!(
        fs::metadata(dir.join("job")).unwrap().permissions().mode() & 0o077,
        0
    );
    c.progress(
        result["attempt"].as_u64().unwrap(),
        credential,
        Progress::Complete { result: json!(7) },
    )
    .unwrap();
    assert_eq!(
        command(&c, json!({"op":"result","run":run}))["outputs"]["/f/job"],
        7
    );
    host.close().unwrap();
}

#[test]
fn a_failing_wrapper_and_a_timed_out_group_are_uncertain_and_never_repeat() {
    for (cmd, reason) in [
        (r#""$TAKLER_JOB"; exit 42"#, "exit"),
        (r#""$TAKLER_JOB"; sleep 10"#, "timeout"),
    ] {
        let area = Area::new();
        let host = Runtime::start(0, 1).unwrap();
        let _pool = start(
            &host,
            &area,
            &format!(r#"printf '%s' "$TAKLER_JOB_PASSWORD" > response; {cmd}"#),
        );
        let c = host.endpoint();
        let run = begin(&c);
        let action = receipt(&c);
        assert_eq!(action["receipt"]["failure"], reason);
        assert_eq!(action["receipt"]["outcome"], "unknown");
        command(&c, json!({"op":"halt"}));
        command(&c, json!({"op":"restart"}));
        assert_eq!(
            command(&c, json!({"op":"result","run":run}))["state"],
            "uncertain"
        );
        assert_eq!(
            command(&c, json!({"op":"inspect","path":"/f"}))["limits"]["s"],
            1
        );
        let dirs: Vec<_> = fs::read_dir(&area.0)
            .unwrap()
            .map(|v| v.unwrap().path())
            .collect();
        assert_eq!(dirs.len(), 1);
        assert_eq!(
            fs::read_to_string(dirs[0].join("receipt")).unwrap(),
            "/f/job"
        );
        c.progress(
            action["attempt"].as_u64().unwrap(),
            JobPassword::new(fs::read_to_string(dirs[0].join("response")).unwrap()),
            Progress::Abort {
                reason: "confirmed failed".into(),
            },
        )
        .unwrap();
        host.close().unwrap();
    }
}

#[test]
fn failure_before_spawn_releases_both_resources() {
    let root = Area::new();
    let host = Runtime::start(0, 1).unwrap();
    let _pool = start(&host, &root, "exit 42");
    fs::remove_dir(&root.0).unwrap();
    let c = host.endpoint();
    begin(&c);
    let result = receipt(&c);
    fs::create_dir(&root.0).unwrap();
    assert_eq!(result["receipt"]["outcome"], "not_started");
    assert_eq!(result["receipt"]["failure"], "prepare");
    assert_eq!(command(&c, json!({"op":"status"}))["shell_free"], 1);
    assert_eq!(
        command(&c, json!({"op":"inspect","path":"/f"}))["limits"]["s"],
        0
    );
    host.close().unwrap();
}

#[test]
fn reject_shared_storage_credential_override_and_template_rebinding() {
    let root = Area::new();
    let host = Runtime::start(0, 1).unwrap();
    let pool = start(&host, &root, "exit 1");
    assert!(
        pool.register(implementation(), false, template("exit 0"))
            .is_err()
    );
    let mut t = template("exit 1");
    t.environment
        .insert("TAKLER_ADDRESS".into(), "other".into());
    assert!(pool.register(implementation(), false, t).is_err());
    fs::set_permissions(&root.0, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(
        ShellPool::start(
            host.endpoint(),
            "127.0.0.1:1".parse().unwrap(),
            &root.0,
            "/usr/bin/python3".into(),
            1
        )
        .is_err()
    );
    host.close().unwrap();
}

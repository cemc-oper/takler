//! Shared deterministic owner and worker fixture.
use serde_json::{Value, json};
use takler_runtime::{Channel, Implementation, Moment, Notice, Service};

pub fn request(s: &mut Service, input: Value) -> Value {
    s.command(
        serde_json::from_value(input).unwrap(),
        false,
        Moment::default(),
    )
    .unwrap()
}

pub fn inspect(s: &mut Service, path: &str) -> Value {
    request(s, json!({"op":"inspect","path":path}))
}

pub fn tree(channel: Channel) -> (Service, Value) {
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

pub fn start(s: &mut Service, doc: Value) -> Value {
    let defs = request(s, json!({"op":"load_many","documents":[doc]}));
    request(s, json!({"op":"begin_many","definitions":defs}))[0].clone()
}

pub fn schedule(s: &mut Service) -> Vec<Notice> {
    let mut out = Vec::new();
    for _ in 0..10 {
        if !s.pending() {
            return out;
        }
        out.extend(s.advance(Moment::default()).unwrap());
    }
    panic!("small tree did not settle")
}

pub fn occupancy(s: &mut Service, count: u64) {
    assert_eq!(inspect(s, "/f")["limits"]["slot"], count);
    let status = request(s, json!({"op":"status"}));
    assert_eq!(status["inflight"], count);
    assert_eq!(
        status["python_free"].as_u64().unwrap() + status["shell_free"].as_u64().unwrap(),
        2 - count
    );
}

pub const TARGETS: [&str; 3] = ["/f", "/f/g", "/f/g/job"];

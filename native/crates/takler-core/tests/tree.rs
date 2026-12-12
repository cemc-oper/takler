mod common;
use common::{engine, fixture};
use takler_core::{Definition, Engine, Error, Status};

#[test]
fn begin_in_order() {
    let mut state = engine("reverse");
    assert_eq!(state.node("/chain").unwrap().capacity("work"), Some(1));
    assert_eq!(
        state.nodes().map(|n| n.path()).collect::<Vec<_>>(),
        [
            "/chain",
            "/chain/prepare",
            "/chain/right",
            "/chain/left",
            "/chain/join"
        ]
    );
    assert!(state.nodes().all(|n| n.status() == Status::Unknown));
    state.begin().unwrap();
    assert!(state.nodes().all(|n| n.status() == Status::Queued));
    assert!(state.begin().is_err());
}

#[test]
fn reject_bad_input_before_execution() {
    let mut doc = fixture()["rejected"]["definition"].take();
    let result = Engine::new(serde_json::from_value(doc.clone()).unwrap());
    assert_eq!(
        result.unwrap_err(),
        Error::Definition {
            path: "/chain/left".into(),
            reason: "unresolved_reference"
        }
    );
    doc["root"]["flows"][0]["children"][1]["trigger"] = "not supported".into();
    assert!(Engine::new(serde_json::from_value(doc.clone()).unwrap()).is_err());
    doc["root"]["flows"][0]["children"][1]["custom"] = true.into();
    assert!(serde_json::from_value::<Definition>(doc).is_err());
}

use serde_json::Value;
use takler_core::Engine;

pub fn fixture() -> Value {
    serde_json::from_str(include_str!("../../../../tests/fixtures/chain.json")).unwrap()
}

pub fn engine(case: &str) -> Engine {
    let data = fixture();
    let item = data["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["name"] == case)
        .unwrap();
    Engine::new(serde_json::from_value(item["definition"].clone()).unwrap()).unwrap()
}

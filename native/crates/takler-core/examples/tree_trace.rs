//! Replay structural operations against the single-writer tree, checking every index.
use serde::Deserialize;
use serde_json::json;
use takler_core::{Control, Definition, Engine, Spec};

#[derive(Deserialize)]
struct Input {
    initial: Definition,
    edits: Vec<(String, String, Option<Spec>)>,
}

fn main() {
    let input: Input = serde_json::from_reader(std::io::stdin().lock()).unwrap();
    let mut engine = Engine::new(input.initial).unwrap();
    for (operation, path, new) in input.edits {
        match operation.as_str() {
            "load" => engine.load(new.unwrap()).unwrap(),
            "delete_flow" => engine.delete_flow(&path).unwrap(),
            "begin" => engine.begin().unwrap(),
            "append" => {
                engine
                    .append_child(engine.key(&path).unwrap(), new.unwrap())
                    .unwrap();
            }
            "update" => {
                engine
                    .replace_child(engine.key(&path).unwrap(), new.unwrap())
                    .unwrap();
            }
            "delete" => engine.delete_child(engine.key(&path).unwrap()).unwrap(),
            "suspend" => engine.control(&path, Control::Suspend).unwrap(),
            _ => panic!("unexpected operation"),
        }
        engine.commit();
        let view = engine.pin_runtime().unwrap();
        let rows = engine
            .nodes()
            .map(|node| {
                let path = node.path();
                let key = engine.key(path).unwrap();
                assert!(std::ptr::eq(engine.lookup(key).unwrap(), node));
                assert_eq!(view.node(path).unwrap().key, key);
                assert_eq!(&view.node(path).unwrap().runtime, node.runtime());
                json!([
                    path,
                    engine.parent(path).unwrap().map(|p| p.path()),
                    node.status(),
                    node.suspended()
                ])
            })
            .collect::<Vec<_>>();
        println!("{}", json!([engine.bunch_status(), rows]));
    }
}

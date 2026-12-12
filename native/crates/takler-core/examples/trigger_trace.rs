//! JSON lines driver for paired syntax, binding and execution checks.
#[path = "../tests/support/shape.rs"]
mod syntax_shape;
use serde_json::{Value, json};
use std::io::{self, BufRead};
use takler_core::{Definition, Engine, Error, syntax::parse_trigger};

fn observe(mut def: Definition, text: String, complete: bool) -> Value {
    let mut row = json!({"text":text,"complete":complete});
    match parse_trigger(&text) {
        Ok(parsed) => row["ast"] = syntax_shape::shape(&parsed.nodes),
        Err(err) => {
            row["syntax"] = json!([err.line, err.column]);
            return row;
        }
    }
    let x = &mut def.root.flows[0].children[1].children[2];
    let field = if complete {
        &mut x.complete_trigger
    } else {
        &mut x.trigger
    };
    *field = Some(text);
    let mut e = match Engine::new(def) {
        Ok(e) => e,
        Err(Error::Definition { reason, .. }) => {
            row["binding"] = json!(reason);
            return row;
        }
        Err(err) => panic!("{err}"),
    };
    e.begin().unwrap();
    match e.evaluate_trigger("/f/g/x", complete) {
        Ok(value) => row["value"] = json!(value),
        Err(Error::Evaluation { error, .. }) => row["error"] = json!(format!("{error:?}")),
        Err(err) => panic!("{err}"),
    }
    row
}
fn main() {
    let mut input = io::stdin().lock().lines();
    let def: Definition = serde_json::from_str(&input.next().unwrap().unwrap()).unwrap();
    for line in input {
        let (text, complete) = serde_json::from_str(&line.unwrap()).unwrap();
        println!("{}", observe(def.clone(), text, complete));
    }
}

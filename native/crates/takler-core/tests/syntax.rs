#[path = "support/shape.rs"]
mod syntax_shape;
use serde_json::{Value, json};
use syntax_shape::shape;
use takler_core::syntax::parse_trigger;

#[test]
fn python_ast_and_error_locations_match() {
    let data: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/triggers.json")).unwrap();
    for case in data["cases"].as_array().unwrap() {
        let text = case["text"].as_str().unwrap();
        match parse_trigger(text) {
            Ok(trigger) => assert_eq!(shape(&trigger.nodes), case["ast"], "{text}"),
            Err(e) => {
                assert_eq!(e.expression, text);
                assert_eq!(json!([e.line, e.column]), case["syntax"], "{text}");
            }
        }
    }
}

#[test]
fn nested_groups_and_long_chains_are_iterative() {
    let text = format!("{}./a == complete{}", "(".repeat(5000), ")".repeat(5000));
    assert_eq!(parse_trigger(&text).unwrap().nodes.len(), 3);
    let long = vec!["./a == complete"; 5000].join(" or ");
    assert_eq!(parse_trigger(&long).unwrap().nodes.len(), 19999);
    let error = parse_trigger("./a == complete\n  and  无效").unwrap_err();
    assert_eq!((error.line, error.column), (Some(2), Some(8)));
}

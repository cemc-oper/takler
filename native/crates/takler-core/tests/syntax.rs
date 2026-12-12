use serde_json::{Value, json};
use takler_core::syntax::{Ast, Operator, parse_trigger};
fn shape(nodes: &[Ast]) -> Value {
    let mut result: Vec<Value> = vec![];
    for item in nodes {
        let row = match item {
            Ast::Node(n) => json!(["node", n]),
            Ast::Variable(n, key) => json!(["variable", n, key]),
            Ast::Status(st) => json!(["status", st]),
            Ast::Integer(n) => json!(["integer", n]),
            Ast::Binary(left, op, right) => {
                let name = match op {
                    Operator::Add => "AstMathAdd".to_owned(),
                    _ => format!("AstOp{op:?}"),
                };
                json!([name, result[*left], result[*right]])
            }
        };
        result.push(row)
    }
    result.pop().unwrap()
}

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

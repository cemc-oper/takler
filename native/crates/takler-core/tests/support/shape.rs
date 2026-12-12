use serde_json::{Value, json};
use takler_core::syntax::{Ast, Operator};
pub fn shape(nodes: &[Ast]) -> Value {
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
